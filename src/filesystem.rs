#![cfg(feature = "fuse")]
#![allow(dead_code)]

use anyhow::Result;
use fuser::{
    consts::FOPEN_DIRECT_IO, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request,
};
use libc::{EEXIST, EIO, ENOENT, ENOTDIR, EPERM};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use time::OffsetDateTime;

use crate::compression::{self, ChunkedCompressedData, DEFAULT_CHUNK_SIZE};
use crate::metadata::{FileMetadata, MetadataCache};
use crate::s3_client::{ChunkCache, S3Backend, S3ObjectInfo};

const BLOCK_SIZE: u64 = 4096;
const TTL: Duration = Duration::from_secs(1);

struct OpenFile {
    data: Vec<u8>,
    dirty: bool,
}

struct OpenDirectory {
    entries: Vec<FileMetadata>,
}

pub struct S3Filesystem {
    s3: Arc<S3Backend>,
    metadata: Arc<MetadataCache>,
    chunk_cache: Arc<ChunkCache>,
    open_files: Mutex<HashMap<u64, OpenFile>>,
    open_dirs: Mutex<HashMap<u64, OpenDirectory>>,
    ino_to_path: Mutex<HashMap<u64, String>>,
    next_fh: Mutex<u64>,
    mount_point: std::path::PathBuf,
    uid: u32,
    gid: u32,
}

impl S3Filesystem {
    pub async fn new(
        bucket: String,
        prefix: Option<String>,
        endpoint: Option<String>,
        cache_dir: &Path,
        mount_point: &Path,
    ) -> Result<Self> {
        let s3 = Arc::new(S3Backend::new(bucket, prefix, endpoint).await?);
        let metadata = Arc::new(MetadataCache::new(cache_dir)?);
        let chunk_cache = Arc::new(ChunkCache::new(1024));

        let fs = Self {
            s3,
            metadata,
            chunk_cache,
            open_files: Mutex::new(HashMap::new()),
            open_dirs: Mutex::new(HashMap::new()),
            ino_to_path: Mutex::new(HashMap::new()),
            next_fh: Mutex::new(1),
            mount_point: mount_point.to_path_buf(),
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
        };

        fs.ino_to_path.lock().insert(1, "/".to_string());
        fs.refresh_root_metadata()?;

        Ok(fs)
    }

    fn refresh_root_metadata(&self) -> Result<()> {
        let root_meta = FileMetadata {
            path: "/".to_string(),
            etag: String::new(),
            compressed_size: 0,
            original_size: 0,
            last_modified: OffsetDateTime::now_utc(),
            is_dir: true,
            chunk_count: 0,
            chunk_size: DEFAULT_CHUNK_SIZE,
        };
        self.metadata.upsert(&root_meta)?;
        Ok(())
    }

    fn alloc_fh(&self) -> u64 {
        let mut fh = self.next_fh.lock();
        let result = *fh;
        *fh += 1;
        result
    }

    fn path_from_request(&self, parent: u64, name: &OsStr) -> String {
        if parent == 1 {
            format!("/{}", name.to_string_lossy())
        } else {
            let parent_path = self.lookup_path_by_ino(parent);
            format!("{}/{}", parent_path, name.to_string_lossy())
        }
    }

    fn lookup_path_by_ino(&self, ino: u64) -> String {
        self.ino_to_path
            .lock()
            .get(&ino)
            .cloned()
            .unwrap_or_else(|| format!("/unknown_ino_{}", ino))
    }

    fn ino_for_path(&self, path: &str) -> u64 {
        if path == "/" {
            1
        } else {
            let mut hash = 0xcbf29ce484222325u64;
            for byte in path.as_bytes() {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(0x100000001b3);
            }
            if hash == 0 || hash == 1 {
                hash += 2;
            }
            hash
        }
    }

    fn make_attr(&self, meta: &FileMetadata) -> FileAttr {
        let ino = self.ino_for_path(&meta.path);
        let mtime = SystemTime::UNIX_EPOCH
            + Duration::from_nanos(meta.last_modified.unix_timestamp_nanos() as u64);

        let (size, blocks) = if meta.is_dir {
            (BLOCK_SIZE, 1)
        } else {
            let size = meta.original_size;
            let blocks = (size + BLOCK_SIZE - 1) / BLOCK_SIZE;
            (size, blocks)
        };

        FileAttr {
            ino,
            size,
            blocks,
            atime: mtime,
            mtime,
            ctime: mtime,
            crtime: mtime,
            kind: if meta.is_dir {
                FileType::Directory
            } else {
                FileType::RegularFile
            },
            perm: if meta.is_dir { 0o755 } else { 0o644 },
            nlink: if meta.is_dir { 2 } else { 1 },
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: BLOCK_SIZE as u32,
            flags: 0,
        }
    }

    fn s3_to_meta(&self, obj: &S3ObjectInfo) -> FileMetadata {
        FileMetadata {
            path: obj.path.clone(),
            etag: obj.etag.clone(),
            compressed_size: obj.size,
            original_size: obj.size,
            last_modified: obj.last_modified,
            is_dir: obj.is_dir,
            chunk_count: 1,
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }

    fn lookup_cached_or_s3(&self, path: &str) -> Option<FileMetadata> {
        if let Some(cached) = self.metadata.get(path).ok().flatten() {
            return Some(cached);
        }

        if let Ok(Some(s3_obj)) = self.s3.head_object(path) {
            let meta = self.s3_to_meta(&s3_obj);
            let _ = self.metadata.upsert(&meta);
            return Some(meta);
        }

        None
    }

    fn ensure_parent_dir(&self, path: &str) -> Result<bool> {
        let parent = Path::new(path)
            .parent()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|| "/".to_string());

        if self.metadata.get(&parent).ok().flatten().is_none() {
            let meta = FileMetadata {
                path: if parent.is_empty() { "/".to_string() } else { parent.clone() },
                etag: String::new(),
                compressed_size: 0,
                original_size: 0,
                last_modified: OffsetDateTime::now_utc(),
                is_dir: true,
                chunk_count: 0,
                chunk_size: DEFAULT_CHUNK_SIZE,
            };
            self.metadata.upsert(&meta)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn read_file_chunks(
        &self,
        meta: &FileMetadata,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>> {
        let total_needed = offset + length;
        let chunks_needed = ((total_needed + meta.chunk_size as u64 - 1)
            / meta.chunk_size as u64) as u32;

        let mut compressed_chunks = Vec::new();
        for i in 0..chunks_needed.min(meta.chunk_count) {
            let cache_key = format!("{}:{}", meta.path, i);

            let chunk_data = if let Some(cached) = self.chunk_cache.get(&cache_key) {
                cached
            } else {
                let data = self.s3.download_range(
                    &meta.path,
                    i as u64 * meta.chunk_size as u64,
                    (i + 1) as u64 * meta.chunk_size as u64 - 1,
                )?;
                self.chunk_cache.insert(cache_key, data.clone());
                data
            };

            compressed_chunks.push(chunk_data);
        }

        let result = compression::decompress_range(
            &compressed_chunks,
            meta.chunk_size,
            offset,
            length,
        )?;

        Ok(result)
    }

    fn write_and_upload(&self, path: &str, data: &[u8]) -> Result<FileMetadata> {
        let compressed = compression::compress_and_chunk(
            data,
            Some(DEFAULT_CHUNK_SIZE),
            Some(3),
        )?;

        let etag = self.s3.upload_file(path, &compressed)?;

        let meta = FileMetadata {
            path: path.to_string(),
            etag,
            compressed_size: compressed.compressed_size,
            original_size: compressed.original_size,
            last_modified: OffsetDateTime::now_utc(),
            is_dir: false,
            chunk_count: compressed.chunks.len() as u32,
            chunk_size: compressed.chunk_size,
        };

        self.metadata.upsert(&meta)?;

        Ok(meta)
    }

    fn list_dir_full(&self, dir_path: &str) -> Result<Vec<FileMetadata>> {
        let mut entries = self.metadata.list_directory(dir_path)?;

        if entries.is_empty() || entries.iter().all(|e| e.is_dir && e.path == dir_path) {
            let s3_objects = self.s3.list_objects(dir_path)?;

            for obj in s3_objects {
                let meta = self.s3_to_meta(&obj);
                let _ = self.metadata.upsert(&meta);
                if meta.path != dir_path {
                    entries.push(meta);
                }
            }
        }

        Ok(entries)
    }
}

impl Filesystem for S3Filesystem {
    fn lookup(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let path = self.path_from_request(parent, name);

        match self.lookup_cached_or_s3(&path) {
            Some(meta) => {
                let ino = self.ino_for_path(&path);
                self.ino_to_path.lock().insert(ino, path);
                let attr = self.make_attr(&meta);
                reply.entry(&TTL, &attr, 0);
            }
            None => {
                reply.error(ENOENT);
            }
        }
    }

    fn getattr(&mut self, _req: &Request, ino: u64, reply: ReplyAttr) {
        let path = self.lookup_path_by_ino(ino);

        match self.lookup_cached_or_s3(&path) {
            Some(meta) => {
                let attr = self.make_attr(&meta);
                reply.attr(&TTL, &attr);
            }
            None => {
                reply.error(ENOENT);
            }
        }
    }

    fn readdir(
        &mut self,
        _req: &Request,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let path = self.lookup_path_by_ino(ino);

        let is_dir = self.metadata.get(&path).ok().flatten().map(|m| m.is_dir).unwrap_or(false);
        if !is_dir && path != "/" {
            reply.error(ENOTDIR);
            return;
        }

        let entries = match self.list_dir_full(&path) {
            Ok(e) => e,
            Err(e) => {
                log::error!("Failed to list directory {}: {}", path, e);
                reply.error(EIO);
                return;
            }
        };

        let parent_path = Path::new(&path)
            .parent()
            .map(|p| {
                let s = p.to_string_lossy().to_string();
                if s.is_empty() { "/".to_string() } else { s }
            })
            .unwrap_or_else(|| "/".to_string());

        if offset == 0 {
            reply.add(self.ino_for_path(&path), 0, FileType::Directory, ".");
            reply.add(
                self.ino_for_path(&parent_path),
                1,
                FileType::Directory,
                "..",
            );
        }

        for (idx, entry) in entries.iter().enumerate() {
            let idx = idx as i64 + 2;
            if idx <= offset {
                continue;
            }

            let name = Path::new(&entry.path)
                .file_name()
                .unwrap_or_else(|| OsStr::new(""))
                .to_owned();

            let file_type = if entry.is_dir {
                FileType::Directory
            } else {
                FileType::RegularFile
            };

            let entry_ino = self.ino_for_path(&entry.path);
            self.ino_to_path.lock().insert(entry_ino, entry.path.clone());

            if reply.add(entry_ino, idx, file_type, name) {
                break;
            }
        }

        reply.ok();
    }

    fn open(&mut self, _req: &Request, ino: u64, flags: i32, reply: ReplyOpen) {
        let path = self.lookup_path_by_ino(ino);

        let is_dir = self.metadata.get(&path).ok().flatten().map(|m| m.is_dir).unwrap_or(false);
        if is_dir {
            reply.error(ENOENT);
            return;
        }

        let data = match self.s3.download_file(&path) {
            Ok(d) => {
                if d.is_empty() {
                    Vec::new()
                } else {
                    match compression::decompress_all(&[d]) {
                        Ok(decompressed) => decompressed,
                        Err(e) => {
                            log::error!("Failed to decompress file {}: {}", path, e);
                            reply.error(EIO);
                            return;
                        }
                    }
                }
            }
            Err(e) => {
                log::warn!("File {} not found in S3, creating empty: {}", path, e);
                Vec::new()
            }
        };

        let fh = self.alloc_fh();
        self.open_files.lock().insert(
            fh,
            OpenFile {
                data,
                dirty: false,
            },
        );

        reply.opened(fh, FOPEN_DIRECT_IO);
    }

    fn read(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock: Option<u64>,
        reply: ReplyData,
    ) {
        let files = self.open_files.lock();
        let file = match files.get(&fh) {
            Some(f) => f,
            None => {
                reply.error(ENOENT);
                return;
            }
        };

        let offset = offset as usize;
        let size = size as usize;
        let end = offset + size;

        if offset >= file.data.len() {
            reply.data(&[]);
            return;
        }

        let end = end.min(file.data.len());
        reply.data(&file.data[offset..end]);
    }

    fn write(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock: Option<u64>,
        reply: ReplyWrite,
    ) {
        let mut files = self.open_files.lock();
        let file = match files.get_mut(&fh) {
            Some(f) => f,
            None => {
                reply.error(ENOENT);
                return;
            }
        };

        let offset = offset as usize;
        let end = offset + data.len();

        if end > file.data.len() {
            file.data.resize(end, 0);
        }

        file.data[offset..end].copy_from_slice(data);
        file.dirty = true;

        reply.written(data.len() as u32);
    }

    fn flush(&mut self, _req: &Request, _ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        reply.ok();
    }

    fn release(
        &mut self,
        _req: &Request,
        ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: u64,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let path = self.lookup_path_by_ino(ino);

        let mut files = self.open_files.lock();
        if let Some(file) = files.remove(&fh) {
            if file.dirty && !path.is_empty() {
                if let Err(e) = self.write_and_upload(&path, &file.data) {
                    log::error!("Failed to upload file {}: {}", path, e);
                    reply.error(EIO);
                    return;
                }
            }
        }

        reply.ok();
    }

    fn create(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        mode: u32,
        flags: i32,
        reply: ReplyEntry,
    ) {
        let path = self.path_from_request(parent, name);

        if self.lookup_cached_or_s3(&path).is_some() {
            reply.error(EEXIST);
            return;
        }

        let _ = self.ensure_parent_dir(&path);

        let meta = match self.write_and_upload(&path, &[]) {
            Ok(m) => m,
            Err(e) => {
                log::error!("Failed to create file {}: {}", path, e);
                reply.error(EIO);
                return;
            }
        };

        let ino = self.ino_for_path(&path);
        self.ino_to_path.lock().insert(ino, path);

        let fh = self.alloc_fh();
        self.open_files.lock().insert(
            fh,
            OpenFile {
                data: Vec::new(),
                dirty: false,
            },
        );

        let attr = self.make_attr(&meta);
        reply.entry(&TTL, &attr, 0);
    }

    fn mkdir(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        reply: ReplyEntry,
    ) {
        let path = self.path_from_request(parent, name);

        if self.lookup_cached_or_s3(&path).is_some() {
            reply.error(EEXIST);
            return;
        }

        let _ = self.ensure_parent_dir(&path);

        let meta = FileMetadata {
            path: path.clone(),
            etag: String::new(),
            compressed_size: 0,
            original_size: 0,
            last_modified: OffsetDateTime::now_utc(),
            is_dir: true,
            chunk_count: 0,
            chunk_size: DEFAULT_CHUNK_SIZE,
        };

        if let Err(e) = self.metadata.upsert(&meta) {
            log::error!("Failed to create directory {}: {}", path, e);
            reply.error(EIO);
            return;
        }

        let ino = self.ino_for_path(&path);
        self.ino_to_path.lock().insert(ino, path);

        let attr = self.make_attr(&meta);
        reply.entry(&TTL, &attr, 0);
    }

    fn unlink(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let path = self.path_from_request(parent, name);

        match self.s3.delete_file(&path) {
            Ok(_) => {}
            Err(e) => {
                log::warn!("Failed to delete file from S3 {}: {}", path, e);
            }
        }

        if let Err(e) = self.metadata.delete(&path) {
            log::error!("Failed to delete metadata for {}: {}", path, e);
            reply.error(EIO);
            return;
        }

        let ino = self.ino_for_path(&path);
        self.ino_to_path.lock().remove(&ino);

        reply.ok();
    }

    fn rmdir(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let path = self.path_from_request(parent, name);

        match self.metadata.list_directory(&path) {
            Ok(entries) if !entries.is_empty() => {
                reply.error(libc::ENOTEMPTY);
                return;
            }
            _ => {}
        }

        if let Err(e) = self.metadata.delete(&path) {
            log::error!("Failed to delete directory metadata {}: {}", path, e);
            reply.error(EIO);
            return;
        }

        let ino = self.ino_for_path(&path);
        self.ino_to_path.lock().remove(&ino);

        reply.ok();
    }

    fn rename(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        let old_path = self.path_from_request(parent, name);
        let new_path = self.path_from_request(newparent, newname);

        let meta = match self.lookup_cached_or_s3(&old_path) {
            Some(m) => m,
            None => {
                reply.error(ENOENT);
                return;
            }
        };

        if meta.is_dir {
            reply.error(EPERM);
            return;
        }

        let data = match self.s3.download_file(&old_path) {
            Ok(d) => d,
            Err(e) => {
                log::error!("Failed to download file for rename {}: {}", old_path, e);
                reply.error(EIO);
                return;
            }
        };

        let compressed = ChunkedCompressedData {
            chunks: vec![data],
            original_size: meta.original_size,
            compressed_size: meta.compressed_size,
            chunk_size: meta.chunk_size,
            etag: meta.etag.clone(),
        };

        match self.s3.upload_file(&new_path, &compressed) {
            Ok(etag) => {
                let mut new_meta = meta.clone();
                new_meta.path = new_path.clone();
                new_meta.etag = etag;
                new_meta.last_modified = OffsetDateTime::now_utc();

                if let Err(e) = self.metadata.upsert(&new_meta) {
                    log::error!("Failed to upsert renamed metadata: {}", e);
                    reply.error(EIO);
                    return;
                }

                let _ = self.s3.delete_file(&old_path);
                let _ = self.metadata.delete(&old_path);

                let old_ino = self.ino_for_path(&old_path);
                let new_ino = self.ino_for_path(&new_path);
                let mut ino_map = self.ino_to_path.lock();
                ino_map.remove(&old_ino);
                ino_map.insert(new_ino, new_path);

                reply.ok();
            }
            Err(e) => {
                log::error!("Failed to upload renamed file {}: {}", new_path, e);
                reply.error(EIO);
            }
        }
    }

    fn truncate(
        &mut self,
        _req: &Request,
        ino: u64,
        _size: u64,
        reply: ReplyAttr,
    ) {
        let path = self.lookup_path_by_ino(ino);
        if path.contains("unknown_ino") {
            reply.error(ENOENT);
            return;
        }

        match self.write_and_upload(&path, &[]) {
            Ok(meta) => {
                let attr = self.make_attr(&meta);
                reply.attr(&TTL, &attr);
            }
            Err(e) => {
                log::error!("Failed to truncate file {}: {}", path, e);
                reply.error(EIO);
            }
        }
    }

    fn setattr(
        &mut self,
        _req: &Request,
        ino: u64,
        attr: FileAttr,
        _to_set: fuser::Setattr,
        reply: ReplyAttr,
    ) {
        let path = self.lookup_path_by_ino(ino);
        if path.contains("unknown_ino") {
            reply.error(ENOENT);
            return;
        }

        match self.metadata.get(&path).ok().flatten() {
            Some(mut meta) => {
                meta.last_modified = OffsetDateTime::now_utc();
                if let Err(e) = self.metadata.upsert(&meta) {
                    log::error!("Failed to setattr for {}: {}", path, e);
                    reply.error(EIO);
                    return;
                }
                let attr = self.make_attr(&meta);
                reply.attr(&TTL, &attr);
            }
            None => {
                reply.error(ENOENT);
            }
        }
    }
}

pub fn mount_options(allow_root: bool, allow_other: bool) -> Vec<MountOption> {
    let mut options = vec![
        MountOption::AutoUnmount,
        MountOption::DefaultPermissions,
        MountOption::FSName("s3fs".to_string()),
    ];

    if allow_root {
        options.push(MountOption::AllowRoot);
    }
    if allow_other {
        options.push(MountOption::AllowOther);
    }

    options
}
