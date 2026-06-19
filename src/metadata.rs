use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use time::OffsetDateTime;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileMetadata {
    pub path: String,
    pub etag: String,
    pub compressed_size: u64,
    pub original_size: u64,
    pub last_modified: OffsetDateTime,
    pub is_dir: bool,
    pub chunk_count: u32,
    pub chunk_size: u32,
}

pub struct MetadataCache {
    conn: Mutex<Connection>,
    db_path: PathBuf,
}

impl MetadataCache {
    pub fn new(cache_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(cache_dir).context("Failed to create cache directory")?;
        let db_path = cache_dir.join("metadata.db");
        let conn = Connection::open(&db_path).context("Failed to open SQLite database")?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS files (
                path TEXT PRIMARY KEY,
                etag TEXT NOT NULL,
                compressed_size INTEGER NOT NULL,
                original_size INTEGER NOT NULL,
                last_modified INTEGER NOT NULL,
                is_dir INTEGER NOT NULL DEFAULT 0,
                chunk_count INTEGER NOT NULL DEFAULT 0,
                chunk_size INTEGER NOT NULL DEFAULT 8388608
            )",
            [],
        )
        .context("Failed to create files table")?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_files_parent ON files(path)",
            [],
        )
        .context("Failed to create index")?;

        Ok(Self {
            conn: Mutex::new(conn),
            db_path,
        })
    }

    pub fn upsert(&self, metadata: &FileMetadata) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let last_modified_ns = metadata.last_modified.unix_timestamp_nanos() as i64;

        conn.execute(
            "INSERT OR REPLACE INTO files 
             (path, etag, compressed_size, original_size, last_modified, 
              is_dir, chunk_count, chunk_size)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                metadata.path,
                metadata.etag,
                metadata.compressed_size as i64,
                metadata.original_size as i64,
                last_modified_ns,
                metadata.is_dir as i32,
                metadata.chunk_count as i32,
                metadata.chunk_size as i32,
            ],
        )
        .context("Failed to upsert file metadata")?;

        Ok(())
    }

    pub fn get(&self, path: &str) -> Result<Option<FileMetadata>> {
        let conn = self.conn.lock().unwrap();
        let result = conn
            .query_row(
                "SELECT path, etag, compressed_size, original_size, last_modified, 
                        is_dir, chunk_count, chunk_size 
                 FROM files WHERE path = ?1",
                params![path],
                |row| {
                    let last_modified_ns: i64 = row.get(4)?;
                    let last_modified = OffsetDateTime::from_unix_timestamp_nanos(
                        last_modified_ns as i128,
                    )
                    .unwrap_or_else(|_| OffsetDateTime::now_utc());

                    Ok(FileMetadata {
                        path: row.get(0)?,
                        etag: row.get(1)?,
                        compressed_size: row.get::<_, i64>(2)? as u64,
                        original_size: row.get::<_, i64>(3)? as u64,
                        last_modified,
                        is_dir: row.get::<_, i32>(5)? != 0,
                        chunk_count: row.get::<_, i32>(6)? as u32,
                        chunk_size: row.get::<_, i32>(7)? as u32,
                    })
                },
            )
            .optional()
            .context("Failed to query file metadata")?;

        Ok(result)
    }

    pub fn delete(&self, path: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM files WHERE path = ?1", params![path])
            .context("Failed to delete file metadata")?;

        let prefix = format!("{}/", path.trim_end_matches('/'));
        conn.execute(
            "DELETE FROM files WHERE path LIKE ?1",
            params![format!("{}%", prefix)],
        )
        .context("Failed to delete child metadata")?;

        Ok(())
    }

    pub fn list_directory(&self, dir_path: &str) -> Result<Vec<FileMetadata>> {
        let conn = self.conn.lock().unwrap();
        let prefix = if dir_path == "/" {
            String::new()
        } else {
            format!("{}/", dir_path.trim_end_matches('/'))
        };

        let mut stmt = conn
            .prepare(
                "SELECT path, etag, compressed_size, original_size, last_modified, 
                        is_dir, chunk_count, chunk_size 
                 FROM files 
                 WHERE path LIKE ?1 
                 AND path NOT LIKE ?2",
            )
            .context("Failed to prepare statement")?;

        let rows = stmt
            .query_map(
                params![format!("{}%", prefix), format!("%/%/%", prefix)],
                |row| {
                    let last_modified_ns: i64 = row.get(4)?;
                    let last_modified = OffsetDateTime::from_unix_timestamp_nanos(
                        last_modified_ns as i128,
                    )
                    .unwrap_or_else(|_| OffsetDateTime::now_utc());

                    Ok(FileMetadata {
                        path: row.get(0)?,
                        etag: row.get(1)?,
                        compressed_size: row.get::<_, i64>(2)? as u64,
                        original_size: row.get::<_, i64>(3)? as u64,
                        last_modified,
                        is_dir: row.get::<_, i32>(5)? != 0,
                        chunk_count: row.get::<_, i32>(6)? as u32,
                        chunk_size: row.get::<_, i32>(7)? as u32,
                    })
                },
            )
            .context("Failed to query directory")?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row.context("Failed to read row")?);
        }

        Ok(results)
    }

    pub fn update_etag(&self, path: &str, etag: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE files SET etag = ?1, last_modified = ?2 WHERE path = ?3",
            params![
                etag,
                OffsetDateTime::now_utc().unix_timestamp_nanos() as i64,
                path
            ],
        )
        .context("Failed to update etag")?;
        Ok(())
    }

    pub fn clear(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM files", []).context("Failed to clear cache")?;
        Ok(())
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }
}
