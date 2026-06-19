use anyhow::{anyhow, Context, Result};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_sdk_s3::Client as S3Client;
use bytes::Bytes;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::runtime::Runtime;

use crate::compression::ChunkedCompressedData;

const MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024;

pub struct S3Backend {
    client: S3Client,
    bucket: String,
    prefix: String,
    runtime: Arc<Runtime>,
}

impl S3Backend {
    pub async fn new(bucket: String, prefix: Option<String>, endpoint: Option<String>) -> Result<Self> {
        let mut config_loader = aws_config::from_env();

        if let Some(endpoint) = &endpoint {
            config_loader = config_loader.endpoint_url(endpoint);
        }

        let config = config_loader.load().await;
        let s3_config = aws_sdk_s3::config::Builder::from(&config)
            .force_path_style(endpoint.is_some())
            .build();

        let client = S3Client::from_conf(s3_config);
        let runtime = Arc::new(Runtime::new().context("Failed to create tokio runtime")?);

        Ok(Self {
            client,
            bucket,
            prefix: prefix.unwrap_or_default(),
            runtime,
        })
    }

    fn s3_key(&self, path: &str) -> String {
        let path = path.trim_start_matches('/');
        if self.prefix.is_empty() {
            path.to_string()
        } else {
            format!("{}/{}", self.prefix.trim_end_matches('/'), path)
        }
    }

    fn from_s3_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            format!("/{}", key)
        } else {
            let prefix = format!("{}/", self.prefix.trim_end_matches('/'));
            format!("/{}", key.trim_start_matches(&prefix))
        }
    }

    pub fn upload_file(
        &self,
        path: &str,
        compressed_data: &ChunkedCompressedData,
    ) -> Result<String> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();

        self.runtime.block_on(async move {
            if compressed_data.chunks.len() == 1
                && compressed_data.compressed_size < MULTIPART_THRESHOLD as u64
            {
                Self::upload_single_part(&client, &bucket, &key, &compressed_data.chunks[0]).await
            } else {
                Self::upload_multipart(&client, &bucket, &key, &compressed_data.chunks).await
            }
        })
    }

    async fn upload_single_part(
        client: &S3Client,
        bucket: &str,
        key: &str,
        data: &[u8],
    ) -> Result<String> {
        let body = ByteStream::from(Bytes::copy_from_slice(data));

        let resp = client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body)
            .send()
            .await
            .context("Failed to upload object to S3")?;

        Ok(resp.e_tag.unwrap_or_default().trim_matches('"').to_string())
    }

    async fn upload_multipart(
        client: &S3Client,
        bucket: &str,
        key: &str,
        chunks: &[Vec<u8>],
    ) -> Result<String> {
        let create_resp = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .context("Failed to initiate multipart upload")?;

        let upload_id = create_resp
            .upload_id
            .ok_or_else(|| anyhow!("No upload ID returned"))?;

        let mut completed_parts = Vec::new();

        for (i, chunk) in chunks.iter().enumerate() {
            let part_number = (i + 1) as i32;
            let body = ByteStream::from(Bytes::copy_from_slice(chunk));

            let upload_resp = client
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .body(body)
                .send()
                .await
                .with_context(|| format!("Failed to upload part {}", part_number))?;

            completed_parts.push(
                CompletedPart::builder()
                    .set_e_tag(upload_resp.e_tag)
                    .part_number(part_number)
                    .build(),
            );
        }

        let completed_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(completed_parts))
            .build();

        let complete_resp = client
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(completed_upload)
            .send()
            .await
            .context("Failed to complete multipart upload")?;

        Ok(complete_resp
            .e_tag
            .unwrap_or_default()
            .trim_matches('"')
            .to_string())
    }

    pub fn download_chunk(&self, path: &str, chunk_index: u32) -> Result<Vec<u8>> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let chunk_key = format!("{}.part{}", key, chunk_index);

        self.runtime.block_on(async move {
            let resp = client
                .get_object()
                .bucket(&bucket)
                .key(&chunk_key)
                .send()
                .await
                .with_context(|| format!("Failed to download chunk {} of {}", chunk_index, path))?;

            let data = resp
                .body
                .collect()
                .await
                .context("Failed to read chunk body")?
                .into_bytes()
                .to_vec();

            Ok(data)
        })
    }

    pub fn download_file(&self, path: &str) -> Result<Vec<u8>> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();

        self.runtime.block_on(async move {
            let resp = client
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .with_context(|| format!("Failed to download file {}", path))?;

            let data = resp
                .body
                .collect()
                .await
                .context("Failed to read file body")?
                .into_bytes()
                .to_vec();

            Ok(data)
        })
    }

    pub fn download_range(&self, path: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let range = format!("bytes={}-{}", start, end);

        self.runtime.block_on(async move {
            let resp = client
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .range(range)
                .send()
                .await
                .with_context(|| format!("Failed to download range {}-{} of {}", start, end, path))?;

            let data = resp
                .body
                .collect()
                .await
                .context("Failed to read range body")?
                .into_bytes()
                .to_vec();

            Ok(data)
        })
    }

    pub fn delete_file(&self, path: &str) -> Result<()> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();

        self.runtime.block_on(async move {
            client
                .delete_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .with_context(|| format!("Failed to delete file {}", path))?;
            Ok(())
        })
    }

    pub fn list_objects(&self, prefix: &str) -> Result<Vec<S3ObjectInfo>> {
        let s3_prefix = self.s3_key(prefix);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let backend_prefix = self.prefix.clone();

        self.runtime.block_on(async move {
            let mut objects = Vec::new();
            let mut continuation_token: Option<String> = None;

            loop {
                let mut req = client
                    .list_objects_v2()
                    .bucket(&bucket)
                    .prefix(&s3_prefix)
                    .delimiter("/");

                if let Some(token) = continuation_token {
                    req = req.continuation_token(token);
                }

                let resp = req
                    .send()
                    .await
                    .with_context(|| format!("Failed to list objects with prefix {}", s3_prefix))?;

                if let Some(contents) = resp.contents {
                    for obj in contents {
                        let key = obj.key.unwrap_or_default();
                        let path = if backend_prefix.is_empty() {
                            format!("/{}", key)
                        } else {
                            let prefix = format!("{}/", backend_prefix.trim_end_matches('/'));
                            format!("/{}", key.trim_start_matches(&prefix))
                        };

                        objects.push(S3ObjectInfo {
                            path,
                            key,
                            size: obj.size.unwrap_or(0) as u64,
                            etag: obj.e_tag.unwrap_or_default().trim_matches('"').to_string(),
                            last_modified: obj
                                .last_modified
                                .map(|dt| OffsetDateTime::from_unix_timestamp_nanos(
                                    dt.as_secs() as i128 * 1_000_000_000
                                        + dt.subsec_nanos() as i128,
                                )
                                .unwrap_or_else(|_| OffsetDateTime::now_utc()))
                                .unwrap_or_else(OffsetDateTime::now_utc),
                            is_dir: false,
                        });
                    }
                }

                if let Some(prefixes) = resp.common_prefixes {
                    for p in prefixes {
                        let key = p.prefix.unwrap_or_default();
                        let path = if backend_prefix.is_empty() {
                            format!("/{}", key.trim_end_matches('/'))
                        } else {
                            let prefix_str = format!("{}/", backend_prefix.trim_end_matches('/'));
                            format!(
                                "/{}",
                                key.trim_start_matches(&prefix_str).trim_end_matches('/')
                            )
                        };

                        objects.push(S3ObjectInfo {
                            path,
                            key,
                            size: 0,
                            etag: String::new(),
                            last_modified: OffsetDateTime::now_utc(),
                            is_dir: true,
                        });
                    }
                }

                continuation_token = resp.next_continuation_token;
                if continuation_token.is_none() {
                    break;
                }
            }

            Ok(objects)
        })
    }

    pub fn head_object(&self, path: &str) -> Result<Option<S3ObjectInfo>> {
        let key = self.s3_key(path);
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let backend_prefix = self.prefix.clone();

        self.runtime.block_on(async move {
            let result = client
                .head_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await;

            match result {
                Ok(resp) => {
                    let path = if backend_prefix.is_empty() {
                        format!("/{}", key)
                    } else {
                        let prefix = format!("{}/", backend_prefix.trim_end_matches('/'));
                        format!("/{}", key.trim_start_matches(&prefix))
                    };

                    Ok(Some(S3ObjectInfo {
                        path,
                        key,
                        size: resp.content_length.unwrap_or(0) as u64,
                        etag: resp.e_tag.unwrap_or_default().trim_matches('"').to_string(),
                        last_modified: resp
                            .last_modified
                            .map(|dt| OffsetDateTime::from_unix_timestamp_nanos(
                                dt.as_secs() as i128 * 1_000_000_000
                                    + dt.subsec_nanos() as i128,
                            )
                            .unwrap_or_else(|_| OffsetDateTime::now_utc()))
                            .unwrap_or_else(OffsetDateTime::now_utc),
                        is_dir: false,
                    }))
                }
                Err(e) => {
                    if let aws_sdk_s3::error::SdkError::ServiceError(service_err) = &e {
                        if service_err.raw().status().as_u16() == 404 {
                            return Ok(None);
                        }
                    }
                    Err(e).with_context(|| format!("Failed to head object {}", path))
                }
            }
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }
}

#[derive(Debug, Clone)]
pub struct S3ObjectInfo {
    pub path: String,
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub last_modified: OffsetDateTime,
    pub is_dir: bool,
}

#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: Option<String>,
    pub endpoint: Option<String>,
    pub cache_dir: Option<std::path::PathBuf>,
}

impl S3Config {
    pub fn new(bucket: String) -> Self {
        Self {
            bucket,
            prefix: None,
            endpoint: None,
            cache_dir: None,
        }
    }

    pub fn with_prefix(mut self, prefix: String) -> Self {
        self.prefix = Some(prefix);
        self
    }

    pub fn with_endpoint(mut self, endpoint: String) -> Self {
        self.endpoint = Some(endpoint);
        self
    }

    pub fn with_cache_dir<P: AsRef<Path>>(mut self, path: P) -> Self {
        self.cache_dir = Some(path.as_ref().to_path_buf());
        self
    }
}

pub struct ChunkCache {
    cache: parking_lot::Mutex<HashMap<String, Vec<u8>>>,
    max_entries: usize,
}

impl ChunkCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            cache: parking_lot::Mutex::new(HashMap::new()),
            max_entries,
        }
    }

    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.cache.lock().get(key).cloned()
    }

    pub fn insert(&self, key: String, value: Vec<u8>) {
        let mut cache = self.cache.lock();
        if cache.len() >= self.max_entries {
            if let Some(first_key) = cache.keys().next().cloned() {
                cache.remove(&first_key);
            }
        }
        cache.insert(key, value);
    }

    pub fn clear(&self) {
        self.cache.lock().clear();
    }
}
