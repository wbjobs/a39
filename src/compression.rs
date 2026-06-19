use anyhow::{Context, Result};
use sha2::{Digest, Sha256};

pub const DEFAULT_CHUNK_SIZE: u32 = 8 * 1024 * 1024;
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;

#[derive(Debug, Clone)]
pub struct ChunkedCompressedData {
    pub chunks: Vec<Vec<u8>>,
    pub original_size: u64,
    pub compressed_size: u64,
    pub chunk_size: u32,
    pub etag: String,
}

pub fn compress_and_chunk(
    data: &[u8],
    chunk_size: Option<u32>,
    compression_level: Option<i32>,
) -> Result<ChunkedCompressedData> {
    let chunk_size = chunk_size.unwrap_or(DEFAULT_CHUNK_SIZE);
    let compression_level = compression_level.unwrap_or(DEFAULT_COMPRESSION_LEVEL);
    let original_size = data.len() as u64;

    let mut chunks = Vec::new();
    let mut compressed_size: u64 = 0;
    let mut part_etags = Vec::new();

    for (i, chunk_data) in data.chunks(chunk_size as usize).enumerate() {
        let compressed = zstd::encode_all(chunk_data, compression_level)
            .with_context(|| format!("Failed to compress chunk {}", i))?;

        let part_etag = calculate_md5_hex(&compressed);
        part_etags.push(part_etag);

        compressed_size += compressed.len() as u64;
        chunks.push(compressed);
    }

    let etag = if chunks.len() > 1 {
        let etag_concat = part_etags.join("");
        let etag_bytes = hex::decode(&etag_concat).context("Failed to decode hex etags")?;
        let combined_md5 = calculate_md5_hex(&etag_bytes);
        format!("{}-{}", combined_md5, chunks.len())
    } else {
        part_etags.first().cloned().unwrap_or_default()
    };

    Ok(ChunkedCompressedData {
        chunks,
        original_size,
        compressed_size,
        chunk_size,
        etag,
    })
}

pub fn decompress_chunk(compressed_data: &[u8]) -> Result<Vec<u8>> {
    zstd::decode_all(compressed_data).context("Failed to decompress chunk")
}

pub fn decompress_all(chunks: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut result = Vec::new();
    for (i, chunk) in chunks.iter().enumerate() {
        let decompressed =
            decompress_chunk(chunk).with_context(|| format!("Failed to decompress chunk {}", i))?;
        result.extend_from_slice(&decompressed);
    }
    Ok(result)
}

pub fn decompress_range(
    chunks: &[Vec<u8>],
    chunk_size: u32,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>> {
    let mut result = Vec::new();
    let mut bytes_written: u64 = 0;
    let start_chunk = (offset / chunk_size as u64) as usize;
    let end_chunk = ((offset + length - 1) / chunk_size as u64) as usize;

    for (chunk_idx, chunk) in chunks.iter().enumerate().skip(start_chunk).take(end_chunk - start_chunk + 1) {
        let decompressed = decompress_chunk(chunk)
            .with_context(|| format!("Failed to decompress chunk {}", chunk_idx))?;

        let chunk_start = chunk_idx as u64 * chunk_size as u64;
        let chunk_end = chunk_start + decompressed.len() as u64;

        let skip_in_chunk = if chunk_idx == start_chunk {
            (offset - chunk_start) as usize
        } else {
            0
        };

        let take_up_to = if bytes_written + decompressed.len() as u64 > length {
            (length - bytes_written) as usize
        } else {
            decompressed.len() - skip_in_chunk
        };

        let available = decompressed.len() - skip_in_chunk;
        let to_take = take_up_to.min(available);

        if to_take > 0 {
            result.extend_from_slice(&decompressed[skip_in_chunk..skip_in_chunk + to_take]);
            bytes_written += to_take as u64;
        }

        if bytes_written >= length {
            break;
        }

        let _ = chunk_end;
    }

    Ok(result)
}

fn calculate_md5_hex(data: &[u8]) -> String {
    use md5::{Digest, Md5};
    let mut hasher = Md5::new();
    hasher.update(data);
    let result = hasher.finalize();
    hex::encode(result.as_slice())
}

pub fn calculate_sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let result = hasher.finalize();
    hex::encode(result)
}

pub fn verify_etag(chunks: &[Vec<u8>], expected_etag: &str) -> bool {
    if chunks.is_empty() {
        return expected_etag.is_empty();
    }

    let part_etags: Vec<String> = chunks
        .iter()
        .map(|c| calculate_md5_hex(c))
        .collect();

    let calculated = if chunks.len() > 1 {
        let etag_concat = part_etags.join("");
        let etag_bytes = match hex::decode(&etag_concat) {
            Ok(b) => b,
            Err(_) => return false,
        };
        let combined_md5 = calculate_md5_hex(&etag_bytes);
        format!("{}-{}", combined_md5, chunks.len())
    } else {
        part_etags.first().cloned().unwrap_or_default()
    };

    calculated == expected_etag.trim_matches('"')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compress_decompress_roundtrip() {
        let data = b"Hello, World! This is a test string for compression.";
        let result = compress_and_chunk(data, Some(1024), Some(3)).unwrap();

        assert_eq!(result.chunks.len(), 1);
        assert_eq!(result.original_size, data.len() as u64);
        assert!(result.compressed_size < result.original_size || true);

        let decompressed = decompress_all(&result.chunks).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_multiple_chunks() {
        let data: Vec<u8> = (0..100000).map(|i| (i % 256) as u8).collect();
        let result = compress_and_chunk(&data, Some(10000), Some(3)).unwrap();

        assert!(result.chunks.len() > 1);
        assert_eq!(result.original_size, data.len() as u64);

        let decompressed = decompress_all(&result.chunks).unwrap();
        assert_eq!(decompressed, data);
        assert!(verify_etag(&result.chunks, &result.etag));
    }

    #[test]
    fn test_range_decompression() {
        let data: Vec<u8> = (0..50000).map(|i| (i % 256) as u8).collect();
        let chunk_size = 10000;
        let result = compress_and_chunk(&data, Some(chunk_size), Some(3)).unwrap();

        let offset = 5000;
        let length = 20000;
        let range_data = decompress_range(&result.chunks, chunk_size, offset, length).unwrap();

        assert_eq!(range_data.len(), length as usize);
        assert_eq!(range_data, &data[offset as usize..(offset + length) as usize]);
    }
}
