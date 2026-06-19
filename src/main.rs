#![cfg_attr(not(feature = "fuse"), allow(dead_code, unused_imports))]

pub mod compression;
#[cfg(feature = "fuse")]
pub mod filesystem;
pub mod metadata;
pub mod s3_client;

use anyhow::{Context, Result};
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "mount_s3", version, about = "FUSE-based S3 mount tool with ZSTD compression")]
struct Args {
    #[arg(short = 'b', long = "bucket", help = "S3 bucket name")]
    bucket: String,

    #[arg(help = "Mount point directory")]
    mount_point: PathBuf,

    #[arg(short = 'p', long = "prefix", help = "S3 key prefix")]
    prefix: Option<String>,

    #[arg(short = 'e', long = "endpoint", help = "S3 endpoint URL (for S3-compatible storage)")]
    endpoint: Option<String>,

    #[arg(long = "cache-dir", help = "Metadata cache directory")]
    cache_dir: Option<PathBuf>,

    #[arg(long = "allow-root", help = "Allow root user to access the filesystem")]
    allow_root: bool,

    #[arg(long = "allow-other", help = "Allow other users to access the filesystem")]
    allow_other: bool,

    #[arg(long = "foreground", short = 'f', help = "Run in foreground (do not daemonize)")]
    foreground: bool,

    #[arg(short = 'v', long = "verbose", help = "Enable verbose logging")]
    verbose: bool,

    #[arg(long = "clear-cache", help = "Clear metadata cache before mounting")]
    clear_cache: bool,
}

#[cfg(feature = "fuse")]
#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    if args.verbose {
        std::env::set_var("RUST_LOG", "debug");
    } else {
        std::env::set_var("RUST_LOG", "info");
    }
    env_logger::init();

    if !args.mount_point.exists() {
        anyhow::bail!(
            "Mount point does not exist: {}",
            args.mount_point.display()
        );
    }

    if !args.mount_point.is_dir() {
        anyhow::bail!(
            "Mount point is not a directory: {}",
            args.mount_point.display()
        );
    }

    let cache_dir = args.cache_dir.clone().unwrap_or_else(|| {
        let mut cache = dirs::cache_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
        cache.push("mount_s3");
        cache.push(&args.bucket);
        cache
    });

    log::info!("Mounting S3 bucket '{}' to {}", args.bucket, args.mount_point.display());
    log::info!("Metadata cache directory: {}", cache_dir.display());
    if let Some(prefix) = &args.prefix {
        log::info!("S3 prefix: {}", prefix);
    }
    if let Some(endpoint) = &args.endpoint {
        log::info!("S3 endpoint: {}", endpoint);
    }

    let fs = filesystem::S3Filesystem::new(
        args.bucket.clone(),
        args.prefix.clone(),
        args.endpoint.clone(),
        &cache_dir,
        &args.mount_point,
    )
    .await
    .context("Failed to initialize S3 filesystem")?;

    if args.clear_cache {
        log::info!("Clearing metadata cache...");
        fs.metadata.clear().context("Failed to clear cache")?;
        fs.refresh_root_metadata()?;
    }

    let options = filesystem::mount_options(args.allow_root, args.allow_other);

    log::info!("Filesystem ready, mounting...");

    fuser::mount2(fs, &args.mount_point, &options).context("Failed to mount filesystem")?;

    Ok(())
}

#[cfg(not(feature = "fuse"))]
fn main() -> Result<()> {
    println!("mount_s3: FUSE feature not enabled. This tool requires Linux/macOS with FUSE support.");
    println!("");
    println!("To build on Linux:");
    println!("  1. Install libfuse-dev: sudo apt-get install libfuse3-dev pkg-config");
    println!("  2. Build with: cargo build --release");
    println!("");
    println!("Usage: ./mount_s3 -b my-bucket /mnt/s3");
    Ok(())
}
