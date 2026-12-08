mod dynamictable;
mod fileformat;
mod tools;

use std::error::Error;

use fileformat::spaced_select::{Case, ParquetWrite, VortexEncoding, VortexWrite};
use parquet::basic::{Compression, Encoding};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .try_init()
        .map_err(|error| -> Box<dyn Error> { error })?;
    dynamictable::ojv::run(1_000, 100).await?;
    fileformat::spaced_select::run(Case {
        sf: 0.1,
        selectivity: 0.001,
        vortex: VortexWrite {
            row_block_rows: 8192,
            coalesce_bytes: Some(1_048_576),
            encoding: VortexEncoding::Default,
        },
        parquet: ParquetWrite {
            row_group_rows: 65_536,
            page_rows: 8192,
            page_bytes: 1_048_576,
            fallback_encoding: Encoding::PLAIN,
            compression: Compression::LZ4_RAW,
            dictionary: true,
        },
    })
    .await
}
