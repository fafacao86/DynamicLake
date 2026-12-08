use std::error::Error;
use std::fmt::Write;
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{RecordBatch, cast::AsArray};
use arrow::compute::concat_batches;
use arrow::datatypes::{Field, Schema, SchemaRef};
use futures::{StreamExt, pin_mut, stream};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
};
use parquet::basic::{Compression, Encoding};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::WriterProperties;
use sha2::{Digest, Sha256};
use vortex::VortexSessionDefault;
use vortex::array::{ArrayRef, ExecutionCtx, VortexSessionExecute, stream::ArrayStreamAdapter};
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::Buffer;
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::editions::DEFAULT_CORE_EDITION;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::{VortexWrite as _, runtime::tokio::TokioRuntime, std_file::FileWrite};
use vortex::scan::{selection::Selection, strict_sorted_buffer::StrictSortedBuffer};
use vortex::session::VortexSession;

use super::lineitem::{self, INPUT_BATCH_ROWS};

// Bump when the generator, schema or default writer behavior changes.
const CACHE_VERSION: u32 = 1;
const REPEATS: usize = 2;

#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum VortexEncoding {
    Plain,
    Default,
    Compact,
}

#[derive(Clone, Copy)]
pub(crate) struct VortexWrite {
    pub row_block_rows: usize,
    pub coalesce_bytes: Option<u64>,
    pub encoding: VortexEncoding,
}

#[derive(Clone, Copy)]
pub(crate) struct ParquetWrite {
    pub row_group_rows: usize,
    pub page_rows: usize,
    pub page_bytes: usize,
    pub fallback_encoding: Encoding,
    pub compression: Compression,
    pub dictionary: bool,
}

pub(crate) struct Case {
    pub sf: f64,
    pub selectivity: f64,
    pub vortex: VortexWrite,
    pub parquet: ParquetWrite,
}

pub(crate) async fn run(case: Case) -> Result<(), Box<dyn Error>> {
    if !case.sf.is_finite() || case.sf <= 0.0 {
        return Err("sf must be positive and finite".into());
    }
    if !(0.0 < case.selectivity && case.selectivity <= 1.0) {
        return Err("selectivity must be in (0, 1]".into());
    }
    let vortex = case.vortex;
    let parquet = case.parquet;
    if vortex.row_block_rows == 0
        || vortex.coalesce_bytes == Some(0)
        || parquet.row_group_rows == 0
        || parquet.page_rows == 0
        || parquet.page_bytes == 0
    {
        return Err("writer row and byte limits must be positive".into());
    }
    let coalesce = vortex
        .coalesce_bytes
        .map_or_else(|| "off".to_owned(), |bytes| bytes.to_string());
    let cache = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../target/dynamic-lake-benchmark/lineitem-v{CACHE_VERSION}"
    ));
    std::fs::create_dir_all(&cache)?;
    let sf_key = case.sf.to_bits();
    let vortex_key = format!(
        "{sf_key:016x}-{DEFAULT_CORE_EDITION}-{:?}-{}-{coalesce}-{INPUT_BATCH_ROWS}",
        vortex.encoding, vortex.row_block_rows
    );
    let parquet_key = format!(
        "{sf_key:016x}-{:?}-{:?}-dict{}-{}-{}-{}-{INPUT_BATCH_ROWS}",
        parquet.fallback_encoding,
        parquet.compression,
        parquet.dictionary,
        parquet.row_group_rows,
        parquet.page_rows,
        parquet.page_bytes
    );
    let vortex_path = cache_path(&cache, &vortex_key, "vortex");
    let parquet_path = cache_path(&cache, &parquet_key, "parquet");
    let session = VortexSession::default();
    let schema = lineitem::schema();
    let vortex_cached = cache_file(&vortex_path, async |path| {
        write_vortex(path, &session, &schema, case.sf, case.vortex).await
    })
    .await?;
    let parquet_cached = cache_file(&parquet_path, async |path| {
        write_parquet(path, case.sf, &schema, case.parquet)
    })
    .await?;
    let vortex_bytes = vortex_path.metadata()?.len();
    let parquet_bytes = parquet_path.metadata()?.len();
    let parquet_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&parquet_path)?)?;
    let row_count = usize::try_from(parquet_reader.metadata().file_metadata().num_rows())?;
    if row_count == 0 {
        return Err("sf generated no lineitem rows".into());
    }
    let selected = ((row_count as f64 * case.selectivity).round() as usize).clamp(1, row_count);
    let spacing = row_count / selected;
    let rows = (0..selected)
        .map(|index| index * spacing)
        .collect::<Vec<_>>();
    let expected_rows = lineitem::rows(case.sf)
        .step_by(spacing)
        .take(selected)
        .collect::<Vec<_>>();
    let expected = lineitem::batch(&schema, &expected_rows)?;
    drop(expected_rows);
    let selection = Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter(
        rows.iter().map(|&row| row as u64),
    ))?);

    let parquet_selection =
        RowSelection::from_consecutive_ranges(rows.iter().map(|&row| row..row + 1), row_count);

    let (vortex_min, vortex_median) = measure(&expected, "Vortex", async || {
        read_vortex(&vortex_path, &session, &schema, &selection).await
    })
    .await?;
    let (parquet_min, parquet_median) = measure(&expected, "Parquet", async || {
        read_parquet(&parquet_path, &parquet_selection)
    })
    .await?;

    let actual_selectivity = selected as f64 / row_count as f64;
    let mut report = String::new();
    writeln!(report, "# TPC-H lineitem evenly spaced selection\n")?;
    writeln!(report, "cache_dir={}", cache.display())?;
    writeln!(
        report,
        "vortex_file_cache={} parquet_file_cache={}",
        cache_status(vortex_cached),
        cache_status(parquet_cached)
    )?;
    writeln!(
        report,
        "sf={} rows={row_count} selected_rows={selected} spacing_rows={spacing} requested_selectivity={} actual_selectivity={actual_selectivity:.8}",
        case.sf, case.selectivity
    )?;
    writeln!(
        report,
        "columns=16 warmups=1 repeats={REPEATS} cache=warm_os_cache timed=open+read+select+materialize"
    )?;
    writeln!(
        report,
        "vortex_edition={DEFAULT_CORE_EDITION} vortex_scan_concurrency=1 vortex_row_block_rows={} vortex_coalesce_target_bytes={coalesce}",
        vortex.row_block_rows
    )?;
    writeln!(
        report,
        "parquet_reader=sync parquet_offset_index=required parquet_row_group_rows={} parquet_page_row_limit={} parquet_page_byte_target={}\n",
        parquet.row_group_rows, parquet.page_rows, parquet.page_bytes
    )?;
    writeln!(
        report,
        "| Format | Encoding / compression | File bytes | Min ms | Median ms |"
    )?;
    writeln!(report, "|---|---|---:|---:|---:|")?;
    writeln!(
        report,
        "| Vortex | {:?} | {vortex_bytes} | {vortex_min:.3} | {vortex_median:.3} |",
        vortex.encoding
    )?;
    writeln!(
        report,
        "| Parquet (arrow-rs) | {:?}, {:?}, dictionary={} | {parquet_bytes} | {parquet_min:.3} | {parquet_median:.3} |",
        parquet.fallback_encoding, parquet.compression, parquet.dictionary
    )?;
    print!("{report}");
    Ok(())
}

fn cache_path(dir: &Path, key: &str, extension: &str) -> PathBuf {
    let hash = format!("{:x}", Sha256::digest(key.as_bytes()));
    dir.join(format!("{}.{extension}", &hash[..32]))
}

async fn cache_file(
    path: &Path,
    write: impl AsyncFnOnce(&Path) -> Result<(), Box<dyn Error>>,
) -> Result<bool, Box<dyn Error>> {
    if path.try_exists()? {
        return Ok(true);
    }
    let parent = path.parent().ok_or("cache file has no parent directory")?;
    let temporary = tempfile::NamedTempFile::new_in(parent)?;
    write(temporary.path()).await?;
    temporary.persist(path)?;
    Ok(false)
}

fn cache_status(reused: bool) -> &'static str {
    if reused { "hit" } else { "miss" }
}

async fn measure(
    expected: &RecordBatch,
    format: &str,
    mut read: impl AsyncFnMut() -> Result<Vec<RecordBatch>, Box<dyn Error>>,
) -> Result<(f64, f64), Box<dyn Error>> {
    let mut times = Vec::with_capacity(REPEATS);
    for iteration in 0..=REPEATS {
        let start = Instant::now();
        let output = read().await?;
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        verify(&output, expected, format)?;
        if iteration > 0 {
            times.push(ms);
        }
    }
    times.sort_unstable_by(f64::total_cmp);
    Ok((times[0], times[REPEATS / 2]))
}

fn verify(
    output: &[RecordBatch],
    expected: &RecordBatch,
    format: &str,
) -> Result<(), Box<dyn Error>> {
    if concat_batches(expected.schema_ref(), output)? != *expected {
        return Err(format!("{format} selection returned unexpected lineitem rows").into());
    }
    Ok(())
}

fn write_parquet(
    path: &Path,
    sf: f64,
    schema: &SchemaRef,
    config: ParquetWrite,
) -> Result<(), Box<dyn Error>> {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(config.row_group_rows))
        .set_data_page_row_count_limit(config.page_rows)
        .set_data_page_size_limit(config.page_bytes)
        .set_write_batch_size(INPUT_BATCH_ROWS.min(config.page_rows))
        .set_encoding(config.fallback_encoding)
        .set_compression(config.compression)
        .set_dictionary_enabled(config.dictionary)
        .set_offset_index_disabled(false)
        .build();
    let file = BufWriter::new(File::create(path)?);
    let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(properties))?;
    for batch in lineitem::batches(sf, Arc::clone(schema)) {
        writer.write(&batch?)?;
    }
    writer.close()?;
    Ok(())
}

fn read_parquet(path: &Path, selection: &RowSelection) -> Result<Vec<RecordBatch>, Box<dyn Error>> {
    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(File::open(path)?, options)?
        .with_row_selection(selection.clone())
        .build()?;
    Ok(reader.collect::<Result<Vec<_>, _>>()?)
}

async fn write_vortex(
    path: &Path,
    session: &VortexSession,
    schema: &SchemaRef,
    sf: f64,
    config: VortexWrite,
) -> Result<(), Box<dyn Error>> {
    let dtype = session.arrow().from_arrow_schema(schema)?;
    let write_session = session.clone();
    let batch_schema = Arc::clone(schema);
    let arrays = lineitem::batches(sf, Arc::clone(schema)).map(move |batch| {
        write_session
            .arrow()
            .from_arrow_record_batch(batch?, &batch_schema)
    });

    let strategy = WriteStrategyBuilder::from_session(session)
        .with_row_block_size(config.row_block_rows)
        .with_data_block_target_bytes(config.coalesce_bytes);
    let strategy = match config.encoding {
        VortexEncoding::Plain => {
            strategy.with_compressor(|array: &ArrayRef, _: &mut ExecutionCtx| Ok(array.clone()))
        }
        VortexEncoding::Compact => strategy.with_btrblocks_builder(
            BtrBlocksCompressorBuilder::from_session(session).with_compact(),
        ),
        VortexEncoding::Default => strategy,
    };

    let mut writer = FileWrite::create(path, TokioRuntime::current()).await?;
    session
        .write_options()
        .with_strategy(strategy.build())
        .write(
            &mut writer,
            ArrayStreamAdapter::new(dtype, stream::iter(arrays)),
        )
        .await?;
    writer.shutdown().await?;
    Ok(())
}

async fn read_vortex(
    path: &Path,
    session: &VortexSession,
    schema: &Schema,
    selection: &Selection,
) -> Result<Vec<RecordBatch>, Box<dyn Error>> {
    let file = session.open_options().open_path(path).await?;
    let stream = file
        .scan()?
        .with_concurrency(1)
        .with_ordered(true)
        .with_selection(selection.clone())
        .into_array_stream()?;
    pin_mut!(stream);
    let mut execution = session.create_execution_ctx();
    let arrow = session.arrow();
    let target = Field::new_struct("", schema.fields().clone(), false);
    let mut output = Vec::new();
    while let Some(array) = stream.next().await {
        let batch = arrow.execute_arrow(array?, Some(&target), &mut execution)?;
        output.push(RecordBatch::from(batch.as_struct()));
    }
    Ok(output)
}
