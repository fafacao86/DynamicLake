# Dynamic Lake benchmarks

Run the cases configured in `src/main.rs`:

```sh
cargo run --release -p dynamic-lake-benchmark
```

Edit the calls in `main.rs` to choose which cases to run and set their
parameters. Each case can be called directly.

## Dynamic table

`dynamictable::ojv::run` takes the customer count and number of new orders. It
uses `tpchgen` customer and order keys to populate four Paimon base tables:
customers (`a`), orders (`b`), a subset of order details (`c`), and a subset
of customer details (`d`). The upstream MV is `a LEFT JOIN b LEFT JOIN c`;
the downstream MV is `mv LEFT JOIN d`. Their definitions live in `sql/ojv.sql`
and `sql/ojv_downstream.sql`.

The suite initializes both MVs, then appends source orders. It refreshes both
MVs in dependency order and compares their persisted rows with full SQL
recomputation, including nullable columns from `c` and `d`. The native Delta
reader supplies downstream changes after the upstream MV commit.
The temporary warehouse is removed when the process exits.

The full recomputation refreshes a DataFusion in-memory table from Paimon
before running SQL. The incremental duration includes planning and execution.

## File format

### TPC-H lineitem evenly spaced selection

Set `sf`, `selectivity` (a fraction in `(0, 1]`), and the write settings for both formats in `src/main.rs`. The suite generates all 16 lineitem
columns in batches and reads the same evenly spaced physical row positions
from each file. Vortex uses its scan selection. The synchronous arrow-rs
Parquet reader uses `RowSelection` with the page offset index.

Vortex configures row block rows, the optional byte target for coalescing,
and the encoding policy. Parquet configures row group rows, data page row
and byte limits, fallback encoding, dictionary encoding, and compression.
The Parquet fallback encoding must support every column in the input schema.

Generated files are cached under `target/dynamic-lake-benchmark/`. Each
format reuses its file across runs and selectivities when SF and its write
settings match. A cache miss writes a temporary file and publishes it after
the writer finishes. The report shows hits and misses, effective settings,
file size, and minimum and median read time. Each reader reopens the file for one warmup and five
measured runs. Timing covers opening, reading, selection, and Arrow batch
materialization. File writes and exact result validation run outside timing.
