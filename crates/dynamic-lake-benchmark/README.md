# Dynamic Lake benchmarks

Run the OJV end-to-end suite with:

```sh
cargo run --release -p dynamic-lake-benchmark -- ojv 1000 100
```

The arguments are the customer count and the number of new orders. The suite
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
