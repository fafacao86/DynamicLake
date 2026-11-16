use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use dynamic_lake_client::{InProcessPipelineClient, PipelineClient};
use dynamic_lake_core::TableIdentifier;
use dynamic_lake_format::{
    CatalogConfig, CatalogLoaderRegistry, CreateDatabaseRequest, CreateTableRequest,
};
use dynamic_lake_metastore_redb::RedbMetastoreFactory;
use dynamic_lake_paimon::{PaimonCatalogLoader, table_options};
use paimon::{Catalog, CatalogFactory, Options};

use crate::tools::{tpch_dataset::tpch_dataset, write_paimon_rows};

const OJV_SQL: &str = include_str!("../../sql/ojv.sql");
const DOWNSTREAM_SQL: &str = include_str!("../../sql/ojv_downstream.sql");

type Rows = BTreeMap<(i64, Option<i64>, Option<i64>, Option<i64>), i64>;

pub async fn run(row_count: i64, change_count: usize) -> Result<(), Box<dyn Error>> {
    let dataset = tpch_dataset(row_count, change_count)?;

    let warehouse = tempfile::tempdir()?;
    let config = CatalogConfig::new("paimon", "paimon").with_property(
        "warehouse",
        warehouse.path().join("warehouse").to_string_lossy(),
    );
    let writer_catalog: Arc<dyn Catalog> = CatalogFactory::create(Options::from_map(
        config.properties.clone().into_iter().collect(),
    ))
    .await?;
    let loaders = CatalogLoaderRegistry::new().register(Arc::new(PaimonCatalogLoader));
    let session = SessionContext::new();
    let metadata_path = warehouse.path().join("metadata.redb");
    let backend = InProcessPipelineClient::open_with_catalogs(
        session.clone(),
        &loaders,
        std::slice::from_ref(&config),
        "paimon",
        &metadata_path,
        &RedbMetastoreFactory,
    )
    .await?;
    let client = PipelineClient::new(Arc::new(backend));

    client
        .create_database(
            "paimon",
            CreateDatabaseRequest {
                database: "analytics".to_string(),
                properties: Vec::new(),
                if_not_exists: false,
            },
        )
        .await?;
    let a_schema = Arc::new(Schema::new(vec![
        Field::new("__ivm_row_id", DataType::Int64, false),
        Field::new("customer_key", DataType::Int64, false),
    ]));
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("__ivm_row_id", DataType::Int64, false),
        Field::new("order_customer_key", DataType::Int64, false),
    ]));
    let c_schema = Arc::new(Schema::new(vec![
        Field::new("__ivm_row_id", DataType::Int64, false),
        Field::new("order_key", DataType::Int64, false),
    ]));
    let d_schema = Arc::new(Schema::new(vec![
        Field::new("__ivm_row_id", DataType::Int64, false),
        Field::new("customer_key", DataType::Int64, false),
    ]));
    for (name, schema) in [
        ("a", &a_schema),
        ("b", &b_schema),
        ("c", &c_schema),
        ("d", &d_schema),
    ] {
        let table: TableIdentifier = format!("paimon.analytics.{name}").parse()?;
        client
            .create_table(CreateTableRequest {
                table,
                schema: Arc::clone(schema),
                partition_by: Vec::new(),
                primary_key: vec!["__ivm_row_id".to_string()],
                properties: vec![
                    (table_options::BUCKET.to_string(), "1".to_string()),
                    (
                        table_options::BUCKET_KEY.to_string(),
                        "__ivm_row_id".to_string(),
                    ),
                    (
                        table_options::FILE_FORMAT.to_string(),
                        "parquet".to_string(),
                    ),
                ],
                comment: None,
                ignore_if_exists: false,
            })
            .await?;
    }

    let a: TableIdentifier = "paimon.analytics.a".parse()?;
    let b: TableIdentifier = "paimon.analytics.b".parse()?;
    let c: TableIdentifier = "paimon.analytics.c".parse()?;
    let d: TableIdentifier = "paimon.analytics.d".parse()?;
    let c_rows = dataset
        .initial_orders
        .iter()
        .step_by(2)
        .map(|(order_key, _)| (*order_key, *order_key))
        .collect::<Vec<_>>();
    let d_rows = dataset
        .customers
        .iter()
        .step_by(2)
        .map(|(customer_key, _)| (*customer_key, *customer_key))
        .collect::<Vec<_>>();
    write_paimon_rows(&writer_catalog, &a, dataset.customers, &a_schema).await?;
    write_paimon_rows(&writer_catalog, &b, dataset.initial_orders, &b_schema).await?;
    write_paimon_rows(&writer_catalog, &c, c_rows, &c_schema).await?;
    write_paimon_rows(&writer_catalog, &d, d_rows, &d_schema).await?;

    let view: TableIdentifier = "paimon.analytics.mv".parse()?;
    client
        .materialized_view(view.to_string(), OJV_SQL)
        .create()
        .await?;
    client.trigger_incremental_refresh().await?;

    let downstream: TableIdentifier = "paimon.analytics.mv_downstream".parse()?;
    client
        .materialized_view(downstream.to_string(), DOWNSTREAM_SQL)
        .create()
        .await?;
    client.trigger_incremental_refresh().await?;
    let downstream_before = visible_rows(client.query_sql(DOWNSTREAM_SQL).await?)?;

    let before = visible_rows(client.query_sql(OJV_SQL).await?)?;
    write_paimon_rows(&writer_catalog, &b, dataset.new_orders, &b_schema).await?;
    let upstream_version = client.latest_version(&view).await?;
    let downstream_version = client.latest_version(&downstream).await?;
    let started = Instant::now();
    client.trigger_incremental_refresh().await?;
    let incremental_time = started.elapsed();
    let refreshed_upstream_version = client.latest_version(&view).await?;
    let refreshed_downstream_version = client.latest_version(&downstream).await?;
    assert!(
        refreshed_upstream_version > upstream_version,
        "incremental refresh did not commit the upstream MV"
    );
    assert!(
        refreshed_downstream_version > downstream_version,
        "incremental refresh did not propagate to the downstream MV"
    );
    client.trigger_incremental_refresh().await?;
    assert_eq!(
        client.latest_version(&view).await?,
        refreshed_upstream_version,
        "the source cursor was not advanced after the MV commit"
    );
    assert_eq!(
        client.latest_version(&downstream).await?,
        refreshed_downstream_version,
        "the downstream cursor was not advanced after the propagated refresh"
    );
    let started = Instant::now();
    let recomputed = visible_rows(client.query_sql(OJV_SQL).await?)?;
    let full_time = started.elapsed();
    assert_ne!(before, recomputed, "source append produced no view changes");
    let persisted_upstream = visible_rows(
        client
            .query_sql("SELECT id, b_id, c_id FROM paimon.analytics.mv")
            .await?,
    )?;
    assert_eq!(
        persisted_upstream, recomputed,
        "persisted upstream MV differs from full recompute"
    );
    let downstream_recomputed = visible_rows(client.query_sql(DOWNSTREAM_SQL).await?)?;
    assert_ne!(
        downstream_before, downstream_recomputed,
        "MV-on-MV produced no changes"
    );
    let persisted_downstream = visible_rows(
        client
            .query_sql("SELECT id, b_id, c_id, d_id FROM paimon.analytics.mv_downstream")
            .await?,
    )?;
    assert_eq!(
        persisted_downstream, downstream_recomputed,
        "persisted downstream MV differs from full recompute"
    );
    drop(client);
    let restarted_backend = InProcessPipelineClient::open_with_catalogs(
        SessionContext::new(),
        &loaders,
        std::slice::from_ref(&config),
        "paimon",
        &metadata_path,
        &RedbMetastoreFactory,
    )
    .await?;
    let restarted = PipelineClient::new(Arc::new(restarted_backend));
    restarted.trigger_incremental_refresh().await?;
    assert_eq!(
        restarted.latest_version(&view).await?,
        refreshed_upstream_version,
        "restarted server lost the upstream source cursor"
    );
    assert_eq!(
        restarted.latest_version(&downstream).await?,
        refreshed_downstream_version,
        "restarted server lost the downstream source cursor"
    );
    restarted.trigger_full_refresh().await?;
    assert!(
        restarted.latest_version(&view).await? > refreshed_upstream_version,
        "full refresh did not commit the upstream MV"
    );
    assert!(
        restarted.latest_version(&downstream).await? > refreshed_downstream_version,
        "full refresh did not propagate to the downstream MV"
    );
    assert_eq!(
        visible_rows(
            restarted
                .query_sql("SELECT id, b_id, c_id FROM paimon.analytics.mv")
                .await?
        )?,
        recomputed,
        "full refresh produced stale upstream rows"
    );
    assert_eq!(
        visible_rows(
            restarted
                .query_sql("SELECT id, b_id, c_id, d_id FROM paimon.analytics.mv_downstream")
                .await?
        )?,
        downstream_recomputed,
        "full refresh produced stale downstream rows"
    );
    println!(
        "rows={row_count} changes={change_count} incremental_chain={incremental_time:?} full={full_time:?} result_rows={}",
        recomputed.values().sum::<i64>()
    );
    Ok(())
}

fn visible_rows(batches: Vec<RecordBatch>) -> Result<Rows, Box<dyn Error>> {
    let mut rows = Rows::new();
    for batch in batches {
        let schema = batch.schema();
        let id = batch
            .column(schema.index_of("id")?)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id is not Int64")?;
        let b_id = batch
            .column(schema.index_of("b_id")?)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("b_id is not Int64")?;
        let c_id = batch
            .column(schema.index_of("c_id")?)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("c_id is not Int64")?;
        let d_id = match schema.index_of("d_id") {
            Ok(index) => Some(
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("d_id is not Int64")?,
            ),
            Err(_) => None,
        };
        for row in 0..batch.num_rows() {
            *rows
                .entry((
                    id.value(row),
                    (!b_id.is_null(row)).then(|| b_id.value(row)),
                    (!c_id.is_null(row)).then(|| c_id.value(row)),
                    d_id.and_then(|d_id| (!d_id.is_null(row)).then(|| d_id.value(row))),
                ))
                .or_default() += 1;
        }
    }
    Ok(rows)
}
