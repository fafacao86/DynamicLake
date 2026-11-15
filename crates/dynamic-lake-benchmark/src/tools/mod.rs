use std::error::Error;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Schema;
use dynamic_lake_core::TableIdentifier;
use paimon::catalog::{Catalog, Identifier};

pub mod tpch_dataset;

pub async fn write_paimon_rows(
    catalog: &Arc<dyn Catalog>,
    table: &TableIdentifier,
    rows: impl IntoIterator<Item = (i64, i64)>,
    schema: &Arc<Schema>,
) -> Result<(), Box<dyn Error>> {
    let (ids, values): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )?;
    let [_, database, object] = table.parts() else {
        return Err(format!("expected catalog.database.table, got `{table}`").into());
    };
    let table = catalog
        .get_table(&Identifier::new(database.clone(), object.clone()))
        .await?;
    let builder = table.new_write_builder();
    let mut writer = builder.new_write()?;
    writer.write_arrow_batch(&batch).await?;
    let messages = writer.prepare_commit().await?;
    builder.new_commit().commit(messages).await?;
    Ok(())
}
