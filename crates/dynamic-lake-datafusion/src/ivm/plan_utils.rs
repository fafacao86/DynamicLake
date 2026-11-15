use std::sync::Arc;

use datafusion::common::{Column, DFSchema, TableReference};
use datafusion::datasource::default_table_source::DefaultTableSource;
use datafusion::error::Result;
use datafusion::logical_expr::logical_plan::{Projection, TableScan};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use dynamic_lake_core::TableIdentifier;
use dynamic_lake_format::DynamicLakeTableProvider;

pub(super) fn project_plan(input: LogicalPlan, exprs: Vec<Expr>) -> Result<LogicalPlan> {
    let fields = exprs
        .iter()
        .map(|expr| expr.to_field(input.schema()))
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(DFSchema::new_with_metadata(
        fields,
        input.schema().metadata().clone(),
    )?);
    Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
        exprs,
        Arc::new(input),
        schema,
    )?))
}

pub(super) fn reference_parts(reference: &TableReference) -> Vec<String> {
    let mut parts = Vec::new();
    if let Some(catalog) = reference.catalog() {
        parts.push(catalog.to_owned());
    }
    if let Some(schema) = reference.schema() {
        parts.push(schema.to_owned());
    }
    parts.push(reference.table().to_owned());
    parts
}

pub(super) fn table_identifier(reference: &TableReference) -> Result<TableIdentifier> {
    TableIdentifier::try_new(reference_parts(reference))
        .map_err(|error| datafusion::error::DataFusionError::Plan(error.to_string()))
}

pub(super) fn table_scan_identifier(scan: &TableScan) -> Result<TableIdentifier> {
    if let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
        && let Some(provider) = source
            .table_provider
            .downcast_ref::<DynamicLakeTableProvider>()
    {
        return Ok(provider.table_identifier().clone());
    }
    table_identifier(&scan.table_name)
}

pub(super) fn resolve_column(plan: &LogicalPlan, source: &Column) -> Option<Column> {
    plan.schema().has_column(source).then(|| source.clone())
}

pub(super) fn column_by_name(schema: &DFSchema, name: &str) -> Result<Option<Column>> {
    let mut columns = schema.columns_with_unqualified_name(name).into_iter();
    let Some(column) = columns.next() else {
        return Ok(None);
    };
    if columns.next().is_some() {
        return Err(datafusion::error::DataFusionError::Plan(format!(
            "ambiguous IVM column `{name}`"
        )));
    }
    Ok(Some(column))
}
