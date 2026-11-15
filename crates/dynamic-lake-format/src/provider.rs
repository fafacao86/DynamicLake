use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session};
use datafusion::common::Result as DataFusionResult;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use dynamic_lake_core::TableIdentifier;
use tokio::runtime::Handle;

use crate::{CatalogManager, LakeFormat, LakeFormatError, Namespace, ReadPlanRequest};

/// DataFusion catalog adapter for a DynamicLake [`CatalogManager`].
///
/// DynamicLake catalogs support multi-level [`crate::Namespace`] values. The
/// standard DataFusion SQL planner only exposes `catalog.schema.table`, so this
/// adapter currently requires a one-level namespace:
///
/// ```text
/// DataFusion: lake.analytics.orders
/// DynamicLake: catalog=lake, namespace.analytics, table=orders
/// ```
///
pub struct DynamicLakeCatalogProvider {
    manager: Arc<CatalogManager>,
    catalog: String,
}

impl DynamicLakeCatalogProvider {
    pub fn new(manager: Arc<CatalogManager>, catalog: impl Into<String>) -> Self {
        Self {
            manager,
            catalog: catalog.into(),
        }
    }
}

impl fmt::Debug for DynamicLakeCatalogProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DynamicLakeCatalogProvider")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

impl CatalogProvider for DynamicLakeCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        let manager = Arc::clone(&self.manager);
        let catalog = self.catalog.clone();
        tokio::task::block_in_place(|| {
            Handle::current().block_on(async move {
                manager
                    .list_namespaces(&catalog)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|namespace| namespace.tail().is_empty())
                    .map(|namespace| namespace.head().to_string())
                    .collect()
            })
        })
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let namespace = Namespace::try_new([name.to_string()]).ok()?;
        Some(Arc::new(DynamicLakeSchemaProvider {
            manager: Arc::clone(&self.manager),
            catalog: self.catalog.clone(),
            namespace,
        }))
    }
}

struct DynamicLakeSchemaProvider {
    manager: Arc<CatalogManager>,
    catalog: String,
    namespace: Namespace,
}

impl fmt::Debug for DynamicLakeSchemaProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DynamicLakeSchemaProvider")
            .field("catalog", &self.catalog)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl SchemaProvider for DynamicLakeSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        let manager = Arc::clone(&self.manager);
        let catalog = self.catalog.clone();
        let namespace = self.namespace.clone();
        tokio::task::block_in_place(|| {
            Handle::current().block_on(async move {
                manager
                    .list_tables(&catalog, &namespace)
                    .await
                    .unwrap_or_default()
            })
        })
    }

    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        let table = match self
            .manager
            .get_table_in_namespace(&self.catalog, &self.namespace, name)
            .await
        {
            Ok(table) => table,
            Err(LakeFormatError::TableNotFound(_)) => return Ok(None),
            Err(error) => return Err(datafusion_error(error)),
        };
        let format = self.manager.format(&self.catalog).cloned().ok_or_else(|| {
            datafusion_error(LakeFormatError::Catalog(format!(
                "catalog `{}` is not loaded",
                self.catalog
            )))
        })?;
        Ok(Some(Arc::new(DynamicLakeTableProvider {
            format,
            table: table.identifier().clone(),
            schema: normalized_table_schema(table.schema().clone()),
        })))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.table_names().iter().any(|table| table == name)
    }
}

pub struct DynamicLakeTableProvider {
    format: Arc<dyn LakeFormat>,
    table: TableIdentifier,
    schema: SchemaRef,
}

impl DynamicLakeTableProvider {
    pub fn new(format: Arc<dyn LakeFormat>, table: TableIdentifier, schema: SchemaRef) -> Self {
        Self {
            format,
            schema: normalized_table_schema(schema),
            table,
        }
    }

    pub fn table_identifier(&self) -> &TableIdentifier {
        &self.table
    }
}

impl fmt::Debug for DynamicLakeTableProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DynamicLakeTableProvider")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for DynamicLakeTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.format
            .planner()
            .plan_read(
                state,
                ReadPlanRequest {
                    table: self.table.clone(),
                    snapshot: None,
                    projection: projection.cloned(),
                    filters: filters.to_vec(),
                    limit,
                },
            )
            .await
            .map(|read| read.execution)
            .map_err(datafusion_error)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }
}

pub fn normalized_table_schema(schema: SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                if field.name() == "__ivm_row_id" {
                    Arc::new(field.as_ref().clone().with_nullable(false))
                } else {
                    Arc::clone(field)
                }
            })
            .collect::<Vec<_>>(),
    ))
}

pub fn register_catalog_providers(
    session: &datafusion::prelude::SessionContext,
    manager: Arc<CatalogManager>,
) -> DataFusionResult<()> {
    for catalog in manager
        .catalog_names()
        .map(str::to_string)
        .collect::<Vec<_>>()
    {
        if let Some(namespace) = manager.default_namespace(&catalog)
            && !namespace.tail().is_empty()
        {
            return Err(datafusion::error::DataFusionError::Plan(format!(
                "DataFusion SQL supports one namespace level, but catalog `{catalog}` \
                 has default namespace `{namespace}`"
            )));
        }
        session.register_catalog(
            catalog.clone(),
            Arc::new(DynamicLakeCatalogProvider::new(
                Arc::clone(&manager),
                catalog,
            )),
        );
    }
    Ok(())
}

fn datafusion_error(error: LakeFormatError) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::External(Box::new(error))
}
