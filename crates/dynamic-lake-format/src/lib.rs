//! Open lake table format SPI.
//!
//! Format implementations (Paimon, Delta, Iceberg, ...) live in
//! separate crates. This crate provides catalog DDL and DataFusion plan-node
//! boundaries needed by a concrete backend.

pub mod catalog;
pub mod error;
pub mod loader;
pub mod manager;
pub mod namespace;
pub mod planner;
pub mod provider;
pub mod registry;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub use catalog::{
    AlterTableRequest, CreateDatabaseRequest, CreateTableRequest, DropDatabaseRequest,
    DropTableRequest, LakeCatalog, LakeFormatKind, LakeTable, TableAlteration,
};
pub use error::{LakeFormatError, LakeFormatResult};
pub use loader::{CatalogConfig, CatalogLoader, CatalogLoaderRegistry};
pub use manager::{CatalogManager, ResolvedCatalogObject};
pub use namespace::Namespace;
pub use planner::{
    CHANGE_KIND_COLUMN, ChangeReadPlanRequest, LakeTablePlanner, ReadPlan, ReadPlanRequest,
    ScanAuthority, WriteMode, WritePlan, WritePlanRequest,
};
pub use provider::{
    DynamicLakeCatalogProvider, DynamicLakeTableProvider, normalized_table_schema,
    register_catalog_providers,
};
pub use registry::LakeFormatRegistry;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FormatCapability {
    CreateTable,
    AlterTable,
    DropTable,
    SnapshotVersion,
    FullScan,
    IncrementalScan,
    Append,
    Overwrite,
    Upsert,
    CatalogCommit,
}

/// A registered format implementation.
///
/// The registry resolves table names to a format, while `catalog` and `planner`
/// keep DDL/metadata and read/write planning as independent implementations.
#[async_trait]
pub trait LakeFormat: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> LakeFormatKind;
    fn capabilities(&self) -> &[FormatCapability];
    fn catalog(&self) -> &dyn LakeCatalog;
    fn planner(&self) -> &dyn LakeTablePlanner;

    async fn get_identity_columns(
        &self,
        table: &dynamic_lake_core::TableIdentifier,
    ) -> LakeFormatResult<Vec<String>> {
        Err(LakeFormatError::Unsupported(format!(
            "row identity for table `{table}`"
        )))
    }
}

/// Hook for formats whose version provider requires runtime access beyond the
/// catalog trait.
#[async_trait]
pub trait TableVersionProvider: Send + Sync {
    async fn latest_version(
        &self,
        table: &dynamic_lake_core::TableIdentifier,
    ) -> LakeFormatResult<i64>;
}
