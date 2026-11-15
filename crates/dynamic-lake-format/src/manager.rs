use std::collections::BTreeMap;
use std::sync::Arc;

use dynamic_lake_core::TableIdentifier;

use crate::{
    CatalogConfig, CatalogLoaderRegistry, LakeCatalog, LakeFormat, LakeFormatError,
    LakeFormatRegistry, LakeFormatResult, LakeTable, LakeTablePlanner, Namespace,
};

#[derive(Debug, Clone)]
pub struct ResolvedCatalogObject {
    catalog: String,
    namespace: Namespace,
    table: String,
}

impl ResolvedCatalogObject {
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn identifier(&self) -> LakeFormatResult<TableIdentifier> {
        let mut parts = vec![self.catalog.clone()];
        parts.extend(self.namespace.to_vec());
        parts.push(self.table.clone());
        TableIdentifier::try_new(parts).map_err(|error| {
            LakeFormatError::InvalidRequest(format!("invalid catalog object: {error}"))
        })
    }
}

/// Resolves logical catalog names and multi-level namespaces to lake objects.
pub struct CatalogManager {
    formats: LakeFormatRegistry,
    defaults: BTreeMap<String, Namespace>,
    default_catalog: String,
}

impl CatalogManager {
    pub async fn load(
        loaders: &CatalogLoaderRegistry,
        configs: &[CatalogConfig],
        default_catalog: impl Into<String>,
    ) -> LakeFormatResult<Self> {
        let default_catalog = default_catalog.into();
        let mut formats = LakeFormatRegistry::new();
        let mut defaults = BTreeMap::new();
        for config in configs {
            let format = loaders.load(config).await?;
            defaults.insert(config.name.clone(), config.default_namespace.clone());
            formats = formats.register(config.name.clone(), format);
        }
        if formats.format(&default_catalog).is_none() {
            return Err(LakeFormatError::Catalog(format!(
                "default catalog `{default_catalog}` is not loaded"
            )));
        }
        Ok(Self {
            formats,
            defaults,
            default_catalog,
        })
    }

    pub fn registry(&self) -> &LakeFormatRegistry {
        &self.formats
    }

    pub fn default_catalog(&self) -> &str {
        &self.default_catalog
    }

    pub fn catalog_names(&self) -> impl Iterator<Item = &str> {
        self.defaults.keys().map(String::as_str)
    }

    pub fn default_namespace(&self, catalog: &str) -> Option<&Namespace> {
        self.defaults.get(catalog)
    }

    pub async fn list_namespaces(&self, catalog: &str) -> LakeFormatResult<Vec<Namespace>> {
        let format = self.formats.format(catalog).ok_or_else(|| {
            LakeFormatError::Catalog(format!("catalog `{catalog}` is not loaded"))
        })?;
        format
            .catalog()
            .list_databases()
            .await?
            .into_iter()
            .map(|name| Namespace::try_new([name]))
            .collect()
    }

    pub async fn list_tables(
        &self,
        catalog: &str,
        namespace: &Namespace,
    ) -> LakeFormatResult<Vec<String>> {
        if !namespace.tail().is_empty() {
            return Err(LakeFormatError::Unsupported(format!(
                "multi-level namespace `{namespace}`"
            )));
        }
        let format = self.formats.format(catalog).ok_or_else(|| {
            LakeFormatError::Catalog(format!("catalog `{catalog}` is not loaded"))
        })?;
        format.catalog().list_tables(namespace.head()).await
    }

    pub async fn get_table_in_namespace(
        &self,
        catalog: &str,
        namespace: &Namespace,
        table: &str,
    ) -> LakeFormatResult<Arc<dyn LakeTable>> {
        let mut parts = vec![catalog.to_string()];
        parts.extend(namespace.to_vec());
        parts.push(table.to_string());
        self.get_table(&parts).await
    }

    pub fn format(&self, catalog: &str) -> Option<&Arc<dyn LakeFormat>> {
        self.formats.format(catalog)
    }

    pub fn catalog(&self, catalog: &str) -> Option<&dyn LakeCatalog> {
        self.formats.format(catalog).map(|format| format.catalog())
    }

    pub fn planner(&self, catalog: &str) -> Option<&dyn LakeTablePlanner> {
        self.formats.format(catalog).map(|format| format.planner())
    }

    pub fn resolve_object(&self, parts: &[String]) -> LakeFormatResult<ResolvedCatalogObject> {
        let (catalog, namespace_parts, table) =
            self.resolve_parts(parts).map_err(|error| match error {
                LakeFormatError::InvalidRequest(message) => {
                    LakeFormatError::InvalidRequest(message)
                }
                other => other,
            })?;
        let namespace = self.namespace(&catalog, namespace_parts)?;
        Ok(ResolvedCatalogObject {
            catalog,
            namespace,
            table,
        })
    }

    pub async fn get_table(&self, parts: &[String]) -> LakeFormatResult<Arc<dyn LakeTable>> {
        let object = self.resolve_object(parts)?;
        let identifier = object.identifier()?;
        self.formats
            .get_table(&identifier)
            .await
            .map_err(|error| match error {
                LakeFormatError::TableNotFound(_) => {
                    LakeFormatError::TableNotFound(format!("{}.{}", object.namespace, object.table))
                }
                other => other,
            })
    }

    pub async fn latest_version(&self, parts: &[String]) -> LakeFormatResult<Option<i64>> {
        Ok(self.get_table(parts).await?.latest_version())
    }

    fn resolve_parts(&self, parts: &[String]) -> LakeFormatResult<(String, Vec<String>, String)> {
        let Some((table, prefix)) = parts.split_last() else {
            return Err(LakeFormatError::InvalidRequest(
                "catalog object reference must not be empty".to_string(),
            ));
        };
        if table.is_empty() {
            return Err(LakeFormatError::InvalidRequest(
                "table name must not be empty".to_string(),
            ));
        }
        match prefix {
            [catalog, namespace @ ..] if self.formats.format(catalog).is_some() => {
                Ok((catalog.clone(), namespace.to_vec(), table.clone()))
            }
            namespace => Ok((
                self.default_catalog.clone(),
                namespace.to_vec(),
                table.clone(),
            )),
        }
    }

    fn namespace(&self, catalog: &str, parts: Vec<String>) -> LakeFormatResult<Namespace> {
        if parts.is_empty() {
            return Ok(self.defaults.get(catalog).cloned().unwrap_or_default());
        }
        Namespace::try_new(parts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_represented_as_namespace() {
        assert_eq!(Namespace::default().to_string(), "default");
    }
}
