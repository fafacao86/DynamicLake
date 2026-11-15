use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{LakeFormat, LakeFormatError, LakeFormatResult};

use super::Namespace;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogConfig {
    pub name: String,
    pub format: String,
    #[serde(default)]
    pub default_namespace: Namespace,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

impl CatalogConfig {
    pub fn new(name: impl Into<String>, format: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            format: format.into(),
            default_namespace: Namespace::default(),
            properties: BTreeMap::new(),
        }
    }

    pub fn with_default_namespace(mut self, namespace: Namespace) -> Self {
        self.default_namespace = namespace;
        self
    }

    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    pub fn with_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.properties.extend(properties);
        self
    }
}

/// Loads a concrete lake format from format-neutral catalog configuration.
#[async_trait]
pub trait CatalogLoader: Send + Sync {
    fn format_name(&self) -> &str;

    async fn load(&self, config: &CatalogConfig) -> LakeFormatResult<Arc<dyn LakeFormat>>;
}

#[derive(Default, Clone)]
pub struct CatalogLoaderRegistry {
    loaders: HashMap<String, Arc<dyn CatalogLoader>>,
}

impl CatalogLoaderRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(mut self, loader: Arc<dyn CatalogLoader>) -> Self {
        self.register_loader(loader);
        self
    }

    pub fn register_loader(&mut self, loader: Arc<dyn CatalogLoader>) {
        self.loaders
            .insert(loader.format_name().to_ascii_lowercase(), loader);
    }

    pub async fn load(&self, config: &CatalogConfig) -> LakeFormatResult<Arc<dyn LakeFormat>> {
        let format_name = config.format.to_ascii_lowercase();
        let loader = self.loaders.get(&format_name).ok_or_else(|| {
            LakeFormatError::Unsupported(format!("catalog type `{}`", config.format))
        })?;
        loader.load(config).await
    }
}
