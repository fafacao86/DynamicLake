use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{LakeFormatError, LakeFormatResult};

/// A format-neutral, potentially multi-level catalog namespace.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Namespace {
    head: String,
    tail: Vec<String>,
}

impl Namespace {
    pub fn try_new(parts: impl IntoIterator<Item = String>) -> LakeFormatResult<Self> {
        let mut parts = parts.into_iter().collect::<Vec<_>>();
        if parts.is_empty() {
            return Err(LakeFormatError::InvalidRequest(
                "catalog namespace must not be empty".to_string(),
            ));
        }
        if parts.iter().any(|part| part.is_empty()) {
            return Err(LakeFormatError::InvalidRequest(
                "catalog namespace contains an empty part".to_string(),
            ));
        }
        let head = parts.remove(0);
        Ok(Self { head, tail: parts })
    }

    pub fn head(&self) -> &str {
        &self.head
    }

    pub fn tail(&self) -> &[String] {
        &self.tail
    }

    pub fn parts(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.head.as_str()).chain(self.tail.iter().map(String::as_str))
    }

    pub fn to_vec(&self) -> Vec<String> {
        self.parts().map(str::to_string).collect()
    }
}

impl Default for Namespace {
    fn default() -> Self {
        Self {
            head: "default".to_string(),
            tail: Vec::new(),
        }
    }
}

impl TryFrom<Vec<String>> for Namespace {
    type Error = LakeFormatError;

    fn try_from(parts: Vec<String>) -> Result<Self, Self::Error> {
        Self::try_new(parts)
    }
}

impl TryFrom<&[String]> for Namespace {
    type Error = LakeFormatError;

    fn try_from(parts: &[String]) -> Result<Self, Self::Error> {
        Self::try_new(parts.iter().cloned())
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_vec().join("."))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_multi_level_namespace() -> LakeFormatResult<()> {
        let namespace = Namespace::try_new(["tenant", "region", "sales"].map(str::to_string))?;
        assert_eq!(namespace.head(), "tenant");
        assert_eq!(namespace.tail(), ["region", "sales"]);
        assert_eq!(namespace.to_string(), "tenant.region.sales");
        Ok(())
    }

    #[test]
    fn rejects_empty_namespace() {
        assert!(Namespace::try_new(Vec::new()).is_err());
    }
}
