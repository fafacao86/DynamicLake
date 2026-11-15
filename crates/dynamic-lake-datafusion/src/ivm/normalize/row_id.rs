use datafusion::common::{Column, DFSchema};
use datafusion::logical_expr::LogicalPlan;
pub use dynamic_lake_core::RowKind as DeltaRowKind;

use crate::ivm::error::IvmError;

pub const ROW_ID_COLUMN: &str = "__ivm_row_id";
pub use dynamic_lake_core::IVM_ROW_KIND_COLUMN as ROW_KIND_COLUMN;

/// Domain separation for deterministic row-id hashing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowIdDomain {
    Source,
    Join,
    UnionBranch(usize),
    Aggregate,
}

impl RowIdDomain {
    pub fn label(self) -> String {
        match self {
            Self::Source => "source".to_string(),
            Self::Join => "join".to_string(),
            Self::UnionBranch(branch) => format!("union-branch:{branch}"),
            Self::Aggregate => "aggregate".to_string(),
        }
    }
}

pub fn hidden_row_id() -> Column {
    Column::from_name(ROW_ID_COLUMN)
}

/// Return every column whose name is exactly [`ROW_ID_COLUMN`].
///
/// The qualifier is preserved, which lets a join keep one row-id per input
/// even though the unqualified field name is identical:
///
/// ```text
/// input schema fields          returned columns
/// -------------------          ----------------
/// a.k
/// a.__ivm_row_id      ----->   a.__ivm_row_id
/// b.k
/// b.__ivm_row_id      ----->   b.__ivm_row_id
/// ```
///
/// Persisted OJV aliases such as `__ivm_input_0_row_id` have a different field
/// name and are therefore not returned.
pub fn row_id_columns(schema: &DFSchema) -> Vec<Column> {
    schema
        .iter()
        .filter(|(_, field)| field.name() == ROW_ID_COLUMN)
        .map(|(qualifier, field)| Column::new(qualifier.cloned(), field.name()))
        .collect()
}

pub fn single_row_id(plan: &LogicalPlan) -> Result<Column, IvmError> {
    let row_ids = row_id_columns(plan.schema());
    if row_ids.len() != 1 {
        return Err(IvmError::UnexpectedRowIdCount(row_ids.len()));
    }
    Ok(row_ids.into_iter().next().expect("row-id count is one"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_id_domains_are_separated() {
        assert_ne!(RowIdDomain::Join.label(), RowIdDomain::Aggregate.label());
        assert_ne!(
            RowIdDomain::UnionBranch(0).label(),
            RowIdDomain::UnionBranch(1).label()
        );
        assert_eq!(hidden_row_id().name, ROW_ID_COLUMN);
    }
}
