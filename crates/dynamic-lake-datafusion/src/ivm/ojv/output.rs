use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::logical_plan::Projection;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};

use crate::ivm::error::IvmError;
use crate::ivm::normalize::{ROW_ID_COLUMN, RowIdDomain, ivm_sha1_expr, row_id_columns};

use super::{OjvMultiJoin, input_row_id_name};

pub(super) fn output_columns_without_row_id(plan: &LogicalPlan) -> Vec<Expr> {
    plan.schema()
        .columns()
        .into_iter()
        .filter(|column| column.name != ROW_ID_COLUMN)
        .map(Expr::Column)
        .collect()
}

/// Expose every OJV input identity and derive the persisted output identity.
///
/// ```text
/// analysis input 0: a.__ivm_row_id -----> __ivm_input_0_row_id --\
///                                                                \
/// analysis input 1: b.__ivm_row_id -----> __ivm_input_1_row_id ---+--> sha1
///                                                                       |
///                                                                       v
///                                                               __ivm_row_id
/// ```
pub(crate) fn project_output_for_ojv(
    plan: LogicalPlan,
    multi_join: &OjvMultiJoin,
) -> Result<LogicalPlan, IvmError> {
    let row_ids = row_id_columns(plan.schema());
    if multi_join.inputs.len() != row_ids.len() {
        return Err(IvmError::UnexpectedRowIdCount(row_ids.len()));
    }
    let mut exprs = output_columns_without_row_id(&plan);
    let mut final_parts = Vec::with_capacity(multi_join.inputs.len());
    for (input_id, input) in &multi_join.inputs {
        let source_row_ids = row_id_columns(input.plan.schema());
        let column = source_row_ids
            .iter()
            .find(|source| row_ids.contains(source))
            .cloned()
            .or_else(|| {
                let qualifiers = input
                    .plan
                    .schema()
                    .iter()
                    .filter_map(|(qualifier, _)| qualifier.as_ref().map(ToString::to_string))
                    .collect::<Vec<_>>();
                row_ids
                    .iter()
                    .find(|column| {
                        column.relation.as_ref().is_some_and(|qualifier| {
                            let qualifier = qualifier.to_string();
                            qualifiers.contains(&qualifier)
                        })
                    })
                    .cloned()
            })
            .ok_or_else(|| IvmError::MissingHiddenColumn(ROW_ID_COLUMN.to_string()))?;
        exprs.push(Expr::Column(column.clone()).alias(input_row_id_name(*input_id)));
        final_parts.push(Expr::Column(column));
    }
    exprs.push(
        ivm_sha1_expr(RowIdDomain::Join, final_parts)
            .cast_to(&DataType::Utf8, plan.schema())?
            .alias(ROW_ID_COLUMN),
    );
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}
