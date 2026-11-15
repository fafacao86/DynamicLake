//! Materialized-view normalization contracts.

pub mod hash;
pub mod row_id;

use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::common::Column;
use datafusion::logical_expr::logical_plan::{
    Aggregate, Filter, Join, Projection, TableScan, TableScanBuilder, Union,
};
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan};
use dynamic_lake_format::LakeFormatRegistry;

use crate::ivm::error::IvmError;
use crate::ivm::ojv::{OjvAnalysis, OjvAnalyzer, OjvMultiJoin, project_output_for_ojv};

use super::plan_utils::table_identifier;

pub use hash::{IvmSha1, ivm_sha1, ivm_sha1_expr, register_ivm_functions};
pub use row_id::{
    DeltaRowKind, ROW_ID_COLUMN, ROW_KIND_COLUMN, RowIdDomain, hidden_row_id, row_id_columns,
    single_row_id,
};

/// The logical plan persisted for an incrementally maintained materialized view.
///
/// Normalization guarantees that every OJV input exposes [`ROW_ID_COLUMN`].
/// Joins retain one row-id per input; the OJV planner adds the final join hash.
#[derive(Debug, Clone)]
pub struct NormalizedIvmPlan {
    pub plan: LogicalPlan,
}

impl NormalizedIvmPlan {
    pub fn new(plan: LogicalPlan) -> Self {
        Self { plan }
    }
}

/// Adds stable hidden row identities to a materialized-view definition.
#[derive(Debug, Clone, Default)]
pub struct IvmNormalizer;

struct IvmNormalizerContext<'a> {
    formats: &'a LakeFormatRegistry,
    analysis: Option<&'a OjvAnalysis>,
}

impl<'a> IvmNormalizerContext<'a> {
    fn new(formats: &'a LakeFormatRegistry, analysis: Option<&'a OjvAnalysis>) -> Self {
        Self { formats, analysis }
    }

    fn ojv_root(&self, join: &Join) -> Option<&'a OjvMultiJoin> {
        self.analysis?.multi_joins.iter().find(|multi_join| {
            matches!(&multi_join.original_root, LogicalPlan::Join(root) if root == join)
        })
    }
}

impl IvmNormalizer {
    pub async fn normalize(
        &self,
        plan: LogicalPlan,
        formats: &LakeFormatRegistry,
    ) -> Result<NormalizedIvmPlan, IvmError> {
        // Row-id normalization pipeline:
        //
        // SQL / logical join tree
        //          |
        //          v
        // +------------------+
        // | OjvAnalyzer      | assign stable input ids
        // +------------------+
        //          |
        //          v
        // recursive normalize
        //   each input scan -> qualified __ivm_row_id
        //          |
        //          v
        // OJV multi-join root
        //   input i -> __ivm_input_i_row_id
        //   all inputs -> final __ivm_row_id
        //
        // Analyze before normalization so each OJV root can own its input
        // identity columns. Non-OJV join shapes currently fall back to their
        // local row-id handling.
        let analysis = OjvAnalyzer.analyze(&plan).ok();
        let context = IvmNormalizerContext::new(formats, analysis.as_ref());
        Ok(NormalizedIvmPlan::new(
            self.normalize_plan(plan, &context).await?,
        ))
    }

    #[async_recursion]
    async fn normalize_plan(
        &self,
        plan: LogicalPlan,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        match plan {
            LogicalPlan::TableScan(scan) => self.normalize_scan(scan, context).await,
            LogicalPlan::Projection(projection) => {
                self.normalize_projection(projection, context).await
            }
            LogicalPlan::Filter(filter) => self.normalize_filter(filter, context).await,
            LogicalPlan::Join(join) => self.normalize_join(join, context).await,
            LogicalPlan::Union(union) => self.normalize_union(union, context).await,
            LogicalPlan::Aggregate(aggregate) => self.normalize_aggregate(aggregate, context).await,
            LogicalPlan::EmptyRelation(empty) => Ok(LogicalPlan::Projection(Projection::try_new(
                vec![datafusion::logical_expr::lit(0_i64).alias(ROW_ID_COLUMN)],
                Arc::new(LogicalPlan::EmptyRelation(empty)),
            )?)),
            other => Err(IvmError::UnsupportedOperator(other.display().to_string())),
        }
    }

    async fn normalize_scan(
        &self,
        scan: TableScan,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        let source_schema = scan.source.schema();
        let identity_columns = if source_schema
            .fields()
            .iter()
            .any(|field| field.name() == ROW_ID_COLUMN)
        {
            vec![ROW_ID_COLUMN.to_string()]
        } else {
            let table = table_identifier(&scan.table_name)?;
            let catalog = table.parts().first().ok_or_else(|| {
                IvmError::SourceMetadata(format!("table `{table}` has no catalog"))
            })?;
            let format = context.formats.format(catalog).ok_or_else(|| {
                IvmError::SourceMetadata(format!("no lake format registered for `{catalog}`"))
            })?;
            format
                .get_identity_columns(&table)
                .await
                .map_err(|error| IvmError::SourceMetadata(error.to_string()))?
        };
        self.add_identity_projection(scan, identity_columns)
    }

    fn add_identity_projection(
        &self,
        scan: TableScan,
        identity_columns: Vec<String>,
    ) -> Result<LogicalPlan, IvmError> {
        let source_schema = scan.source.schema();
        let original_projection = scan
            .projection
            .clone()
            .unwrap_or_else(|| (0..source_schema.fields().len()).collect::<Vec<_>>());
        if identity_columns.is_empty() {
            return Err(IvmError::MissingSourceRowId {
                table: scan.table_name.to_string(),
                column: ROW_ID_COLUMN.to_string(),
            });
        }

        let mut projection = original_projection.clone();
        for column in &identity_columns {
            let (index, field) = source_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, field)| field.name() == column)
                .ok_or_else(|| IvmError::MissingSourceRowId {
                    table: scan.table_name.to_string(),
                    column: column.clone(),
                })?;
            if field.is_nullable() {
                return Err(IvmError::NullableSourceRowId(column.clone()));
            }
            if !projection.contains(&index) {
                projection.push(index);
            }
        }
        let scan = TableScanBuilder::from(scan)
            .with_projection(Some(projection))
            .build()?;
        if identity_columns.len() == 1 && identity_columns[0] == ROW_ID_COLUMN {
            return Ok(LogicalPlan::TableScan(scan));
        }

        let qualifier = Some(scan.table_name.clone());
        let mut exprs = original_projection
            .into_iter()
            .map(|index| {
                Expr::Column(Column::new(
                    qualifier.clone(),
                    source_schema.field(index).name(),
                ))
            })
            .collect::<Vec<_>>();
        let identity = identity_columns
            .into_iter()
            .map(|column| Expr::Column(Column::new(qualifier.clone(), column)))
            .collect::<Vec<_>>();
        exprs.push(
            ivm_sha1_expr(RowIdDomain::Source, identity)
                .alias_qualified(qualifier.clone(), ROW_ID_COLUMN),
        );
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(LogicalPlan::TableScan(scan)),
        )?))
    }

    async fn normalize_projection(
        &self,
        projection: Projection,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        let input = Arc::new(
            self.normalize_plan((*projection.input).clone(), context)
                .await?,
        );
        let mut exprs = projection.expr;
        let hidden_columns = input
            .schema()
            .iter()
            .filter(|(_, field)| field.name().starts_with("__ivm_"))
            .map(|(qualifier, field)| Column::new(qualifier.cloned(), field.name()))
            .collect::<Vec<_>>();
        for column in hidden_columns {
            if !projection.schema.has_column(&column) {
                exprs.push(Expr::Column(column));
            }
        }
        Ok(LogicalPlan::Projection(Projection::try_new(exprs, input)?))
    }

    async fn normalize_filter(
        &self,
        filter: Filter,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        let input = Arc::new(
            self.normalize_plan((*filter.input).clone(), context)
                .await?,
        );
        Ok(LogicalPlan::Filter(Filter::try_new(
            filter.predicate,
            input,
        )?))
    }

    async fn normalize_join(
        &self,
        join: Join,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        if !matches!(
            join.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        ) {
            return Err(IvmError::UnsupportedJoinType(join.join_type));
        }
        let ojv_root = context.ojv_root(&join);
        let left = Arc::new(self.normalize_plan((*join.left).clone(), context).await?);
        let right = Arc::new(self.normalize_plan((*join.right).clone(), context).await?);
        let plan = LogicalPlan::Join(Join::try_new(
            left,
            right,
            join.on,
            join.filter,
            join.join_type,
            join.join_constraint,
            join.null_equality,
            join.null_aware,
        )?);
        match ojv_root {
            Some(multi_join) => project_output_for_ojv(plan, multi_join),
            None => Ok(plan),
        }
    }

    async fn normalize_union(
        &self,
        union: Union,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        let output_width = union.schema.fields().len();
        let mut inputs = Vec::with_capacity(union.inputs.len());
        for (branch, input) in union.inputs.into_iter().enumerate() {
            let input = Arc::new(self.normalize_plan((*input).clone(), context).await?);
            let row_id = single_row_id(&input)?;
            let mut exprs = input
                .schema()
                .columns()
                .into_iter()
                .take(output_width)
                .zip(union.schema.fields().iter())
                .map(|(column, field)| Expr::Column(column).alias(field.name()))
                .collect::<Vec<_>>();
            exprs.push(
                hash::ivm_sha1_expr(RowIdDomain::UnionBranch(branch), [Expr::Column(row_id)])
                    .alias(ROW_ID_COLUMN),
            );
            inputs.push(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs, input,
            )?)));
        }
        Ok(LogicalPlan::Union(Union::try_new(inputs)?))
    }

    async fn normalize_aggregate(
        &self,
        aggregate: Aggregate,
        context: &IvmNormalizerContext<'_>,
    ) -> Result<LogicalPlan, IvmError> {
        let group_key_count = aggregate.group_expr.len();
        let input = Arc::new(
            self.normalize_plan((*aggregate.input).clone(), context)
                .await?,
        );
        let aggregate = Aggregate::try_new(input, aggregate.group_expr, aggregate.aggr_expr)?;
        let group_keys = aggregate
            .schema
            .columns()
            .into_iter()
            .take(group_key_count)
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let mut exprs = aggregate
            .schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        exprs.push(hash::ivm_sha1_expr(RowIdDomain::Aggregate, group_keys).alias(ROW_ID_COLUMN));
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(LogicalPlan::Aggregate(aggregate)),
        )?))
    }
}

pub async fn normalize_ivm_plan(
    plan: LogicalPlan,
    formats: &LakeFormatRegistry,
) -> Result<NormalizedIvmPlan, IvmError> {
    IvmNormalizer.normalize(plan, formats).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::TableReference;
    use datafusion::datasource::default_table_source::DefaultTableSource;
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    async fn session_with_tables(
        tables: &[(&str, &[&str])],
    ) -> Result<SessionContext, Box<dyn std::error::Error>> {
        let session = SessionContext::new();
        for (name, columns) in tables {
            let fields = columns
                .iter()
                .map(|column| Field::new(*column, DataType::Int64, false))
                .collect::<Vec<_>>();
            session.register_table(
                *name,
                Arc::new(EmptyTable::new(Arc::new(Schema::new(fields)))),
            )?;
        }
        Ok(session)
    }

    #[tokio::test]
    async fn left_join_exposes_input_and_output_identities()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = session_with_tables(&[
            ("a", &[ROW_ID_COLUMN, "a_id"]),
            ("b", &[ROW_ID_COLUMN, "b_id"]),
        ])
        .await?;
        let plan = session
            .state()
            .create_logical_plan("SELECT a_id, b_id FROM a LEFT JOIN b ON a_id = b_id")
            .await?;
        let normalized = normalize_ivm_plan(plan, &LakeFormatRegistry::new())
            .await
            .expect("normalize left join");

        assert_eq!(row_id_columns(normalized.plan.schema()).len(), 1);
        assert!(
            normalized
                .plan
                .display_indent()
                .to_string()
                .contains("Left Join")
        );
        let names = normalized
            .plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert!(names.contains(&"__ivm_input_0_row_id"));
        assert!(names.contains(&"__ivm_input_1_row_id"));
        assert!(names.contains(&ROW_ID_COLUMN));
        Ok(())
    }

    #[tokio::test]
    async fn union_hashes_each_branch_identity() -> Result<(), Box<dyn std::error::Error>> {
        let session =
            session_with_tables(&[("a", &[ROW_ID_COLUMN, "k"]), ("b", &[ROW_ID_COLUMN, "k"])])
                .await?;
        let plan = session
            .state()
            .create_logical_plan("SELECT k FROM a UNION ALL SELECT k FROM b")
            .await?;
        let normalized = normalize_ivm_plan(plan, &LakeFormatRegistry::new())
            .await
            .expect("normalize union");
        let display = normalized.plan.display_indent().to_string();

        assert_eq!(row_id_columns(normalized.plan.schema()).len(), 1);
        assert!(display.contains("_ivm_sha1"));
        Ok(())
    }

    #[tokio::test]
    async fn primary_key_is_hashed_into_hidden_row_id() -> Result<(), Box<dyn std::error::Error>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let source = Arc::new(DefaultTableSource::new(Arc::new(EmptyTable::new(schema))));
        let scan = TableScanBuilder::new(TableReference::bare("a"), source)
            .with_projection(Some(vec![1]))
            .build()?;
        let normalized = IvmNormalizer.add_identity_projection(scan, vec!["id".to_string()])?;

        let names = normalized
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["k", ROW_ID_COLUMN]);
        assert!(
            normalized
                .display_indent()
                .to_string()
                .contains("_ivm_sha1")
        );
        Ok(())
    }
}
