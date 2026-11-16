use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::Column;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::default_table_source::DefaultTableSource;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::logical_plan::TableScanBuilder;
use datafusion::logical_expr::{Expr, LogicalPlan, TableType};
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use futures::StreamExt;

use super::plan_utils::project_plan;

static NEXT_CTE_ID: AtomicU64 = AtomicU64::new(1);

/// A logical scan marker replaced with a cached MemTable before physical planning.
#[derive(Debug)]
struct CteConsumerTable {
    id: u64,
    schema: SchemaRef,
}

#[async_trait]
impl TableProvider for CteConsumerTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _session: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Plan(format!(
            "CTE consumer {} must be replaced before physical planning",
            self.id
        )))
    }
}

/// Query-local producer definitions. Each reference contains only its CTE ID.
#[derive(Default)]
pub struct CteContext {
    producers: RefCell<BTreeMap<u64, LogicalPlan>>,
}

impl CteContext {
    /// Register a producer and return a scan of its cached result.
    pub fn cte_ref(&self, input: LogicalPlan) -> Result<LogicalPlan> {
        let id = NEXT_CTE_ID.fetch_add(1, Ordering::Relaxed);
        let original = input.schema().columns();
        // A shared subplan can have equal field names under different qualifiers.
        // Give cached columns unique names, then restore the original schema.
        let names = (0..original.len())
            .map(|index| format!("__shared_cte_{id}_column_{index}"))
            .collect::<Vec<_>>();
        let renamed = project_plan(
            input,
            original
                .iter()
                .zip(&names)
                .map(|(column, name)| Expr::Column(column.clone()).alias(name))
                .collect(),
        )?;
        let source = Arc::new(DefaultTableSource::new(Arc::new(CteConsumerTable {
            id,
            schema: Arc::new(renamed.schema().as_arrow().clone()),
        })));
        let consumer = LogicalPlan::TableScan(
            TableScanBuilder::new(format!("__cte_consumer_{id}"), source).build()?,
        );
        self.producers.borrow_mut().insert(id, renamed);
        project_plan(
            consumer,
            original
                .into_iter()
                .zip(names)
                .map(|(column, name)| {
                    Expr::Column(Column::from_name(name))
                        .alias_qualified(column.relation, column.name)
                })
                .collect(),
        )
    }

    #[cfg(test)]
    pub(crate) fn producer_plans(&self) -> Vec<LogicalPlan> {
        self.producers.borrow().values().cloned().collect()
    }
}

struct CteDefinition {
    id: u64,
    producer: LogicalPlan,
    dependencies: BTreeSet<u64>,
}

/// A logical query and its shared producers, ordered from dependencies to users.
///
/// Producers are evaluated once and their cached results replace consumer scans.
/// Constructing this value does not execute any part of the query.
pub struct CteQuery {
    result: LogicalPlan,
    result_dependencies: BTreeSet<u64>,
    definitions: Vec<CteDefinition>,
}

impl CteQuery {
    pub fn new(result: LogicalPlan, context: CteContext) -> Result<Self> {
        let mut pending = BTreeMap::new();
        let mut producers = context.producers.into_inner();
        let result_dependencies = consumer_ids(&result)?;
        let mut needed = result_dependencies.clone();
        while let Some(id) = needed.pop_first() {
            if pending.contains_key(&id) {
                continue;
            }
            let producer = producers
                .remove(&id)
                .ok_or_else(|| DataFusionError::Plan(format!("CTE {id} has no producer")))?;
            let dependencies = consumer_ids(&producer)?;
            needed.extend(dependencies.iter().copied());
            pending.insert(
                id,
                CteDefinition {
                    id,
                    producer,
                    dependencies,
                },
            );
        }

        let mut definitions = Vec::with_capacity(pending.len());
        let mut ready = BTreeSet::new();
        while !pending.is_empty() {
            let id = pending
                .iter()
                .find(|(_, definition)| definition.dependencies.is_subset(&ready))
                .map(|(id, _)| *id)
                .ok_or_else(|| DataFusionError::Plan("cyclic or missing CTE dependency".into()))?;
            definitions.push(pending.remove(&id).expect("selected CTE exists"));
            ready.insert(id);
        }
        Ok(Self {
            result,
            result_dependencies,
            definitions,
        })
    }
}

/// Pretty-print the complete CTE dependency graph and logical plans.
struct CteQueryPrinter<'a>(&'a CteQuery);

impl fmt::Display for CteQueryPrinter<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "CTE dependencies (execution order):")?;
        for definition in &self.0.definitions {
            writeln!(
                f,
                "  producer {} <- {}",
                definition.id,
                format_dependencies(&definition.dependencies)
            )?;
        }
        writeln!(
            f,
            "  result <- {}",
            format_dependencies(&self.0.result_dependencies)
        )?;
        writeln!(f, "CTE logical plans:")?;
        for definition in &self.0.definitions {
            writeln!(f, "  producer {}:", definition.id)?;
            write_indented_plan(f, &definition.producer)?;
        }
        writeln!(f, "  result:")?;
        write_indented_plan(f, &self.0.result)
    }
}

fn format_dependencies(ids: &BTreeSet<u64>) -> String {
    if ids.is_empty() {
        return "source".to_owned();
    }
    ids.iter()
        .map(|id| format!("producer {id}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn write_indented_plan(f: &mut fmt::Formatter<'_>, plan: &LogicalPlan) -> fmt::Result {
    for line in plan.display_indent().to_string().lines() {
        writeln!(f, "    {line}")?;
    }
    Ok(())
}

pub struct QueryExecutionResult {
    pub batches: Vec<RecordBatch>,
    /// Peak DataFusion reservations plus retained CTE and result batch sizes.
    /// This is query accounting, not process RSS.
    pub peak_memory_bytes: usize,
}

pub struct CteQueryExecutor<'a> {
    session: &'a SessionContext,
}

struct TrackedExecution {
    pool: Arc<PeakMemoryPool>,
    memory_pool: Arc<dyn MemoryPool>,
    task: Arc<TaskContext>,
}

impl TrackedExecution {
    fn new(session: &SessionContext) -> Result<Self> {
        let pool = Arc::new(PeakMemoryPool::new(Arc::clone(
            &session.runtime_env().memory_pool,
        )));
        let runtime = RuntimeEnvBuilder::from_runtime_env(&session.runtime_env())
            .with_memory_pool(pool.clone())
            .build_arc()?;
        let session_task = session.task_ctx();
        let task = Arc::new(TaskContext::new(
            session_task.task_id(),
            session_task.session_id(),
            session_task.session_config().clone(),
            session_task.scalar_functions().clone(),
            session_task.higher_order_functions().clone(),
            session_task.aggregate_functions().clone(),
            session_task.window_functions().clone(),
            runtime,
        ));
        let memory_pool: Arc<dyn MemoryPool> = pool.clone();
        Ok(Self {
            pool,
            memory_pool,
            task,
        })
    }

    async fn collect(
        &self,
        execution: Arc<dyn ExecutionPlan>,
        consumer: String,
    ) -> Result<(Vec<RecordBatch>, MemoryReservation)> {
        collect_tracked(
            execution,
            Arc::clone(&self.task),
            &self.memory_pool,
            consumer,
        )
        .await
    }
}

/// Collect a physical plan with the same peak-memory accounting as CTE queries.
pub async fn collect_with_peak(
    session: &SessionContext,
    execution: Arc<dyn ExecutionPlan>,
) -> Result<QueryExecutionResult> {
    let tracked = TrackedExecution::new(session)?;
    let (batches, _reservation) = tracked
        .collect(execution, "query-result".to_owned())
        .await?;
    Ok(QueryExecutionResult {
        batches,
        peak_memory_bytes: tracked.pool.peak(),
    })
}

impl<'a> CteQueryExecutor<'a> {
    pub fn new(session: &'a SessionContext) -> Self {
        Self { session }
    }

    pub async fn execute(&self, query: &CteQuery) -> Result<QueryExecutionResult> {
        let started = Instant::now();
        eprintln!("[cte] {}", CteQueryPrinter(query));
        let tracked = TrackedExecution::new(self.session)?;
        let mut cached = BTreeMap::new();
        let mut reservations = Vec::new();

        // Evaluate shared producers in dependency order, then run the result:
        //
        //   producer A -> producer B -> result query
        //   cache A       cache B       execute
        //
        // All stages use one pool so peak memory spans the whole query.
        for definition in &query.definitions {
            let stage_started = Instant::now();
            let producer = replace_refs(definition.producer.clone(), &cached)?;
            let execution = self.session.state().create_physical_plan(&producer).await?;
            let schema = execution.schema();
            let (batches, reservation) = tracked
                .collect(execution, format!("cte-{}", definition.id))
                .await?;
            eprintln!(
                "[cte] producer {} complete: batches={}, rows={}, cached_bytes={}, elapsed_ms={}",
                definition.id,
                batches.len(),
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                reservation.size(),
                stage_started.elapsed().as_millis()
            );
            let table = Arc::new(MemTable::try_new(schema, vec![batches])?);
            let plan = self.session.read_table(table)?.into_unoptimized_plan();
            cached.insert(definition.id, plan);
            reservations.push(reservation);
        }
        let result = replace_refs(query.result.clone(), &cached)?;
        let execution = self.session.state().create_physical_plan(&result).await?;
        let (batches, result_reservation) =
            tracked.collect(execution, "cte-result".to_owned()).await?;
        let peak_memory_bytes = tracked.pool.peak();
        eprintln!(
            "[cte] complete: producers={}, batches={}, rows={}, result_bytes={}, cached_bytes={}, peak_memory_bytes={} ({:.2} MiB), elapsed_ms={}",
            query.definitions.len(),
            batches.len(),
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            result_reservation.size(),
            reservations
                .iter()
                .map(MemoryReservation::size)
                .sum::<usize>(),
            peak_memory_bytes,
            peak_memory_bytes as f64 / (1024.0 * 1024.0),
            started.elapsed().as_millis()
        );
        eprintln!();
        Ok(QueryExecutionResult {
            batches,
            peak_memory_bytes,
        })
    }
}

async fn collect_tracked(
    execution: Arc<dyn ExecutionPlan>,
    task: Arc<TaskContext>,
    pool: &Arc<dyn MemoryPool>,
    consumer: String,
) -> Result<(Vec<RecordBatch>, MemoryReservation)> {
    let mut stream: SendableRecordBatchStream = execute_stream(execution, task)?;
    let reservation = MemoryConsumer::new(consumer).register(pool);
    let mut batches = Vec::new();
    // Record batches retained by collect are not reserved by DataFusion's
    // operators. Reserve each batch as it arrives so it overlaps with live
    // operator reservations in the measured peak.
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        reservation.try_grow(batch.get_array_memory_size())?;
        batches.push(batch);
    }
    Ok((batches, reservation))
}

fn replace_refs(plan: LogicalPlan, cached: &BTreeMap<u64, LogicalPlan>) -> Result<LogicalPlan> {
    plan.transform_up(|node| match node {
        LogicalPlan::TableScan(scan) => {
            if let Some(id) = consumer_id(&scan) {
                let source = cached
                    .get(&id)
                    .ok_or_else(|| DataFusionError::Plan(format!("CTE {id} was not cached")))?;
                Ok(Transformed::yes(source.clone()))
            } else {
                Ok(Transformed::no(LogicalPlan::TableScan(scan)))
            }
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

fn consumer_id(scan: &datafusion::logical_expr::logical_plan::TableScan) -> Option<u64> {
    scan.source
        .as_ref()
        .downcast_ref::<DefaultTableSource>()?
        .table_provider
        .downcast_ref::<CteConsumerTable>()
        .map(|consumer| consumer.id)
}

fn consumer_ids(plan: &LogicalPlan) -> Result<BTreeSet<u64>> {
    let mut ids = BTreeSet::new();
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(id) = consumer_id(scan)
        {
            ids.insert(id);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

#[derive(Debug)]
struct PeakMemoryPool {
    inner: Arc<dyn MemoryPool>,
    used: AtomicUsize,
    peak: AtomicUsize,
}

impl PeakMemoryPool {
    fn new(inner: Arc<dyn MemoryPool>) -> Self {
        Self {
            inner,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
    fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }
    fn record_growth(&self, bytes: usize) {
        let used = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(used, Ordering::Relaxed);
    }
}

impl Drop for PeakMemoryPool {
    fn drop(&mut self) {
        // The last pool reference is released only after all query reservations.
        // A nonzero balance means a reservation leaked or grow/shrink diverged.
        assert_eq!(
            self.used.load(Ordering::Relaxed),
            0,
            "CTE query memory reservations were not fully released"
        );
    }
}

impl fmt::Display for PeakMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "peak-tracking({})", self.inner)
    }
}

impl MemoryPool for PeakMemoryPool {
    fn name(&self) -> &str {
        "cte-peak"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.record_growth(additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, bytes: usize) {
        self.inner.shrink(reservation, bytes);
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner.try_grow(reservation, additional)?;
        self.record_growth(additional);
        Ok(())
    }
    fn reserved(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::logical_plan::Union;

    use super::*;

    #[tokio::test]
    async fn caches_nested_ctes_and_restores_duplicate_column_names() -> Result<()> {
        let session = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        for table in ["a", "b"] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )?;
            session.register_table(
                table,
                Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])?),
            )?;
        }
        let source = session
            .sql("SELECT a.id, b.id FROM a CROSS JOIN b")
            .await?
            .into_unoptimized_plan();
        let expected_schema = source.schema().clone();
        let context = CteContext::default();
        let first = context.cte_ref(source)?;
        assert_eq!(first.schema(), &expected_schema);
        let second = context.cte_ref(first)?;
        assert_eq!(second.schema(), &expected_schema);
        let plan = LogicalPlan::Union(Union::try_new(vec![
            Arc::new(second.clone()),
            Arc::new(second),
        ])?);
        let query = CteQuery::new(plan, context)?;
        assert_eq!(query.definitions.len(), 2);
        assert!(
            query.definitions[1]
                .dependencies
                .contains(&query.definitions[0].id)
        );
        let printed = CteQueryPrinter(&query).to_string();
        assert!(printed.contains("CTE dependencies (execution order):"));
        assert!(printed.contains("CTE logical plans:"));
        assert!(printed.contains("TableScan: __cte_consumer_"));
        let result = CteQueryExecutor::new(&session).execute(&query).await?;
        assert!(result.peak_memory_bytes > 0);
        assert_eq!(
            result
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
        assert_eq!(result.batches[0].num_columns(), 2);
        Ok(())
    }
}
