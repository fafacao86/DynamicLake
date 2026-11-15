use std::collections::HashMap;

use datafusion::logical_expr::LogicalPlan;

use crate::ivm::plan_utils::table_scan_identifier;

use super::IvmRefreshContext;

/// Per-refresh cache of subtrees that contain the changed base table.
pub struct IvmDeltaRewriteScope {
    changed: HashMap<LogicalPlan, bool>,
}

impl IvmDeltaRewriteScope {
    pub fn analyze(root: &LogicalPlan, refresh: &IvmRefreshContext) -> Self {
        let mut scope = Self {
            changed: HashMap::new(),
        };
        scope.visit(root, refresh.changed_table());
        scope
    }

    pub fn may_change(&self, plan: &LogicalPlan) -> bool {
        self.changed.get(plan).copied().unwrap_or(false)
    }

    fn visit(
        &mut self,
        plan: &LogicalPlan,
        changed_table: &dynamic_lake_core::TableIdentifier,
    ) -> bool {
        if let Some(changed) = self.changed.get(plan) {
            return *changed;
        }
        let mut changed = match plan {
            LogicalPlan::TableScan(scan) => {
                table_scan_identifier(scan).is_ok_and(|table| table == *changed_table)
            }
            _ => false,
        };
        if !changed {
            changed = plan
                .inputs()
                .into_iter()
                .any(|input| self.visit(input, changed_table));
        }
        self.changed.insert(plan.clone(), changed);
        changed
    }
}
