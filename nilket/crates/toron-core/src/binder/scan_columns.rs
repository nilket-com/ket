use super::{
	Arc, Binder, BindingError, Expr, JoinOrderSourceCapture, LogicalPlan,
	OptimizerExplainRenderTrace, OptimizerTrace, RelationScope, Schema, ScopedExecutionPlan,
};

impl Binder<'_> {
	/// ADR 0782: a scan that names its columns is a projection over the whole table, as the SQL planner
	/// writes it. `push_down_scan_projection` then reads only what the plan needs, which is a set and
	/// cannot carry the order or a repeated column.
	pub(super) async fn bind_scan_columns(
		&self,
		scan: &LogicalPlan,
		columns: &[String],
		trace: &mut OptimizerTrace,
		render_trace: &mut Option<OptimizerExplainRenderTrace>,
		join_order_source_capture: JoinOrderSourceCapture,
		recursive_ctx: Option<(String, Arc<Schema>)>,
	) -> Result<ScopedExecutionPlan, BindingError> {
		let mut scan = scan.clone();
		let qualifier = match &mut scan {
			LogicalPlan::Scan { projection, .. } => {
				*projection = None;
				None
			}
			LogicalPlan::ScanNamed { table, projection } => {
				*projection = None;
				Some(table.clone())
			}
			other => unreachable!("only a scan names its columns: {other:?}"),
		};
		let project = LogicalPlan::Project {
			input: Box::new(scan),
			exprs: columns.iter().map(Expr::column).collect(),
			output_names: vec![None; columns.len()],
		};
		let mut bound = self
			.bind_plan_with_trace(
				&project,
				trace,
				render_trace,
				join_order_source_capture,
				recursive_ctx,
			)
			.await?;
		let schema = bound.plan.schema();
		bound.scope = match qualifier {
			// Still the table's columns: a name above may qualify them with it.
			Some(table) => RelationScope::scan(table, &schema),
			None => RelationScope::empty(schema),
		};
		Ok(bound)
	}
}
