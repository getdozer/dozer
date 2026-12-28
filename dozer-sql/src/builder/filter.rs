use dozer_core::{app::AppPipeline, node::PortHandle, DEFAULT_PORT_HANDLE};
use dozer_sql_expression::{
    builder::NameOrAlias,
    sqlparser::ast::{BinaryOperator, Expr, SetExpr},
};

use super::{query_to_pipeline, QueryContext, TableInfo};
use crate::{
    errors::PipelineError,
    product::join::{
        factory::{LEFT_JOIN_PORT, RIGHT_JOIN_PORT},
        semi::SemiJoinFactory,
    },
    selection::factory::SelectionProcessorFactory,
};

// Only top-level conjuncts can be applied as independent filters. In particular,
// a semi-join under OR would discard rows that satisfy the other operand.
fn has_membership(expr: &Expr) -> bool {
    match expr {
        Expr::InSubquery { negated: false, .. } => true,
        Expr::Nested(expr) => has_membership(expr),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => has_membership(left) || has_membership(right),
        _ => false,
    }
}

pub(super) fn insert_filter(
    predicate: Expr,
    input: (String, PortHandle),
    pipeline: &mut AppPipeline,
    ctx: &mut QueryContext,
    idx: usize,
) -> Result<(String, PortHandle), Box<PipelineError>> {
    match predicate {
        Expr::Nested(expr) if has_membership(&expr) => {
            insert_filter(*expr, input, pipeline, ctx, idx)
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } if has_membership(&left) || has_membership(&right) => {
            let filtered = insert_filter(*left, input, pipeline, ctx, idx)?;
            insert_filter(*right, filtered, pipeline, ctx, idx)
        }
        Expr::InSubquery {
            expr,
            subquery,
            negated: false,
        } => {
            if subquery.fetch.is_some()
                || !subquery.locks.is_empty()
                || !matches!(&*subquery.body, SetExpr::Select(select)
                    if select.into.is_none() && select.from.len() == 1)
            {
                return Err(PipelineError::InvalidQuery(
                    "IN requires a SELECT with one FROM clause and no INTO, FETCH or locks".into(),
                )
                .into());
            }

            let id = format!("semi-join--{}", ctx.get_next_processor_id());
            // Inherit outer CTEs, but don't expose the inner SELECT or its CTEs
            // as tables in the surrounding query.
            let mut inner = ctx.clone();
            query_to_pipeline(
                TableInfo {
                    name: NameOrAlias(id.clone(), None),
                    override_name: None,
                },
                *subquery,
                pipeline,
                &mut inner,
                idx,
                false,
            )?;
            let output = inner
                .pipeline_map
                .remove(&(idx, id.clone()))
                .ok_or_else(|| PipelineError::InvalidQuery("Missing IN subquery output".into()))?;
            ctx.used_sources = inner.used_sources;
            ctx.processors_list = inner.processors_list;
            ctx.processor_counter = inner.processor_counter;

            let join = SemiJoinFactory::new(id.clone(), *expr, ctx.runtime.clone());
            pipeline.add_processor(Box::new(join), id.clone());
            pipeline.connect_nodes(input.0, input.1, id.clone(), LEFT_JOIN_PORT);
            pipeline.connect_nodes(output.node, output.port, id.clone(), RIGHT_JOIN_PORT);
            Ok((id, DEFAULT_PORT_HANDLE))
        }
        _ => {
            let id = format!("select--{}", ctx.get_next_processor_id());
            let filter = SelectionProcessorFactory::new(
                id.clone(),
                predicate,
                ctx.udfs.clone(),
                ctx.runtime.clone(),
            );
            pipeline.add_processor(Box::new(filter), id.clone());
            pipeline.connect_nodes(input.0, input.1, id.clone(), DEFAULT_PORT_HANDLE);
            Ok((id, DEFAULT_PORT_HANDLE))
        }
    }
}
