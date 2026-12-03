use super::{InvalidQuery, PipelineError, QueryContext};
use dozer_sql_expression::sqlparser::ast::{
    BinaryOperator, Expr, Ident, Join, JoinConstraint, JoinOperator, Select, SelectItem, SetExpr,
    TableAlias, TableFactor, TableWithJoins,
};

pub(super) fn lower(select: &mut Select, context: &mut QueryContext) -> Result<(), PipelineError> {
    let Some(predicate) = select.selection.take() else {
        return Ok(());
    };
    if select.from.len() != 1 {
        select.selection = Some(predicate);
        return Ok(());
    }
    let from = &mut select.from[0];
    let previous_memberships = context.membership_aliases.len();
    let outer_name = match &from.relation {
        _ if !from.joins.is_empty() => None,
        TableFactor::Table { name, alias, .. } => alias
            .as_ref()
            .map(|a| a.name.clone())
            .or_else(|| name.0.last().cloned()),
        _ => None,
    };
    select.selection = lower_predicate(predicate, from, outer_name, context)?;
    if context.membership_aliases.len() != previous_memberships
        && select
            .projection
            .iter()
            .any(|item| matches!(item, SelectItem::Wildcard(_)))
    {
        return Err(InvalidQuery("Unqualified wildcard projection with membership is not supported yet; select explicit outer columns".to_string()));
    }
    Ok(())
}

fn lower_predicate(
    predicate: Expr,
    from: &mut TableWithJoins,
    outer_name: Option<Ident>,
    context: &mut QueryContext,
) -> Result<Option<Expr>, PipelineError> {
    match predicate {
        Expr::Nested(inner) => lower_predicate(*inner, from, outer_name, context),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let left = lower_predicate(*left, from, outer_name.clone(), context)?;
            let right = lower_predicate(*right, from, outer_name, context)?;
            Ok(match (left, right) {
                (Some(left), Some(right)) => Some(Expr::BinaryOp {
                    left: Box::new(left),
                    op: BinaryOperator::And,
                    right: Box::new(right),
                }),
                (left, right) => left.or(right),
            })
        }
        Expr::InSubquery {
            expr,
            mut subquery,
            negated: false,
        } => {
            if subquery.with.is_some()
                || !subquery.order_by.is_empty()
                || subquery.limit.is_some()
                || subquery.offset.is_some()
                || subquery.fetch.is_some()
                || !subquery.locks.is_empty()
            {
                return Err(InvalidQuery(
                    "Ordered, limited or WITH membership queries are not supported yet".to_string(),
                ));
            }
            let SetExpr::Select(inner) = subquery.body.as_mut() else {
                return Err(InvalidQuery(
                    "Membership requires a single-column SELECT".to_string(),
                ));
            };
            let projected = match inner.projection.as_slice() {
                [SelectItem::UnnamedExpr(value)]
                | [SelectItem::ExprWithAlias { expr: value, .. }]
                    if matches!(value, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) =>
                {
                    value.clone()
                }
                _ => {
                    return Err(InvalidQuery(
                        "Membership currently requires one column reference".to_string(),
                    ))
                }
            };
            if !inner.group_by.is_empty() || inner.having.is_some() {
                return Err(InvalidQuery(
                    "Grouped membership queries are not supported yet".to_string(),
                ));
            }
            let not_null = Expr::IsNotNull(Box::new(projected.clone()));
            inner.selection = Some(match inner.selection.take() {
                Some(condition) => Expr::BinaryOp {
                    left: Box::new(condition),
                    op: BinaryOperator::And,
                    right: Box::new(not_null),
                },
                None => not_null,
            });
            let alias = loop {
                let candidate = format!("__dozer_membership_{}", context.get_next_processor_id());
                let used = std::iter::once(&from.relation)
                    .chain(from.joins.iter().map(|join| &join.relation))
                    .any(|relation| match relation {
                        TableFactor::Table { name, alias, .. } => alias
                            .as_ref()
                            .map(|a| &a.name)
                            .or_else(|| name.0.last())
                            .is_some_and(|name| name.value.eq_ignore_ascii_case(&candidate)),
                        TableFactor::Derived {
                            alias: Some(alias), ..
                        } => alias.name.value.eq_ignore_ascii_case(&candidate),
                        _ => false,
                    });
                if !used {
                    break candidate;
                }
            };
            let key = Ident::new("__membership_key");
            inner.projection = vec![SelectItem::ExprWithAlias {
                expr: projected,
                alias: key.clone(),
            }];
            context.membership_aliases.insert(alias.clone());
            let left = match *expr {
                Expr::Identifier(column) => Expr::CompoundIdentifier(vec![
                    outer_name.ok_or_else(|| {
                        InvalidQuery(
                            "Unqualified membership column requires a base table".to_string(),
                        )
                    })?,
                    column,
                ]),
                other => other,
            };
            from.joins.push(Join {
                relation: TableFactor::Derived {
                    lateral: false,
                    subquery,
                    alias: Some(TableAlias {
                        name: Ident::new(&alias),
                        columns: vec![],
                    }),
                },
                join_operator: JoinOperator::Inner(JoinConstraint::On(Expr::BinaryOp {
                    left: Box::new(left),
                    op: BinaryOperator::Eq,
                    right: Box::new(Expr::CompoundIdentifier(vec![Ident::new(alias), key])),
                })),
            });
            Ok(None)
        }
        other => Ok(Some(other)),
    }
}
