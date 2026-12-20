use std::collections::HashMap;

use dozer_core::{
    event::EventHub,
    node::{PortHandle, Processor, ProcessorFactory},
    DEFAULT_PORT_HANDLE,
};
use dozer_sql_expression::{
    builder::{ExpressionBuilder, NameOrAlias},
    sqlparser::ast::{
        BinaryOperator, Expr as SqlExpr, Ident, JoinConstraint as SqlJoinConstraint,
        JoinOperator as SqlJoinOperator,
    },
};

use dozer_types::{
    errors::internal::BoxedError,
    tonic::async_trait,
    types::{FieldDefinition, Schema},
};

use crate::errors::JoinError;
use crate::errors::PipelineError;
use dozer_sql_expression::builder::extend_schema_source_def;

use super::{
    operator::{JoinOperator, JoinType},
    processor::ProductProcessor,
};

pub(crate) const LEFT_JOIN_PORT: PortHandle = 0;
pub(crate) const RIGHT_JOIN_PORT: PortHandle = 1;

#[derive(Debug)]
pub struct JoinProcessorFactory {
    id: String,
    left: Option<NameOrAlias>,
    right: Option<NameOrAlias>,
    condition: JoinCondition,
    enable_probabilistic_optimizations: bool,
}

#[derive(Debug)]
enum JoinCondition {
    Join(SqlJoinOperator),
    InSubquery(SqlExpr),
}

impl JoinProcessorFactory {
    pub fn new(
        id: String,
        left: Option<NameOrAlias>,
        right: Option<NameOrAlias>,
        join_operator: SqlJoinOperator,
        enable_probabilistic_optimizations: bool,
    ) -> Self {
        Self {
            id,
            left,
            right,
            condition: JoinCondition::Join(join_operator),
            enable_probabilistic_optimizations,
        }
    }

    pub(crate) fn in_subquery(id: String, column: SqlExpr) -> Self {
        Self {
            id,
            left: None,
            right: None,
            condition: JoinCondition::InSubquery(column),
            enable_probabilistic_optimizations: false,
        }
    }

    fn input_schemas(
        &self,
        input: &HashMap<PortHandle, Schema>,
    ) -> Result<(Schema, Schema), PipelineError> {
        let schema = |port, name: &Option<NameOrAlias>| -> Result<Schema, PipelineError> {
            let schema = input
                .get(&port)
                .ok_or(PipelineError::InvalidPortHandle(port))?;
            Ok(match name {
                Some(name) => extend_schema_source_def(schema, name),
                None => schema.clone(),
            })
        };
        let left = schema(LEFT_JOIN_PORT, &self.left)?;
        let right = schema(RIGHT_JOIN_PORT, &self.right)?;
        if matches!(self.condition, JoinCondition::InSubquery(_)) && right.fields.len() != 1 {
            return Err(PipelineError::InvalidQuery(
                "IN subquery must return exactly one column".into(),
            ));
        }
        Ok((left, right))
    }
}

#[async_trait]
impl ProcessorFactory for JoinProcessorFactory {
    fn id(&self) -> String {
        self.id.clone()
    }

    fn type_name(&self) -> String {
        "Join".to_string()
    }
    fn get_input_ports(&self) -> Vec<PortHandle> {
        vec![LEFT_JOIN_PORT, RIGHT_JOIN_PORT]
    }

    fn get_output_ports(&self) -> Vec<PortHandle> {
        vec![DEFAULT_PORT_HANDLE]
    }

    async fn get_output_schema(
        &self,
        _output_port: &PortHandle,
        input_schemas: &HashMap<PortHandle, Schema>,
    ) -> Result<Schema, BoxedError> {
        let (left, right) = self.input_schemas(input_schemas)?;
        match self.condition {
            JoinCondition::InSubquery(_) => Ok(left),
            JoinCondition::Join(_) => Ok(append_schema(&left, &right)),
        }
    }

    async fn build(
        &self,
        input_schemas: HashMap<PortHandle, dozer_types::types::Schema>,
        _output_schemas: HashMap<PortHandle, dozer_types::types::Schema>,
        _event_hub: EventHub,
    ) -> Result<Box<dyn Processor>, BoxedError> {
        let (left_schema, right_schema) = self.input_schemas(&input_schemas)?;
        let (join_type, keys) = match &self.condition {
            JoinCondition::InSubquery(column) => {
                // Only the outer schema participates in name resolution. The inner
                // column is addressed by position, regardless of its alias.
                let ident = match column {
                    SqlExpr::Identifier(name) => std::slice::from_ref(name),
                    SqlExpr::CompoundIdentifier(names) => names.as_slice(),
                    _ => {
                        return Err(PipelineError::InvalidQuery(
                            "IN subquery requires a column on the left".into(),
                        )
                        .into())
                    }
                };
                let left = get_field_index(ident, &left_schema)?
                    .ok_or_else(|| JoinError::InvalidFieldSpecified(column.to_string()))?;
                (JoinType::LeftSemi, (vec![left], vec![0]))
            }
            JoinCondition::Join(operator) => {
                let (join_type, constraint) = match operator {
                    SqlJoinOperator::Inner(c) => (JoinType::Inner, c),
                    SqlJoinOperator::LeftOuter(c) => (JoinType::LeftOuter, c),
                    SqlJoinOperator::RightOuter(c) => (JoinType::RightOuter, c),
                    _ => {
                        return Err(PipelineError::JoinError(JoinError::UnsupportedJoinType).into())
                    }
                };
                let SqlJoinConstraint::On(expression) = constraint else {
                    return Err(
                        PipelineError::JoinError(JoinError::UnsupportedJoinConstraintType).into(),
                    );
                };
                (
                    join_type,
                    parse_join_constraint(expression, &left_schema, &right_schema)?,
                )
            }
        };

        let join_operator = JoinOperator::new(
            join_type,
            keys,
            (&left_schema, &right_schema),
            self.enable_probabilistic_optimizations,
        )?;

        Ok(Box::new(ProductProcessor::new(
            self.id.clone(),
            join_operator,
        )))
    }
}

fn append_schema(left_schema: &Schema, right_schema: &Schema) -> Schema {
    let mut output_schema = Schema::default();

    let left_len = left_schema.fields.len();

    for field in left_schema.fields.iter() {
        output_schema.fields.push(field.clone());
    }

    for field in right_schema.fields.iter() {
        output_schema.fields.push(field.clone());
    }

    for primary_key in left_schema.clone().primary_index.into_iter() {
        output_schema.primary_index.push(primary_key);
    }

    for primary_key in right_schema.clone().primary_index.into_iter() {
        output_schema.primary_index.push(primary_key + left_len);
    }

    output_schema
}

fn parse_join_constraint(
    expression: &dozer_sql_expression::sqlparser::ast::Expr,
    left_join_table: &Schema,
    right_join_table: &Schema,
) -> Result<(Vec<usize>, Vec<usize>), JoinError> {
    match expression {
        SqlExpr::BinaryOp {
            ref left,
            op,
            ref right,
        } => match op {
            BinaryOperator::And => {
                let (mut left_keys, mut right_keys) =
                    parse_join_constraint(left, left_join_table, right_join_table)?;

                let (mut left_keys_from_right, mut right_keys_from_right) =
                    parse_join_constraint(right, left_join_table, right_join_table)?;
                left_keys.append(&mut left_keys_from_right);
                right_keys.append(&mut right_keys_from_right);

                Ok((left_keys, right_keys))
            }
            BinaryOperator::Eq => {
                let mut left_key_indexes = vec![];
                let mut right_key_indexes = vec![];

                let (left_arr, right_arr) =
                    parse_join_eq_expression(left, left_join_table, right_join_table)?;
                left_key_indexes.extend(left_arr);
                right_key_indexes.extend(right_arr);

                let (left_arr, right_arr) =
                    parse_join_eq_expression(right, left_join_table, right_join_table)?;
                left_key_indexes.extend(left_arr);
                right_key_indexes.extend(right_arr);

                Ok((left_key_indexes, right_key_indexes))
            }
            _ => Err(JoinError::UnsupportedJoinConstraintOperator(op.to_string())),
        },
        _ => Err(JoinError::UnsupportedJoinConstraint(expression.to_string())),
    }
}

fn parse_join_eq_expression(
    expr: &SqlExpr,
    left_join_table: &Schema,
    right_join_table: &Schema,
) -> Result<(Vec<usize>, Vec<usize>), JoinError> {
    let mut left_key_indexes = vec![];
    let mut right_key_indexes = vec![];
    let (left_keys, right_keys) = match expr.clone() {
        SqlExpr::Identifier(ident) => parse_identifier(&[ident], left_join_table, right_join_table),
        SqlExpr::CompoundIdentifier(ident) => {
            parse_identifier(&ident, left_join_table, right_join_table)
        }
        _ => {
            return Err(JoinError::UnsupportedJoinConstraint(
                expr.clone().to_string(),
            ))
        }
    }?;

    match (left_keys, right_keys) {
        (Some(left_key), None) => left_key_indexes.push(left_key),
        (None, Some(right_key)) => right_key_indexes.push(right_key),
        _ => return Err(JoinError::UnsupportedJoinConstraint("".to_string())),
    }

    Ok((left_key_indexes, right_key_indexes))
}

fn parse_identifier(
    ident: &[Ident],
    left_join_schema: &Schema,
    right_join_schema: &Schema,
) -> Result<(Option<usize>, Option<usize>), JoinError> {
    let left_idx = get_field_index(ident, left_join_schema)?;

    let right_idx = get_field_index(ident, right_join_schema)?;

    match (left_idx, right_idx) {
        (None, None) => Err(JoinError::InvalidFieldSpecified(
            ExpressionBuilder::fullname_from_ident(ident),
        )),
        (None, Some(idx)) => Ok((None, Some(idx))),
        (Some(idx), None) => Ok((Some(idx), None)),
        (Some(_), Some(_)) => Err(JoinError::InvalidJoinConstraint(
            ExpressionBuilder::fullname_from_ident(ident),
        )),
    }
}

pub fn get_field_index(ident: &[Ident], schema: &Schema) -> Result<Option<usize>, JoinError> {
    let tables_matches = |table_ident: &Ident, fd: &FieldDefinition| -> bool {
        match fd.source.clone() {
            dozer_types::types::SourceDefinition::Table {
                connection: _,
                name,
            } => name == table_ident.value,
            dozer_types::types::SourceDefinition::Alias { name } => name == table_ident.value,
            dozer_types::types::SourceDefinition::Dynamic => false,
        }
    };

    let field_index = match ident.len() {
        1 => {
            let field_index = schema
                .fields
                .iter()
                .enumerate()
                .find(|(_, f)| f.name == ident[0].value)
                .map(|(idx, fd)| (idx, fd.clone()));
            field_index
        }
        2 => {
            let table_name = ident.first().expect("table_name is expected");
            let field_name = ident.last().expect("field_name is expected");

            let index = schema
                .fields
                .iter()
                .enumerate()
                .find(|(_, f)| tables_matches(table_name, f) && f.name == field_name.value)
                .map(|(idx, fd)| (idx, fd.clone()));
            index
        }
        _ => {
            return Err(JoinError::NameSpaceTooLong(
                ident
                    .iter()
                    .map(|a| a.value.clone())
                    .collect::<Vec<String>>()
                    .join("."),
            ));
        }
    };
    field_index.map_or(Ok(None), |(i, _fd)| Ok(Some(i)))
}
