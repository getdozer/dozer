use std::collections::HashMap;

use crate::errors::PipelineError;
use crate::errors::SetError;

use dozer_core::event::EventHub;
use dozer_core::{
    node::{PortHandle, Processor, ProcessorFactory},
    DEFAULT_PORT_HANDLE,
};
use dozer_sql_expression::sqlparser::ast::{SetOperator, SetQuantifier};
use dozer_types::errors::internal::BoxedError;
use dozer_types::tonic::async_trait;
use dozer_types::types::{FieldDefinition, Schema, SourceDefinition};

use super::operator::SetOperation;
use super::set_processor::SetProcessor;

#[derive(Debug)]
pub struct SetProcessorFactory {
    id: String,
    set_quantifier: SetQuantifier,
    enable_probabilistic_optimizations: bool,
    unary: bool,
}

impl SetProcessorFactory {
    /// Creates a new [`FromProcessorFactory`].
    pub fn new(
        id: String,
        set_quantifier: SetQuantifier,
        enable_probabilistic_optimizations: bool,
    ) -> Self {
        Self {
            id,
            set_quantifier,
            enable_probabilistic_optimizations,
            unary: false,
        }
    }

    /// Exact membership counts for a single projected subquery stream.
    pub fn distinct_membership(id: String) -> Self {
        Self {
            id,
            set_quantifier: SetQuantifier::None,
            enable_probabilistic_optimizations: false,
            unary: true,
        }
    }
}

#[async_trait]
impl ProcessorFactory for SetProcessorFactory {
    fn id(&self) -> String {
        self.id.clone()
    }

    fn type_name(&self) -> String {
        "Set".to_string()
    }
    fn get_input_ports(&self) -> Vec<PortHandle> {
        if self.unary {
            vec![DEFAULT_PORT_HANDLE]
        } else {
            vec![0, 1]
        }
    }

    fn get_output_ports(&self) -> Vec<PortHandle> {
        vec![DEFAULT_PORT_HANDLE]
    }

    async fn get_output_schema(
        &self,
        _output_port: &PortHandle,
        input_schemas: &HashMap<PortHandle, Schema>,
    ) -> Result<Schema, BoxedError> {
        if self.unary {
            return input_schemas
                .get(&DEFAULT_PORT_HANDLE)
                .cloned()
                .ok_or_else(|| PipelineError::InvalidPortHandle(DEFAULT_PORT_HANDLE).into());
        }
        let output_columns = validate_set_operation_input_schemas(input_schemas)?;

        let output_schema = Schema {
            fields: output_columns,
            primary_index: input_schemas[&0].primary_index.clone(),
        };

        Ok(output_schema)
    }

    async fn build(
        &self,
        _input_schemas: HashMap<PortHandle, Schema>,
        _output_schemas: HashMap<PortHandle, Schema>,
        _event_hub: EventHub,
    ) -> Result<Box<dyn Processor>, BoxedError> {
        Ok(Box::new(SetProcessor::new(
            self.id.clone(),
            SetOperation {
                op: SetOperator::Union,
                quantifier: self.set_quantifier,
            },
            self.enable_probabilistic_optimizations,
        )?))
    }
}

#[cfg(test)]
mod membership_tests {
    use super::*;

    #[tokio::test]
    async fn unary_membership_preserves_schema_and_requires_its_input() {
        let factory = SetProcessorFactory::distinct_membership("membership".to_string());
        assert_eq!(factory.get_input_ports(), vec![DEFAULT_PORT_HANDLE]);
        assert!(!factory.enable_probabilistic_optimizations);
        let schema = Schema::default();
        let inputs = HashMap::from([(DEFAULT_PORT_HANDLE, schema.clone())]);
        assert_eq!(
            factory
                .get_output_schema(&DEFAULT_PORT_HANDLE, &inputs)
                .await
                .unwrap(),
            schema
        );
        assert!(factory
            .get_output_schema(&DEFAULT_PORT_HANDLE, &HashMap::new())
            .await
            .is_err());
    }
}

fn validate_set_operation_input_schemas(
    input_schemas: &HashMap<PortHandle, Schema>,
) -> Result<Vec<FieldDefinition>, PipelineError> {
    let mut left_columns = input_schemas[&0].fields.clone();
    let mut right_columns = input_schemas[&0].fields.clone();

    left_columns.sort();
    right_columns.sort();

    let mut output_fields = Vec::new();
    for (left, right) in left_columns.iter().zip(right_columns.iter()) {
        if !is_similar_fields(left, right) {
            return Err(PipelineError::SetError(SetError::InvalidInputSchemas));
        }
        output_fields.push(FieldDefinition::new(
            left.name.clone(),
            left.typ,
            left.nullable,
            SourceDefinition::Dynamic,
        ));
    }
    Ok(output_fields)
}

fn is_similar_fields(left: &FieldDefinition, right: &FieldDefinition) -> bool {
    left.name == right.name && left.typ == right.typ && left.nullable == right.nullable
}
