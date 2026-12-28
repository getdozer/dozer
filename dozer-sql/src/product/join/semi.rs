use std::{collections::HashMap, sync::Arc};

use dozer_core::{
    channels::ProcessorChannelForwarder,
    epoch::Epoch,
    event::EventHub,
    node::{PortHandle, Processor, ProcessorFactory},
    DEFAULT_PORT_HANDLE,
};
use dozer_sql_expression::{
    builder::ExpressionBuilder, execution::Expression, sqlparser::ast::Expr,
};
use dozer_types::{
    errors::internal::BoxedError,
    tonic::async_trait,
    types::{Field, Operation, Record, Schema, TableOperation},
};
use tokio::runtime::Runtime;

use super::factory::{LEFT_JOIN_PORT, RIGHT_JOIN_PORT};
use crate::errors::PipelineError;

#[derive(Debug)]
pub(crate) struct SemiJoinFactory {
    id: String,
    column: Expr,
    runtime: Arc<Runtime>,
}

impl SemiJoinFactory {
    pub(crate) fn new(id: String, column: Expr, runtime: Arc<Runtime>) -> Self {
        Self {
            id,
            column,
            runtime,
        }
    }

    async fn key_index(&self, inputs: &HashMap<PortHandle, Schema>) -> Result<usize, BoxedError> {
        let outer = inputs
            .get(&LEFT_JOIN_PORT)
            .ok_or(PipelineError::InvalidPortHandle(LEFT_JOIN_PORT))?;
        let inner = inputs
            .get(&RIGHT_JOIN_PORT)
            .ok_or(PipelineError::InvalidPortHandle(RIGHT_JOIN_PORT))?;
        let [key] = inner.fields.as_slice() else {
            return Err(PipelineError::InvalidQuery(
                "IN subquery must return exactly one column".into(),
            )
            .into());
        };
        let expr = ExpressionBuilder::new(outer.fields.len(), self.runtime.clone())
            .build(false, &self.column, outer, &[])
            .await?;
        let Expression::Column { index } = expr else {
            return Err(
                PipelineError::InvalidQuery("IN subquery requires an outer column".into()).into(),
            );
        };
        if outer.fields[index].typ != key.typ {
            return Err(
                PipelineError::InvalidQuery("IN columns must have the same type".into()).into(),
            );
        }
        Ok(index)
    }
}

#[async_trait]
impl ProcessorFactory for SemiJoinFactory {
    fn id(&self) -> String {
        self.id.clone()
    }

    fn type_name(&self) -> String {
        "SemiJoin".into()
    }

    fn get_input_ports(&self) -> Vec<PortHandle> {
        vec![LEFT_JOIN_PORT, RIGHT_JOIN_PORT]
    }

    fn get_output_ports(&self) -> Vec<PortHandle> {
        vec![DEFAULT_PORT_HANDLE]
    }

    async fn get_output_schema(
        &self,
        _port: &PortHandle,
        inputs: &HashMap<PortHandle, Schema>,
    ) -> Result<Schema, BoxedError> {
        self.key_index(inputs).await?;
        Ok(inputs[&LEFT_JOIN_PORT].clone())
    }

    async fn build(
        &self,
        inputs: HashMap<PortHandle, Schema>,
        _outputs: HashMap<PortHandle, Schema>,
        _event_hub: EventHub,
    ) -> Result<Box<dyn Processor>, BoxedError> {
        Ok(Box::new(SemiJoin::new(self.key_index(&inputs).await?)))
    }
}

/// A positive WHERE IN predicate retains each matching outer row exactly as
/// many times as it occurs, regardless of the number of inner matches.
#[derive(Debug)]
struct SemiJoin {
    index: usize,
    outer: HashMap<Field, HashMap<Record, usize>>,
    inner: HashMap<Field, usize>,
}

impl SemiJoin {
    fn new(index: usize) -> Self {
        Self {
            index,
            outer: HashMap::new(),
            inner: HashMap::new(),
        }
    }

    // Only TRUE passes WHERE. NULL keys never contribute on either side.
    fn insert_outer(&mut self, row: &Record) -> bool {
        let key = &row.values[self.index];
        if key == &Field::Null {
            return false;
        }
        let rows = self.outer.entry(key.clone()).or_default();
        *rows.entry(row.clone()).or_default() += 1;
        self.inner.contains_key(key)
    }

    fn delete_outer(&mut self, row: &Record) -> bool {
        let key = &row.values[self.index];
        let Some(rows) = self.outer.get_mut(key) else {
            return false;
        };
        let Some(count) = rows.get_mut(row) else {
            return false;
        };
        *count -= 1;
        if *count == 0 {
            rows.remove(row);
        }
        if rows.is_empty() {
            self.outer.remove(key);
        }
        self.inner.contains_key(key)
    }

    fn process_outer(&mut self, op: Operation) -> Option<Operation> {
        use Operation::*;
        match op {
            Insert { new } => self.insert_outer(&new).then_some(Insert { new }),
            Delete { old } => self.delete_outer(&old).then_some(Delete { old }),
            Update { old, new } => match (self.delete_outer(&old), self.insert_outer(&new)) {
                (true, true) => Some(Update { old, new }),
                (true, false) => Some(Delete { old }),
                (false, true) => Some(Insert { new }),
                (false, false) => None,
            },
            BatchInsert { mut new } => {
                new.retain(|row| self.insert_outer(row));
                (!new.is_empty()).then_some(BatchInsert { new })
            }
        }
    }

    // Only crossing zero changes membership. Visit just the rows for that
    // key and forward them incrementally, without buffering a second copy.
    fn change_inner(&mut self, key: &Field, insert: bool, emit: &mut impl FnMut(Operation)) {
        if key == &Field::Null {
            return;
        }
        if insert {
            let count = self.inner.entry(key.clone()).or_default();
            *count += 1;
            if *count > 1 {
                return;
            }
        } else {
            let Some(count) = self.inner.get_mut(key) else {
                return;
            };
            *count -= 1;
            if *count > 0 {
                return;
            }
            self.inner.remove(key);
        }

        if let Some(rows) = self.outer.get(key) {
            for (row, count) in rows {
                for _ in 0..*count {
                    emit(if insert {
                        Operation::Insert { new: row.clone() }
                    } else {
                        Operation::Delete { old: row.clone() }
                    });
                }
            }
        }
    }
}

impl Processor for SemiJoin {
    fn commit(&self, _epoch: &Epoch) -> Result<(), BoxedError> {
        Ok(())
    }

    fn process(
        &mut self,
        op: TableOperation,
        fw: &mut dyn ProcessorChannelForwarder,
    ) -> Result<(), BoxedError> {
        let mut emit = |event| {
            fw.send(TableOperation {
                id: op.id,
                port: DEFAULT_PORT_HANDLE,
                op: event,
            })
        };
        match op.port {
            LEFT_JOIN_PORT => {
                if let Some(event) = self.process_outer(op.op) {
                    emit(event);
                }
            }
            RIGHT_JOIN_PORT => match op.op {
                Operation::Insert { new } => self.change_inner(&new.values[0], true, &mut emit),
                Operation::Delete { old } => self.change_inner(&old.values[0], false, &mut emit),
                Operation::Update { old, new } => {
                    if old.values[0] != new.values[0] {
                        self.change_inner(&old.values[0], false, &mut emit);
                        self.change_inner(&new.values[0], true, &mut emit);
                    }
                }
                Operation::BatchInsert { new } => {
                    for row in new {
                        self.change_inner(&row.values[0], true, &mut emit);
                    }
                }
            },
            port => return Err(PipelineError::InvalidPortHandle(port).into()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
