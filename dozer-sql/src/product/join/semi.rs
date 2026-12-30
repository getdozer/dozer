use super::factory::{get_field_index, LEFT_JOIN_PORT, RIGHT_JOIN_PORT};
use crate::errors::PipelineError;
use dozer_core::{
    channels::ProcessorChannelForwarder,
    epoch::Epoch,
    event::EventHub,
    node::{PortHandle, Processor, ProcessorFactory},
    DEFAULT_PORT_HANDLE,
};
use dozer_sql_expression::sqlparser::ast::{Expr, Ident};
use dozer_types::{
    errors::internal::BoxedError,
    tonic::async_trait,
    types::{Field, Operation, Record, Schema, TableOperation},
};
use std::collections::HashMap;

#[derive(Debug)]
pub(crate) struct SemiJoinFactory {
    id: String,
    column: Vec<Ident>,
}

impl SemiJoinFactory {
    pub fn new(id: String, expr: Expr) -> Result<Self, PipelineError> {
        let column = match expr {
            Expr::Identifier(id) => vec![id],
            Expr::CompoundIdentifier(ids) => ids,
            Expr::Nested(expr) => return Self::new(id, *expr),
            _ => {
                return Err(PipelineError::InvalidQuery(
                    "IN subquery requires an outer column".into(),
                ))
            }
        };
        Ok(Self { id, column })
    }

    fn key_index(&self, inputs: &HashMap<PortHandle, Schema>) -> Result<usize, PipelineError> {
        let schema = |port| {
            inputs
                .get(&port)
                .ok_or(PipelineError::InvalidPortHandle(port))
        };
        let left = schema(LEFT_JOIN_PORT)?;
        let right = schema(RIGHT_JOIN_PORT)?;
        let [key] = right.fields.as_slice() else {
            return Err(PipelineError::InvalidQuery(
                "IN subquery must return one column".into(),
            ));
        };
        if let [id] = self.column.as_slice() {
            if left.fields.iter().filter(|f| f.name == id.value).count() > 1 {
                return Err(PipelineError::InvalidQuery(format!(
                    "Ambiguous IN column: {id}"
                )));
            }
        }
        let index = get_field_index(&self.column, left)?.ok_or_else(|| {
            PipelineError::InvalidQuery(format!("Unknown IN column: {:?}", self.column))
        })?;
        if left.fields[index].typ != key.typ {
            return Err(PipelineError::InvalidQuery(
                "IN columns must have the same type".into(),
            ));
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
        _: &PortHandle,
        inputs: &HashMap<PortHandle, Schema>,
    ) -> Result<Schema, BoxedError> {
        self.key_index(inputs)?;
        Ok(inputs[&LEFT_JOIN_PORT].clone())
    }
    async fn build(
        &self,
        inputs: HashMap<PortHandle, Schema>,
        _: HashMap<PortHandle, Schema>,
        _: EventHub,
    ) -> Result<Box<dyn Processor>, BoxedError> {
        Ok(Box::new(SemiJoin {
            index: self.key_index(&inputs)?,
            ..Default::default()
        }))
    }
}

/// A key becomes visible on its first inner match and invisible on its last
/// removal. Preserve the multiplicity of the outer relation in both directions.
#[derive(Debug, Default)]
struct SemiJoin {
    index: usize,
    outer: HashMap<Field, HashMap<Record, usize>>,
    inner: HashMap<Field, usize>,
}

impl SemiJoin {
    fn change_outer(&mut self, row: &Record, insert: bool) -> bool {
        let key = &row.values[self.index];
        if key == &Field::Null {
            return false;
        }
        if insert {
            *self
                .outer
                .entry(key.clone())
                .or_default()
                .entry(row.clone())
                .or_default() += 1;
        } else {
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
        }
        self.inner.contains_key(key)
    }

    fn change_inner(&mut self, row: Record, insert: bool, emit: &mut impl FnMut(Operation)) {
        let key = &row.values[0];
        // UNKNOWN and FALSE both fail a positive WHERE predicate.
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
            for (record, &count) in rows {
                for _ in 0..count {
                    emit(if insert {
                        Operation::Insert {
                            new: record.clone(),
                        }
                    } else {
                        Operation::Delete {
                            old: record.clone(),
                        }
                    });
                }
            }
        }
    }
}

impl Processor for SemiJoin {
    fn commit(&self, _: &Epoch) -> Result<(), BoxedError> {
        Ok(())
    }

    fn process(
        &mut self,
        input: TableOperation,
        fw: &mut dyn ProcessorChannelForwarder,
    ) -> Result<(), BoxedError> {
        use Operation::*;
        let mut emit = |op| {
            fw.send(TableOperation {
                id: input.id,
                port: DEFAULT_PORT_HANDLE,
                op,
            })
        };
        match input.port {
            LEFT_JOIN_PORT => match input.op {
                Insert { new } => {
                    if self.change_outer(&new, true) {
                        emit(Insert { new });
                    }
                }
                Delete { old } => {
                    if self.change_outer(&old, false) {
                        emit(Delete { old });
                    }
                }
                Update { old, new } => {
                    let before = self.change_outer(&old, false);
                    let after = self.change_outer(&new, true);
                    match (before, after) {
                        (true, true) => emit(Update { old, new }),
                        (true, false) => emit(Delete { old }),
                        (false, true) => emit(Insert { new }),
                        _ => {}
                    }
                }
                BatchInsert { mut new } => {
                    new.retain(|row| self.change_outer(row, true));
                    if !new.is_empty() {
                        emit(BatchInsert { new });
                    }
                }
            },
            RIGHT_JOIN_PORT => match input.op {
                Insert { new } => self.change_inner(new, true, &mut emit),
                Delete { old } => self.change_inner(old, false, &mut emit),
                Update { old, new } => {
                    if old.values != new.values {
                        self.change_inner(old, false, &mut emit);
                        self.change_inner(new, true, &mut emit);
                    }
                }
                BatchInsert { new } => {
                    for row in new {
                        self.change_inner(row, true, &mut emit);
                    }
                }
            },
            port => return Err(PipelineError::InvalidPortHandle(port).into()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dozer_types::types::{FieldDefinition, FieldType, Operation::*, SourceDefinition};
    use proptest::prelude::*;

    #[derive(Default)]
    struct Capture(Vec<Operation>);
    impl ProcessorChannelForwarder for Capture {
        fn send(&mut self, message: TableOperation) {
            assert_eq!(message.port, DEFAULT_PORT_HANDLE);
            assert_eq!(message.id, Some(Default::default()));
            self.0.push(message.op);
        }
    }

    fn send(join: &mut SemiJoin, port: PortHandle, op: Operation) -> Vec<Operation> {
        let mut out = Capture::default();
        join.process(
            TableOperation {
                op,
                port,
                id: Some(Default::default()),
            },
            &mut out,
        )
        .unwrap();
        out.0
    }

    fn row(key: u8) -> Record {
        Record::new(vec![if key == 0 {
            Field::Null
        } else {
            Field::Int(key.into())
        }])
    }

    #[test]
    fn only_first_and_last_match_change_visibility() {
        let mut join = SemiJoin::default();
        let outer = |key| {
            Record::new(vec![
                row(key).values[0].clone(),
                Field::String("outer only".into()),
            ])
        };
        let batch = BatchInsert {
            new: vec![outer(1), outer(1), outer(0)],
        };
        assert!(send(&mut join, LEFT_JOIN_PORT, batch).is_empty());
        assert_eq!(
            send(
                &mut join,
                RIGHT_JOIN_PORT,
                BatchInsert {
                    new: vec![row(0), row(1), row(1)]
                }
            ),
            vec![Insert { new: outer(1) }; 2]
        );
        assert!(send(
            &mut join,
            RIGHT_JOIN_PORT,
            Update {
                old: row(1),
                new: row(2)
            }
        )
        .is_empty());
        let update = Update {
            old: outer(1),
            new: outer(2),
        };
        assert_eq!(
            send(&mut join, LEFT_JOIN_PORT, update.clone()),
            vec![update]
        );
        assert_eq!(
            send(&mut join, RIGHT_JOIN_PORT, Delete { old: row(1) }),
            vec![Delete { old: outer(1) }]
        );
        assert_eq!(
            send(&mut join, LEFT_JOIN_PORT, Delete { old: outer(2) }),
            vec![Delete { old: outer(2) }]
        );
        send(&mut join, LEFT_JOIN_PORT, Delete { old: outer(1) });
        send(&mut join, RIGHT_JOIN_PORT, Delete { old: row(2) });
        assert!(join.inner.is_empty() && join.outer.is_empty());
    }

    fn apply(rows: &mut Vec<Record>, op: Operation) {
        match op {
            Insert { new } => rows.push(new),
            BatchInsert { new } => rows.extend(new),
            Delete { old } => {
                rows.swap_remove(rows.iter().position(|r| r == &old).unwrap());
            }
            Update { old, new } => {
                apply(rows, Delete { old });
                rows.push(new);
            }
        }
    }

    proptest! {
        #[test]
        fn streaming_result_matches_recomputed_membership(
            events in prop::collection::vec((any::<bool>(),0..4u8,any::<usize>(),0..5u8),1..80)
        ) {
            let mut join = SemiJoin::default();
            let (mut left, mut right, mut result) = (Vec::<Record>::new(), Vec::<Record>::new(), Vec::new());
            for (inner, action, index, key) in events {
                let (port, rows) = if inner { (RIGHT_JOIN_PORT, &mut right) } else { (LEFT_JOIN_PORT, &mut left) };
                let new = row(key);
                let old = || rows[index % rows.len()].clone();
                let input = match action {
                    0 if !rows.is_empty() => Delete { old: old() },
                    1 if !rows.is_empty() => Update { old: old(), new },
                    2 => BatchInsert { new: vec![new.clone(),new] },
                    _ => Insert { new },
                };
                apply(rows, input.clone());
                for change in send(&mut join, port, input) { apply(&mut result, change); }
                for k in 0..5 {
                    let r = row(k);
                    let count = |rows: &[Record]| rows.iter().filter(|x| **x == r).count();
                    let expected = if k != 0 && right.contains(&r) { count(&left) } else { 0 };
                    prop_assert_eq!(count(&result), expected);
                }
            }
        }
    }

    #[test]
    fn validates_inner_width_and_key_type() {
        let factory =
            SemiJoinFactory::new("test".into(), Expr::Identifier(Ident::new("k"))).unwrap();
        let mut schema = Schema::default();
        schema.field(
            FieldDefinition::new("k".into(), FieldType::Int, true, SourceDefinition::Dynamic),
            false,
        );
        let mut inputs = HashMap::from([
            (LEFT_JOIN_PORT, schema.clone()),
            (RIGHT_JOIN_PORT, schema.clone()),
        ]);
        assert_eq!(factory.key_index(&inputs).unwrap(), 0);
        schema.fields[0].typ = FieldType::String;
        inputs.insert(RIGHT_JOIN_PORT, schema.clone());
        assert!(factory.key_index(&inputs).is_err());
        schema.fields[0].typ = FieldType::Int;
        schema.fields.push(schema.fields[0].clone());
        inputs.insert(RIGHT_JOIN_PORT, schema);
        assert!(factory.key_index(&inputs).is_err());
    }
}
