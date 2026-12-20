use dozer_core::channels::ProcessorChannelForwarder;
use dozer_core::epoch::Epoch;
use dozer_core::node::Processor;
use dozer_core::DEFAULT_PORT_HANDLE;
use dozer_types::errors::internal::BoxedError;
use dozer_types::types::{Lifetime, Operation, TableOperation};

use crate::errors::PipelineError;

use super::operator::{JoinAction, JoinBranch, JoinOperator};

#[derive(Debug)]
pub struct ProductProcessor {
    join_operator: JoinOperator,
}

impl ProductProcessor {
    pub fn new(_id: String, join_operator: JoinOperator) -> Self {
        Self { join_operator }
    }

    fn update_eviction_index(&mut self, lifetime: Lifetime) {
        self.join_operator.evict_index(&lifetime.reference);
    }
}

impl Processor for ProductProcessor {
    fn commit(&self, _epoch: &Epoch) -> Result<(), BoxedError> {
        Ok(())
    }

    fn process(
        &mut self,
        op: TableOperation,
        fw: &mut dyn ProcessorChannelForwarder,
    ) -> Result<(), BoxedError> {
        let from_branch = match op.port {
            0 => JoinBranch::Left,
            1 => JoinBranch::Right,
            _ => return Err(PipelineError::InvalidPortHandle(op.port).into()),
        };
        let records = match op.op {
            Operation::Delete { old } => {
                if let Some(lifetime) = old.get_lifetime() {
                    self.update_eviction_index(lifetime);
                }

                self.join_operator.delete(from_branch, &old, &old)
            }
            Operation::Insert { new } => {
                if let Some(lifetime) = new.get_lifetime() {
                    self.update_eviction_index(lifetime);
                }

                self.join_operator
                    .insert(from_branch, &new, &new)
                    .map_err(PipelineError::JoinError)?
            }
            Operation::Update { old, new } => {
                if let Some(lifetime) = old.get_lifetime() {
                    self.update_eviction_index(lifetime);
                }

                if self.join_operator.is_left_semi()
                    && from_branch == JoinBranch::Right
                    && old == new
                {
                    return Ok(());
                }
                let mut old_records = self.join_operator.delete(from_branch, &old, &old);

                let new_records = self
                    .join_operator
                    .insert(from_branch, &new, &new)
                    .map_err(PipelineError::JoinError)?;

                if self.join_operator.is_left_semi()
                    && from_branch == JoinBranch::Left
                    && !old_records.is_empty()
                    && !new_records.is_empty()
                {
                    fw.send(TableOperation {
                        id: op.id,
                        op: Operation::Update { old, new },
                        port: DEFAULT_PORT_HANDLE,
                    });
                    return Ok(());
                }
                old_records.extend(new_records);
                old_records
            }
            Operation::BatchInsert { new } => {
                for record in &new {
                    self.process(
                        TableOperation::without_id(
                            Operation::Insert {
                                new: record.clone(),
                            },
                            op.port,
                        ),
                        fw,
                    )?;
                }
                return Ok(());
            }
        };

        for (action, record) in records {
            match action {
                JoinAction::Insert => {
                    fw.send(TableOperation::without_id(
                        Operation::Insert { new: record },
                        DEFAULT_PORT_HANDLE,
                    ));
                }
                JoinAction::Delete => {
                    fw.send(TableOperation::without_id(
                        Operation::Delete { old: record },
                        DEFAULT_PORT_HANDLE,
                    ));
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use dozer_core::{event::EventHub, node::ProcessorFactory};
    use dozer_sql_expression::builder::NameOrAlias;
    use dozer_sql_expression::sqlparser::ast::{Expr, Ident, JoinOperator as SqlJoinOperator};
    use dozer_types::types::{Field, FieldDefinition, Record, Schema};

    use crate::product::join::{
        factory::{LEFT_JOIN_PORT, RIGHT_JOIN_PORT},
        operator::JoinType,
    };
    use crate::{product::join::factory::JoinProcessorFactory, tests::utils::get_select};

    use super::*;

    struct TestChannelForwarder {
        operations: Vec<TableOperation>,
    }

    impl ProcessorChannelForwarder for TestChannelForwarder {
        fn send(&mut self, op: TableOperation) {
            self.operations.push(op);
        }
    }

    fn create_schema(table_name: &'static str) -> Schema {
        let mut schema = Schema::new();
        schema
            .field(
                FieldDefinition {
                    name: "joinkey".into(),
                    typ: dozer_types::types::FieldType::UInt,
                    nullable: false,
                    source: dozer_types::types::SourceDefinition::Table {
                        connection: "test".into(),
                        name: table_name.into(),
                    },
                    description: None,
                },
                true,
            )
            .field(
                FieldDefinition {
                    name: "data".into(),
                    typ: dozer_types::types::FieldType::UInt,
                    nullable: false,
                    source: dozer_types::types::SourceDefinition::Table {
                        connection: "test".into(),
                        name: table_name.into(),
                    },
                    description: None,
                },
                false,
            );
        schema
    }

    enum JoinSide {
        Left,
        Right,
    }

    struct Executor {
        processor: Box<dyn Processor>,
        forwarder: TestChannelForwarder,
    }

    impl Executor {
        async fn new(kind: JoinType) -> Self {
            let left_schema = create_schema("left");
            let mut right_schema = create_schema("right");

            let stmt = get_select(
                "SELECT left.joinkey FROM left INNER JOIN right ON left.joinkey = right.joinkey",
            )
            .unwrap();
            let join = &stmt.from[0].joins[0];
            let join_op = join.join_operator.clone();
            let SqlJoinOperator::Inner(constraint) = join_op else {
                unreachable!()
            };
            let factory = match kind {
                JoinType::LeftSemi => {
                    right_schema.fields.truncate(1);
                    JoinProcessorFactory::in_subquery(
                        "test".into(),
                        Expr::Identifier(Ident::new("joinkey")),
                    )
                }
                _ => {
                    let join_op = match kind {
                        JoinType::LeftOuter => SqlJoinOperator::LeftOuter(constraint),
                        JoinType::RightOuter => SqlJoinOperator::RightOuter(constraint),
                        _ => SqlJoinOperator::Inner(constraint),
                    };
                    JoinProcessorFactory::new(
                        "test".into(),
                        Some(NameOrAlias("left".into(), None)),
                        Some(NameOrAlias("right".into(), None)),
                        join_op,
                        false,
                    )
                }
            };

            let schemas = [
                (LEFT_JOIN_PORT, left_schema),
                (RIGHT_JOIN_PORT, right_schema),
            ]
            .into_iter()
            .collect();
            if kind == JoinType::LeftSemi {
                assert_eq!(
                    factory
                        .get_output_schema(&DEFAULT_PORT_HANDLE, &schemas)
                        .await
                        .unwrap(),
                    create_schema("left")
                );
            }
            let processor = factory
                .build(schemas, HashMap::new(), EventHub::new(1))
                .await
                .unwrap();

            let forwarder = TestChannelForwarder { operations: vec![] };
            Executor {
                processor,
                forwarder,
            }
        }

        fn do_op(&mut self, operation: Operation, side: JoinSide) -> Vec<Operation> {
            let port = match side {
                JoinSide::Left => LEFT_JOIN_PORT,
                JoinSide::Right => RIGHT_JOIN_PORT,
            };
            self.processor
                .process(
                    TableOperation::without_id(operation, port),
                    &mut self.forwarder,
                )
                .unwrap();
            let output_ops = self.forwarder.operations.clone();
            self.forwarder.operations.clear();
            output_ops.into_iter().map(|op| op.op).collect()
        }

        fn insert(&mut self, side: JoinSide, values: &[Field]) -> (Record, Vec<Operation>) {
            let record = Record::new(values.to_vec());
            let op = Operation::Insert {
                new: record.clone(),
            };
            (record, self.do_op(op, side))
        }

        fn update(
            &mut self,
            side: JoinSide,
            old: Record,
            new: &[Field],
        ) -> (Record, Vec<Operation>) {
            let record = Record::new(new.to_vec());
            let op = Operation::Update {
                old,
                new: record.clone(),
            };
            (record, self.do_op(op, side))
        }

        fn delete(&mut self, side: JoinSide, old: Record) -> Vec<Operation> {
            let op = Operation::Delete { old };
            self.do_op(op, side)
        }
    }

    fn join_record(left: Record, right: Record) -> Record {
        let mut values = left.values;
        values.extend(right.values);
        Record::new(values)
    }

    #[tokio::test]
    async fn test_in_subquery_membership() {
        use JoinSide::{Left, Right};
        let mut exec = Executor::new(JoinType::LeftSemi).await;
        let (row, ops) = exec.insert(Left, &[Field::UInt(1), Field::UInt(10)]);
        assert!(ops.is_empty());
        let (key, ops) = exec.insert(Right, &[Field::UInt(1)]);
        assert_eq!(ops, [Operation::Insert { new: row.clone() }]);
        let (duplicate, ops) = exec.insert(Right, &[Field::UInt(1)]);
        assert!(ops.is_empty());
        assert!(exec.delete(Right, duplicate).is_empty());

        let (updated, ops) = exec.update(Left, row.clone(), &[Field::UInt(1), Field::UInt(11)]);
        assert_eq!(
            ops,
            [Operation::Update {
                old: row,
                new: updated.clone()
            }]
        );
        let (key, ops) = exec.update(Right, key, &[Field::UInt(2)]);
        assert_eq!(ops, [Operation::Delete { old: updated }]);
        let (row, ops) = exec.insert(Left, &[Field::UInt(2), Field::UInt(12)]);
        assert_eq!(ops, [Operation::Insert { new: row.clone() }]);
        let (outside, ops) = exec.update(Left, row.clone(), &[Field::UInt(3), Field::UInt(12)]);
        assert_eq!(ops, [Operation::Delete { old: row.clone() }]);
        let (_, ops) = exec.update(Left, outside, &row.values);
        assert_eq!(ops, [Operation::Insert { new: row.clone() }]);
        assert_eq!(exec.delete(Right, key), [Operation::Delete { old: row }]);
        assert!(exec.insert(Right, &[Field::Null]).1.is_empty());
        assert!(exec
            .insert(Left, &[Field::Null, Field::UInt(13)])
            .1
            .is_empty());
    }

    #[tokio::test]
    async fn test_in_subquery_requires_one_column() {
        let factory = JoinProcessorFactory::in_subquery(
            "test".into(),
            Expr::Identifier(Ident::new("joinkey")),
        );
        let schemas = HashMap::from([
            (LEFT_JOIN_PORT, create_schema("left")),
            (RIGHT_JOIN_PORT, create_schema("right")),
        ]);
        assert!(factory
            .get_output_schema(&DEFAULT_PORT_HANDLE, &schemas)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn test_inner_join() {
        let mut exec = Executor::new(JoinType::Inner).await;

        let (left_record, ops) = exec.insert(JoinSide::Left, &[Field::UInt(0), Field::UInt(1)]);
        assert_eq!(ops, &[]);

        let (right_record, ops) = exec.insert(JoinSide::Right, &[Field::UInt(0), Field::UInt(2)]);
        assert_eq!(
            ops,
            &[Operation::Insert {
                new: join_record(left_record.clone(), right_record.clone())
            }]
        );
        let (new_left_record, ops) = exec.update(
            JoinSide::Left,
            left_record.clone(),
            &[Field::UInt(0), Field::UInt(2)],
        );
        assert_eq!(
            ops,
            &[
                Operation::Delete {
                    old: join_record(left_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(new_left_record.clone(), right_record.clone())
                }
            ]
        );

        assert_eq!(
            exec.delete(JoinSide::Right, right_record.clone()),
            &[Operation::Delete {
                old: join_record(new_left_record.clone(), right_record.clone())
            },]
        );
    }

    #[tokio::test]
    async fn test_left_outer_join() {
        let mut exec = Executor::new(JoinType::LeftOuter).await;

        let null_record = Record::new(vec![Field::Null, Field::Null]);

        let (left_record, ops) = exec.insert(JoinSide::Left, &[Field::UInt(0), Field::UInt(1)]);
        assert_eq!(
            ops,
            &[Operation::Insert {
                new: join_record(left_record.clone(), null_record.clone())
            }]
        );

        let (right_record, ops) = exec.insert(JoinSide::Right, &[Field::UInt(0), Field::UInt(2)]);
        assert_eq!(
            ops,
            &[
                Operation::Delete {
                    old: join_record(left_record.clone(), null_record.clone()),
                },
                Operation::Insert {
                    new: join_record(left_record.clone(), right_record.clone())
                }
            ]
        );
        let (new_left_record, ops) = exec.update(
            JoinSide::Left,
            left_record.clone(),
            &[Field::UInt(0), Field::UInt(2)],
        );
        assert_eq!(
            ops,
            &[
                Operation::Delete {
                    old: join_record(left_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(new_left_record.clone(), right_record.clone())
                }
            ]
        );

        assert_eq!(
            exec.delete(JoinSide::Right, right_record.clone()),
            &[
                Operation::Delete {
                    old: join_record(new_left_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(new_left_record.clone(), null_record.clone(),)
                },
            ]
        );
        let (right_record, _) = exec.insert(JoinSide::Right, &[Field::UInt(0), Field::UInt(2)]);

        assert_eq!(
            exec.delete(JoinSide::Left, new_left_record.clone()),
            &[Operation::Delete {
                old: join_record(new_left_record.clone(), right_record.clone())
            },]
        );
    }

    #[tokio::test]
    async fn test_right_outer_join() {
        let mut exec = Executor::new(JoinType::RightOuter).await;

        let null_record = Record::new(vec![Field::Null, Field::Null]);

        let (left_record, ops) = exec.insert(JoinSide::Left, &[Field::UInt(0), Field::UInt(1)]);
        assert_eq!(ops, &[]);

        let (right_record, ops) = exec.insert(JoinSide::Right, &[Field::UInt(0), Field::UInt(2)]);
        assert_eq!(
            ops,
            &[Operation::Insert {
                new: join_record(left_record.clone(), right_record.clone())
            }]
        );
        let (new_left_record, ops) = exec.update(
            JoinSide::Left,
            left_record.clone(),
            &[Field::UInt(0), Field::UInt(2)],
        );
        assert_eq!(
            ops,
            &[
                Operation::Delete {
                    old: join_record(left_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(null_record.clone(), right_record.clone())
                },
                Operation::Delete {
                    old: join_record(null_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(new_left_record.clone(), right_record.clone())
                }
            ]
        );

        assert_eq!(
            exec.delete(JoinSide::Left, right_record.clone()),
            &[
                Operation::Delete {
                    old: join_record(new_left_record.clone(), right_record.clone())
                },
                Operation::Insert {
                    new: join_record(null_record.clone(), right_record.clone(),)
                },
            ]
        );
        let (new_left_record, _) = exec.insert(JoinSide::Left, &[Field::UInt(0), Field::UInt(2)]);

        assert_eq!(
            exec.delete(JoinSide::Right, new_left_record.clone()),
            &[Operation::Delete {
                old: join_record(new_left_record.clone(), right_record.clone())
            },]
        );
    }
}
