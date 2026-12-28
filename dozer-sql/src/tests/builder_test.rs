use dozer_core::app::{App, AppPipeline};
use dozer_core::appsource::{AppSourceManager, AppSourceMappings};
use dozer_core::epoch::Epoch;
use dozer_core::event::EventHub;
use dozer_core::executor::DagExecutor;
use dozer_core::node::{
    OutputPortDef, OutputPortType, PortHandle, Sink, SinkFactory, Source, SourceFactory,
};
use dozer_core::DEFAULT_PORT_HANDLE;
use dozer_types::chrono::DateTime;
use dozer_types::errors::internal::BoxedError;
use dozer_types::log::debug;
use dozer_types::models::ingestion_types::IngestionMessage;
use dozer_types::node::OpIdentifier;
use dozer_types::ordered_float::OrderedFloat;
use dozer_types::tonic::async_trait;
use dozer_types::types::{
    Field, FieldDefinition, FieldType, Operation, Record, Schema, SourceDefinition, TableOperation,
};
use tokio::sync::mpsc::Sender;

use std::collections::HashMap;
use std::future::pending;
use std::sync::{Arc, Mutex};

use crate::builder::statement_to_pipeline;
use crate::tests::utils::create_test_runtime;

/// Test Source
#[derive(Debug)]
pub struct TestSourceFactory {
    output_ports: Vec<PortHandle>,
    named_tables: bool,
    operations: Option<Vec<(PortHandle, Operation)>>,
    output_barrier: Option<Arc<tokio::sync::Notify>>,
}

impl TestSourceFactory {
    pub fn new(output_ports: Vec<PortHandle>) -> Self {
        Self {
            output_ports,
            named_tables: false,
            operations: None,
            output_barrier: None,
        }
    }
}

impl SourceFactory for TestSourceFactory {
    fn get_output_ports(&self) -> Vec<OutputPortDef> {
        self.output_ports
            .iter()
            .map(|e| OutputPortDef::new(*e, OutputPortType::Stateless))
            .collect()
    }

    fn get_output_schema(&self, port: &PortHandle) -> Result<Schema, BoxedError> {
        let source = if self.named_tables {
            SourceDefinition::Table {
                connection: "mem".to_string(),
                name: if *port == 1 { "allowed" } else { "users" }.to_string(),
            }
        } else {
            SourceDefinition::Dynamic
        };
        Ok(Schema::default()
            .field(
                FieldDefinition::new(
                    String::from("CustomerID"),
                    FieldType::Int,
                    self.named_tables,
                    source.clone(),
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("Country"),
                    FieldType::String,
                    false,
                    source.clone(),
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("Spending"),
                    FieldType::Float,
                    false,
                    source.clone(),
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("timestamp"),
                    FieldType::Timestamp,
                    false,
                    source.clone(),
                ),
                false,
            )
            .clone())
    }

    fn get_output_port_name(&self, port: &PortHandle) -> String {
        format!("port_{}", port)
    }

    fn build(
        &self,
        _output_schemas: HashMap<PortHandle, Schema>,
        _event_hub: EventHub,
        _state: Option<Vec<u8>>,
    ) -> Result<Box<dyn Source>, BoxedError> {
        Ok(Box::new(TestSource {
            operations: self.operations.clone(),
            output_barrier: self.output_barrier.clone(),
        }))
    }
}

#[derive(Debug)]
pub struct TestSource {
    operations: Option<Vec<(PortHandle, Operation)>>,
    output_barrier: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait]
impl Source for TestSource {
    async fn serialize_state(&self) -> Result<Vec<u8>, BoxedError> {
        Ok(vec![])
    }

    async fn start(
        &mut self,
        sender: Sender<(PortHandle, IngestionMessage)>,
        _last_checkpoint: Option<OpIdentifier>,
    ) -> Result<(), BoxedError> {
        if let Some(operations) = self.operations.take() {
            for (port, op) in operations {
                let wait = port == DEFAULT_PORT_HANDLE && matches!(&op, Operation::Insert { .. });
                sender
                    .send((
                        port,
                        IngestionMessage::OperationEvent {
                            table_index: port as usize,
                            op,
                            id: None,
                        },
                    ))
                    .await?;
                if wait {
                    if let Some(barrier) = self.output_barrier.take() {
                        tokio::time::timeout(std::time::Duration::from_secs(5), barrier.notified())
                            .await?;
                    }
                }
            }
            return Ok(());
        }
        for _ in 0..10 {
            sender
                .send((
                    DEFAULT_PORT_HANDLE,
                    IngestionMessage::OperationEvent {
                        table_index: 0,
                        op: Operation::Insert {
                            new: Record::new(vec![
                                Field::Int(0),
                                Field::String("Italy".to_string()),
                                Field::Float(OrderedFloat(5.5)),
                                Field::Timestamp(
                                    DateTime::parse_from_rfc3339("2020-01-01T00:13:00Z").unwrap(),
                                ),
                            ]),
                        },
                        id: None,
                    },
                ))
                .await
                .unwrap();
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct TestSinkFactory {
    input_ports: Vec<PortHandle>,
    captured: Option<Arc<Mutex<Vec<Operation>>>>,
    output_barrier: Option<Arc<tokio::sync::Notify>>,
}

impl TestSinkFactory {
    pub fn new(input_ports: Vec<PortHandle>) -> Self {
        Self {
            input_ports,
            captured: None,
            output_barrier: None,
        }
    }
}

#[async_trait]
impl SinkFactory for TestSinkFactory {
    fn get_input_ports(&self) -> Vec<PortHandle> {
        self.input_ports.clone()
    }

    fn get_input_port_name(&self, _port: &PortHandle) -> String {
        "test".to_string()
    }

    async fn build(
        &self,
        _input_schemas: HashMap<PortHandle, Schema>,
        _event_hub: EventHub,
    ) -> Result<Box<dyn Sink>, BoxedError> {
        Ok(Box::new(TestSink {
            captured: self.captured.clone(),
            output_barrier: self.output_barrier.clone(),
        }))
    }

    fn prepare(&self, _input_schemas: HashMap<PortHandle, Schema>) -> Result<(), BoxedError> {
        Ok(())
    }

    fn type_name(&self) -> String {
        "test".to_string()
    }
}

#[derive(Debug)]
pub struct TestSink {
    captured: Option<Arc<Mutex<Vec<Operation>>>>,
    output_barrier: Option<Arc<tokio::sync::Notify>>,
}

impl Sink for TestSink {
    fn process(&mut self, op: TableOperation) -> Result<(), BoxedError> {
        if let Some(captured) = &self.captured {
            captured.lock().unwrap().push(op.op);
            if let Some(barrier) = &self.output_barrier {
                barrier.notify_one();
            }
            return Ok(());
        }
        println!("Sink: {:?}", op);
        Ok(())
    }

    fn commit(&mut self, _epoch_details: &Epoch) -> Result<(), BoxedError> {
        Ok(())
    }

    fn on_source_snapshotting_started(
        &mut self,
        _connection_name: String,
    ) -> Result<(), BoxedError> {
        Ok(())
    }

    fn on_source_snapshotting_done(
        &mut self,
        _connection_name: String,
        _id: Option<OpIdentifier>,
    ) -> Result<(), BoxedError> {
        Ok(())
    }

    fn set_source_state(&mut self, _source_state: &[u8]) -> Result<(), BoxedError> {
        Ok(())
    }

    fn get_source_state(&mut self) -> Result<Option<Vec<u8>>, BoxedError> {
        Ok(None)
    }

    fn get_latest_op_id(&mut self) -> Result<Option<OpIdentifier>, BoxedError> {
        Ok(None)
    }
}

#[test]
fn test_pipeline_builder() {
    let mut pipeline = AppPipeline::new_with_default_flags();
    let runtime = create_test_runtime();
    let context = statement_to_pipeline(
        "SELECT t.Spending  \
        FROM TTL(TUMBLE(users, timestamp, '5 MINUTES'), timestamp, '1 MINUTE') t JOIN users u on t.CustomerID=u.CustomerID \
         WHERE t.Spending >= 1",
        &mut pipeline,
        Some("results".to_string()),
        vec![],
        runtime.clone()
    )
    .unwrap();

    let table_info = context.output_tables_map.get("results").unwrap();

    let mut asm = AppSourceManager::new();
    asm.add(
        Box::new(TestSourceFactory::new(vec![DEFAULT_PORT_HANDLE])),
        AppSourceMappings::new(
            "mem".to_string(),
            vec![("users".to_string(), DEFAULT_PORT_HANDLE)]
                .into_iter()
                .collect(),
        ),
    )
    .unwrap();

    pipeline.add_sink(
        Box::new(TestSinkFactory::new(vec![DEFAULT_PORT_HANDLE])),
        "sink".to_string(),
    );
    pipeline.connect_nodes(
        table_info.node.clone(),
        table_info.port,
        "sink".to_string(),
        DEFAULT_PORT_HANDLE,
    );

    let mut app = App::new(asm);
    app.add_pipeline(pipeline);

    let dag = app.into_dag().unwrap();

    let now = std::time::Instant::now();

    let runtime_clone = runtime.clone();
    let handle = runtime.block_on(async move {
        DagExecutor::new(dag, Default::default())
            .await
            .unwrap()
            .start(pending::<()>(), Default::default(), runtime_clone)
            .await
            .unwrap()
    });
    handle.join().unwrap();

    let elapsed = now.elapsed();
    debug!("Elapsed: {:.2?}", elapsed);
}

#[test]
fn test_in_subquery_builds_executable_dag() {
    let runtime = create_test_runtime();
    let mut pipeline = AppPipeline::new_with_default_flags();
    let context = statement_to_pipeline(
        "SELECT users.CustomerID FROM users WHERE users.CustomerID IN (SELECT allowed.CustomerID FROM allowed)",
        &mut pipeline,
        Some("results".to_string()),
        vec![],
        runtime.clone(),
    ).unwrap();
    let output = context.output_tables_map.get("results").unwrap();
    let mut sources = AppSourceManager::new();
    let mut source = TestSourceFactory::new(vec![DEFAULT_PORT_HANDLE, 1]);
    source.named_tables = true;
    sources
        .add(
            Box::new(source),
            AppSourceMappings::new(
                "mem".to_string(),
                vec![
                    ("users".to_string(), DEFAULT_PORT_HANDLE),
                    ("allowed".to_string(), 1),
                ]
                .into_iter()
                .collect(),
            ),
        )
        .unwrap();
    pipeline.add_sink(
        Box::new(TestSinkFactory::new(vec![DEFAULT_PORT_HANDLE])),
        "sink".to_string(),
    );
    pipeline.connect_nodes(
        output.node.clone(),
        output.port,
        "sink".to_string(),
        DEFAULT_PORT_HANDLE,
    );
    let mut app = App::new(sources);
    app.add_pipeline(pipeline);
    let dag = app.into_dag().unwrap();
    let result = runtime.block_on(DagExecutor::new(dag, Default::default()));
    assert!(
        result.is_ok(),
        "IN subquery DAG must prepare successfully: {:?}",
        result.err()
    );
}

fn execute_membership_events(operations: Vec<(PortHandle, Operation)>) -> Vec<Operation> {
    execute_membership_query(
        "SELECT users.CustomerID FROM users WHERE users.CustomerID IN (SELECT allowed.CustomerID FROM allowed)",
        operations,
    )
}

fn execute_membership_query(sql: &str, operations: Vec<(PortHandle, Operation)>) -> Vec<Operation> {
    if std::env::var_os("DOZER_MEMBERSHIP_DEMO").is_some() {
        eprintln!("QUERY: {sql}");
        for (port, operation) in &operations {
            eprintln!("INPUT port={port}: {operation:?}");
        }
    }
    let runtime = create_test_runtime();
    let mut pipeline = AppPipeline::new_with_default_flags();
    let context = statement_to_pipeline(
        sql,
        &mut pipeline,
        Some("results".to_string()),
        vec![],
        runtime.clone(),
    )
    .unwrap();
    let output = context.output_tables_map.get("results").unwrap();
    let mut sources = AppSourceManager::new();
    let mut source = TestSourceFactory::new(vec![DEFAULT_PORT_HANDLE, 1]);
    source.named_tables = true;
    source.operations = Some(operations);
    let barrier = source
        .operations
        .as_ref()
        .unwrap()
        .iter()
        .any(|(_, op)| matches!(op, Operation::Delete { .. }))
        .then(|| Arc::new(tokio::sync::Notify::new()));
    source.output_barrier = barrier.clone();
    sources
        .add(
            Box::new(source),
            AppSourceMappings::new(
                "mem".to_string(),
                vec![
                    ("users".to_string(), DEFAULT_PORT_HANDLE),
                    ("allowed".to_string(), 1),
                ]
                .into_iter()
                .collect(),
            ),
        )
        .unwrap();
    let captured = Arc::new(Mutex::new(vec![]));
    let mut sink = TestSinkFactory::new(vec![DEFAULT_PORT_HANDLE]);
    sink.captured = Some(captured.clone());
    sink.output_barrier = barrier;
    pipeline.add_sink(Box::new(sink), "sink".to_string());
    pipeline.connect_nodes(
        output.node.clone(),
        output.port,
        "sink".to_string(),
        DEFAULT_PORT_HANDLE,
    );
    let mut app = App::new(sources);
    app.add_pipeline(pipeline);
    let dag = app.into_dag().unwrap();
    let runtime_clone = runtime.clone();
    let handle = runtime.block_on(async move {
        DagExecutor::new(dag, Default::default())
            .await
            .unwrap()
            .start(pending::<()>(), Default::default(), runtime_clone)
            .await
            .unwrap()
    });
    handle.join().unwrap();
    let result = captured.lock().unwrap().clone();
    if std::env::var_os("DOZER_MEMBERSHIP_DEMO").is_some() {
        for operation in &result {
            eprintln!("OUTPUT: {operation:?}");
        }
    }
    result
}

#[test]
fn test_membership_alias_and_remaining_predicate() {
    let output = execute_membership_query(
        "SELECT u.CustomerID FROM users u WHERE u.CustomerID > 7 AND u.CustomerID IN (SELECT a.CustomerID FROM allowed a)",
        vec![
            (1, Operation::Insert { new: membership_record(7) }),
            (1, Operation::Insert { new: membership_record(8) }),
            (DEFAULT_PORT_HANDLE, Operation::Insert { new: membership_record(7) }),
            (DEFAULT_PORT_HANDLE, Operation::Insert { new: membership_record(8) }),
        ],
    );
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(8)])
        }]
    );
}

#[test]
fn test_membership_inner_update_switches_final_result() {
    let output = execute_membership_events(vec![
        (
            1,
            Operation::Insert {
                new: membership_record(7),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: membership_record(7),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: membership_record(8),
            },
        ),
        (
            1,
            Operation::Update {
                old: membership_record(7),
                new: membership_record(8),
            },
        ),
    ]);
    let mut rows = vec![];
    for operation in output {
        match operation {
            Operation::Insert { new } => rows.push(new.values),
            Operation::Delete { old } => {
                let index = rows
                    .iter()
                    .position(|row| row == &old.values)
                    .expect("delete must retract an emitted row");
                rows.remove(index);
            }
            Operation::Update { old, new } => {
                let index = rows
                    .iter()
                    .position(|row| row == &old.values)
                    .expect("update must replace an emitted row");
                rows[index] = new.values;
            }
            other => panic!("unexpected output: {other:?}"),
        }
    }
    assert_eq!(rows, vec![vec![Field::Int(8)]]);
}

#[test]
fn test_membership_unqualified_outer_column() {
    let output = execute_membership_query(
        "SELECT users.CustomerID FROM users WHERE CustomerID IN (SELECT allowed.CustomerID FROM allowed)",
        vec![
            (1, Operation::Insert { new: membership_record(7) }),
            (DEFAULT_PORT_HANDLE, Operation::Insert { new: membership_record(7) }),
        ],
    );
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(7)])
        }]
    );
}

#[test]
fn test_membership_outer_update_enters_matching_set() {
    let output = execute_membership_events(vec![
        (
            1,
            Operation::Insert {
                new: membership_record(8),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: membership_record(7),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Update {
                old: membership_record(7),
                new: membership_record(8),
            },
        ),
    ]);
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(8)])
        }]
    );
}

#[test]
fn test_membership_generated_alias_does_not_shadow_outer_alias() {
    let output = execute_membership_query(
        r#"SELECT "__dozer_membership_1".CustomerID FROM users "__dozer_membership_1" WHERE "__dozer_membership_1".CustomerID IN (SELECT allowed.CustomerID FROM allowed)"#,
        vec![
            (
                1,
                Operation::Insert {
                    new: membership_record(7),
                },
            ),
            (
                DEFAULT_PORT_HANDLE,
                Operation::Insert {
                    new: membership_record(7),
                },
            ),
        ],
    );
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(7)])
        }]
    );
}

#[test]
fn test_membership_existing_join_requires_qualified_outer_reference() {
    let result = statement_to_pipeline(
        "SELECT u.CustomerID FROM users u JOIN allowed a ON u.CustomerID = a.CustomerID WHERE CustomerID IN (SELECT allowed.CustomerID FROM allowed)",
        &mut AppPipeline::new_with_default_flags(), Some("results".to_string()), vec![], create_test_runtime(),
    );
    assert!(
        result.is_err(),
        "must not bind an ambiguous key to the first table"
    );
    let output = execute_membership_query(
        "SELECT u.CustomerID FROM users u JOIN allowed a ON u.CustomerID = a.CustomerID WHERE u.CustomerID IN (SELECT allowed.CustomerID FROM allowed)",
        vec![(1, Operation::Insert { new: membership_record(7) }),
             (DEFAULT_PORT_HANDLE, Operation::Insert { new: membership_record(7) })],
    );
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(7)])
        }]
    );
}

fn membership_record(id: i64) -> Record {
    Record::new(vec![
        Field::Int(id),
        Field::String("test".to_string()),
        Field::Float(OrderedFloat(1.0)),
        Field::Timestamp(DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z").unwrap()),
    ])
}

#[test]
fn test_membership_rejects_unimplemented_query_shapes() {
    for inner in [
        "SELECT CustomerID FROM allowed LIMIT 1",
        "SELECT CustomerID FROM allowed OFFSET 1",
        "SELECT CustomerID FROM allowed ORDER BY CustomerID",
        "SELECT CustomerID, Country FROM allowed",
        "SELECT CustomerID FROM allowed GROUP BY CustomerID",
        "SELECT CustomerID + 1 FROM allowed",
    ] {
        let mut pipeline = AppPipeline::new_with_default_flags();
        let result = statement_to_pipeline(
            &format!("SELECT users.CustomerID FROM users WHERE users.CustomerID IN ({inner})"),
            &mut pipeline,
            Some("results".to_string()),
            vec![],
            create_test_runtime(),
        );
        assert!(result.is_err(), "must reject unsupported shape: {inner}");
    }
}

#[test]
fn test_membership_rejects_wildcard_without_affecting_regular_wildcard() {
    for (sql, accepted) in [
        ("SELECT * FROM users WHERE users.CustomerID IN (SELECT allowed.CustomerID FROM allowed)", false),
        ("SELECT * FROM users WHERE users.CustomerID > 0", true),
    ] {
        let result = statement_to_pipeline(sql, &mut AppPipeline::new_with_default_flags(),
            Some("results".to_string()), vec![], create_test_runtime());
        assert_eq!(result.is_ok(), accepted, "query shape: {sql}");
    }
}

#[test]
fn test_membership_duplicate_inserts_emit_once() {
    let member = membership_record(7);
    let output = execute_membership_events(vec![
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (DEFAULT_PORT_HANDLE, Operation::Insert { new: member }),
    ]);
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(7)])
        }]
    );
}

#[test]
fn test_membership_batch_retracts_only_after_last_duplicate() {
    let member = membership_record(7);
    let mut events = vec![
        (
            1,
            Operation::BatchInsert {
                new: vec![member.clone(), member.clone()],
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            1,
            Operation::Delete {
                old: member.clone(),
            },
        ),
    ];
    let projected = Record::new(vec![Field::Int(7)]);
    let insert = Operation::Insert {
        new: projected.clone(),
    };
    assert_eq!(
        execute_membership_events(events.clone()),
        vec![insert.clone()]
    );

    events.push((1, Operation::Delete { old: member }));
    assert_eq!(
        execute_membership_events(events),
        vec![insert, Operation::Delete { old: projected }]
    );
}

#[test]
fn test_membership_duplicate_removal_retracts_only_last_match() {
    let member = membership_record(7);
    let output = execute_membership_events(vec![
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            1,
            Operation::Delete {
                old: member.clone(),
            },
        ),
        (1, Operation::Delete { old: member }),
    ]);
    assert_eq!(
        output,
        vec![
            Operation::Insert {
                new: Record::new(vec![Field::Int(7)])
            },
            Operation::Delete {
                old: Record::new(vec![Field::Int(7)])
            },
        ]
    );
}

#[test]
fn test_membership_nulls_do_not_match_and_valid_members_survive() {
    let mut null = membership_record(0);
    null.values[0] = Field::Null;
    let member = membership_record(7);
    let output = execute_membership_events(vec![
        (1, Operation::Insert { new: null.clone() }),
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (DEFAULT_PORT_HANDLE, Operation::Insert { new: null }),
        (DEFAULT_PORT_HANDLE, Operation::Insert { new: member }),
    ]);
    assert_eq!(
        output,
        vec![Operation::Insert {
            new: Record::new(vec![Field::Int(7)])
        }]
    );
}

#[test]
fn test_membership_preserves_duplicate_outer_rows() {
    let member = membership_record(7);
    let output = execute_membership_events(vec![
        (
            1,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (
            DEFAULT_PORT_HANDLE,
            Operation::Insert {
                new: member.clone(),
            },
        ),
        (DEFAULT_PORT_HANDLE, Operation::Insert { new: member }),
    ]);
    assert_eq!(
        output,
        vec![
            Operation::Insert {
                new: Record::new(vec![Field::Int(7)])
            },
            Operation::Insert {
                new: Record::new(vec![Field::Int(7)])
            },
        ]
    );
}
