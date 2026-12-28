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
use std::sync::mpsc;
use std::time::Duration;

use crate::builder::statement_to_pipeline;
use crate::tests::utils::create_test_runtime;

/// Test Source
#[derive(Debug)]
pub struct TestSourceFactory {
    output_ports: Vec<PortHandle>,
    rows: Vec<(PortHandle, i64)>,
}

impl SourceFactory for TestSourceFactory {
    fn get_output_ports(&self) -> Vec<OutputPortDef> {
        self.output_ports
            .iter()
            .map(|e| OutputPortDef::new(*e, OutputPortType::Stateless))
            .collect()
    }

    fn get_output_schema(&self, _port: &PortHandle) -> Result<Schema, BoxedError> {
        Ok(Schema::default()
            .field(
                FieldDefinition::new(
                    String::from("CustomerID"),
                    FieldType::Int,
                    false,
                    SourceDefinition::Dynamic,
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("Country"),
                    FieldType::String,
                    false,
                    SourceDefinition::Dynamic,
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("Spending"),
                    FieldType::Float,
                    false,
                    SourceDefinition::Dynamic,
                ),
                false,
            )
            .field(
                FieldDefinition::new(
                    String::from("timestamp"),
                    FieldType::Timestamp,
                    false,
                    SourceDefinition::Dynamic,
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
        Ok(Box::new(TestSource(self.rows.clone())))
    }
}

#[derive(Debug)]
pub struct TestSource(Vec<(PortHandle, i64)>);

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
        for &(port, customer) in &self.0 {
            sender
                .send((
                    port,
                    IngestionMessage::OperationEvent {
                        table_index: port as usize,
                        op: Operation::Insert {
                            new: Record::new(vec![
                                Field::Int(customer),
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
pub struct TestSinkFactory(mpsc::Sender<Operation>);

#[async_trait]
impl SinkFactory for TestSinkFactory {
    fn get_input_ports(&self) -> Vec<PortHandle> {
        vec![DEFAULT_PORT_HANDLE]
    }

    fn get_input_port_name(&self, _port: &PortHandle) -> String {
        "test".to_string()
    }

    async fn build(
        &self,
        _input_schemas: HashMap<PortHandle, Schema>,
        _event_hub: EventHub,
    ) -> Result<Box<dyn Sink>, BoxedError> {
        Ok(Box::new(TestSink(self.0.clone())))
    }

    fn prepare(&self, _input_schemas: HashMap<PortHandle, Schema>) -> Result<(), BoxedError> {
        Ok(())
    }

    fn type_name(&self) -> String {
        "test".to_string()
    }
}

#[derive(Debug)]
pub struct TestSink(mpsc::Sender<Operation>);

impl Sink for TestSink {
    fn process(&mut self, op: TableOperation) -> Result<(), BoxedError> {
        self.0.send(op.op)?;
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

fn run_pipeline(
    sql: &str,
    tables: &[&str],
    rows: &[(PortHandle, i64)],
) -> Result<Vec<Operation>, BoxedError> {
    let mut pipeline = AppPipeline::new_with_default_flags();
    let runtime = create_test_runtime();
    let output_name = Some("results".to_string());
    let context = statement_to_pipeline(sql, &mut pipeline, output_name, vec![], runtime.clone())?;

    let table_info = context.output_tables_map.get("results").unwrap();

    let mut asm = AppSourceManager::new();
    let mappings = tables
        .iter()
        .zip(0..)
        .map(|(name, port)| (name.to_string(), port))
        .collect();
    asm.add(
        Box::new(TestSourceFactory {
            output_ports: (0..tables.len() as PortHandle).collect(),
            rows: rows.to_vec(),
        }),
        AppSourceMappings::new("mem".to_string(), mappings),
    )?;

    let (output, results) = mpsc::channel();
    pipeline.add_sink(Box::new(TestSinkFactory(output)), "sink".to_string());
    pipeline.connect_nodes(
        table_info.node.clone(),
        table_info.port,
        "sink".to_string(),
        DEFAULT_PORT_HANDLE,
    );

    let mut app = App::new(asm);
    app.add_pipeline(pipeline);

    let dag = app.into_dag()?;
    let executor = runtime.block_on(DagExecutor::new(dag, Default::default()))?;
    let handle =
        runtime.block_on(executor.start(pending::<()>(), Default::default(), runtime.clone()))?;
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || done.send(handle.join()));
    finished.recv_timeout(Duration::from_secs(10))??;
    Ok(results.try_iter().collect())
}

#[test]
fn test_pipeline_builder() {
    run_pipeline(
        "SELECT t.Spending  \
        FROM TTL(TUMBLE(users, timestamp, '5 MINUTES'), timestamp, '1 MINUTE') t JOIN users u on t.CustomerID=u.CustomerID \
         WHERE t.Spending >= 1",
        &["users"],
        &[(0, 0); 10],
    )
    .unwrap();
}

#[test]
fn test_in_subquery_pipeline() {
    // One source, two ports. Only the outer multiplicity should reach the sink.
    let outer = [1, 2, 2, 3, 4].map(|id| (0, id));
    let inner = [1, 2, 2, 3].map(|id| (1, id));
    let rows = [outer.as_slice(), inner.as_slice()].concat();
    for (predicate, expected) in [
        (
            "CustomerID IN (SELECT CustomerID FROM inner_tbl)",
            vec![1, 2, 2, 3],
        ),
        (
            "CustomerID < 3 AND CustomerID IN \
             (SELECT CustomerID FROM inner_tbl WHERE CustomerID > 1)",
            vec![2, 2],
        ),
    ] {
        let sql = format!("SELECT CustomerID FROM outer_tbl WHERE {predicate}");
        let operations = run_pipeline(&sql, &["outer_tbl", "inner_tbl"], &rows).unwrap();
        let mut actual: Vec<_> = operations
            .into_iter()
            .map(|op| match op {
                Operation::Insert { new } => match new.values.as_slice() {
                    [Field::Int(id)] => *id,
                    values => panic!("unexpected projection: {values:?}"),
                },
                other => panic!("unexpected operation: {other:?}"),
            })
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected, "{sql}");
    }
}

#[test]
fn test_in_subquery_schema_errors() {
    for (columns, error) in [
        ("CustomerID, Country", "one column"),
        ("Country", "same type"),
    ] {
        let sql = format!(
            "SELECT CustomerID FROM outer_tbl WHERE CustomerID IN (SELECT {columns} FROM inner_tbl)"
        );
        let err = run_pipeline(&sql, &["outer_tbl", "inner_tbl"], &[]).unwrap_err();
        assert!(err.to_string().contains(error), "{err}");
    }
}
