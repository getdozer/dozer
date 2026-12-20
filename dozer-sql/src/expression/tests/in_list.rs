use crate::expression::tests::test_common::run_fct;
use dozer_types::types::{Field, FieldDefinition, FieldType, Schema, SourceDefinition};

#[test]
fn test_in_list_nulls() {
    for (sql, expected) in [
        ("SELECT NULL IN (NULL)", Field::Null),
        ("SELECT 2 NOT IN (1, NULL)", Field::Null),
        ("SELECT 2 IN (NULL, 2)", Field::Boolean(true)),
    ] {
        assert_eq!(run_fct(sql, Schema::default(), vec![]), expected);
    }
}

#[test]
fn test_in_list_streaming() {
    use crate::selection::factory::SelectionProcessorFactory;
    use crate::tests::utils::{create_test_runtime, get_select};
    use dozer_core::{
        channels::ProcessorChannelForwarder, event::EventHub, node::ProcessorFactory,
        DEFAULT_PORT_HANDLE,
    };
    use dozer_types::types::{Operation, Record, TableOperation};
    use std::collections::HashMap;

    struct Output(Vec<Operation>);
    impl ProcessorChannelForwarder for Output {
        fn send(&mut self, op: TableOperation) {
            self.0.push(op.op);
        }
    }

    let runtime = create_test_runtime();
    let select = get_select("SELECT * FROM users WHERE age IN (1, 2)").unwrap();
    let factory = SelectionProcessorFactory::new(
        "filter".into(),
        select.selection.unwrap(),
        vec![],
        runtime.clone(),
    );
    let mut schema = Schema::new();
    schema.field(
        FieldDefinition::new(
            "age".into(),
            FieldType::UInt,
            false,
            SourceDefinition::Dynamic,
        ),
        false,
    );
    let mut processor = runtime
        .block_on(factory.build(
            HashMap::from([(DEFAULT_PORT_HANDLE, schema)]),
            HashMap::new(),
            EventHub::new(1),
        ))
        .unwrap();
    let row = |n| Record::new(vec![Field::UInt(n)]);
    let update = |a, b| Operation::Update {
        old: row(a),
        new: row(b),
    };
    let mut output = Output(vec![]);
    for op in [
        Operation::Insert { new: row(3) },
        update(3, 4),
        update(4, 1),
        update(1, 2),
        update(2, 3),
        Operation::Delete { old: row(3) },
        Operation::Insert { new: row(1) },
        Operation::Delete { old: row(1) },
    ] {
        processor
            .process(
                TableOperation::without_id(op, DEFAULT_PORT_HANDLE),
                &mut output,
            )
            .unwrap();
    }
    assert_eq!(
        output.0,
        [
            Operation::Insert { new: row(1) },
            update(1, 2),
            Operation::Delete { old: row(2) },
            Operation::Insert { new: row(1) },
            Operation::Delete { old: row(1) },
        ]
    );
}

#[test]
fn test_in_list() {
    let f = run_fct(
        "SELECT 42 IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)",
        Schema::default(),
        vec![],
    );
    assert_eq!(f, Field::Boolean(false));

    let f = run_fct(
        "SELECT 42 IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 42)",
        Schema::default(),
        vec![],
    );
    assert_eq!(f, Field::Boolean(true));

    let schema = Schema::default()
        .field(
            FieldDefinition::new(
                String::from("age"),
                FieldType::Int,
                false,
                SourceDefinition::Dynamic,
            ),
            false,
        )
        .clone();
    let f = run_fct(
        "SELECT age IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10) FROM users",
        schema.clone(),
        vec![Field::Int(42)],
    );
    assert_eq!(f, Field::Boolean(false));

    let f = run_fct(
        "SELECT age IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 42) FROM users",
        schema,
        vec![Field::Int(42)],
    );
    assert_eq!(f, Field::Boolean(true));
}

#[test]
fn test_not_in_list() {
    let f = run_fct(
        "SELECT 42 NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)",
        Schema::default(),
        vec![],
    );
    assert_eq!(f, Field::Boolean(true));

    let f = run_fct(
        "SELECT 42 NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 42)",
        Schema::default(),
        vec![],
    );
    assert_eq!(f, Field::Boolean(false));

    let schema = Schema::default()
        .field(
            FieldDefinition::new(
                String::from("age"),
                FieldType::Int,
                false,
                SourceDefinition::Dynamic,
            ),
            false,
        )
        .clone();
    let f = run_fct(
        "SELECT age NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10) FROM users",
        schema.clone(),
        vec![Field::Int(42)],
    );
    assert_eq!(f, Field::Boolean(true));

    let f = run_fct(
        "SELECT age NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 42) FROM users",
        schema,
        vec![Field::Int(42)],
    );
    assert_eq!(f, Field::Boolean(false));
}
