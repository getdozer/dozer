use super::*;
use dozer_types::{node::OpIdentifier, types::Operation::*};

#[derive(Default)]
struct Output(Vec<TableOperation>);

impl ProcessorChannelForwarder for Output {
    fn send(&mut self, op: TableOperation) {
        self.0.push(op);
    }
}

fn send(join: &mut SemiJoin, port: PortHandle, op: Operation) -> Vec<Operation> {
    let id = Some(OpIdentifier::new(12, 34));
    let mut output = Output::default();
    join.process(TableOperation { port, id, op }, &mut output)
        .unwrap();
    output
        .0
        .into_iter()
        .map(|event| {
            assert_eq!(event.id, id);
            assert_eq!(event.port, DEFAULT_PORT_HANDLE);
            event.op
        })
        .collect()
}

fn order(id: i64, key: i64) -> Record {
    Record::new(vec![Field::Int(id), Field::Int(key)])
}

fn member(key: i64) -> Record {
    Record::new(vec![Field::Int(key)])
}

#[test]
fn streaming_membership_changes() {
    use super::{LEFT_JOIN_PORT as L, RIGHT_JOIN_PORT as R};
    let mut join = SemiJoin::new(1);
    let mut check = |port, input, expected: Vec<Operation>| {
        let message = format!("port {port} {input:?}");
        let actual = send(&mut join, port, input);
        println!("{message} => {actual:?}");
        assert_eq!(actual, expected);
    };

    check(L, Insert { new: order(1, 7) }, vec![]);
    check(
        R,
        BatchInsert {
            new: vec![member(7), member(7), Record::nulls(1)],
        },
        vec![Insert { new: order(1, 7) }],
    );
    check(R, Delete { old: member(7) }, vec![]);
    check(
        R,
        Update {
            old: member(7),
            new: member(7),
        },
        vec![],
    );
    check(
        L,
        BatchInsert {
            new: vec![order(2, 8), Record::nulls(2)],
        },
        vec![],
    );
    check(
        R,
        Update {
            old: member(7),
            new: member(8),
        },
        vec![Delete { old: order(1, 7) }, Insert { new: order(2, 8) }],
    );
    check(
        L,
        Update {
            old: order(2, 8),
            new: order(3, 8),
        },
        vec![Update {
            old: order(2, 8),
            new: order(3, 8),
        }],
    );
    check(
        L,
        Update {
            old: order(3, 8),
            new: order(3, 9),
        },
        vec![Delete { old: order(3, 8) }],
    );
    check(
        L,
        Update {
            old: order(3, 9),
            new: order(3, 7),
        },
        vec![],
    );
    check(
        L,
        Update {
            old: order(3, 7),
            new: order(3, 8),
        },
        vec![Insert { new: order(3, 8) }],
    );
    check(
        R,
        Delete { old: member(8) },
        vec![Delete { old: order(3, 8) }],
    );
    assert!(join.inner.is_empty());
}

#[test]
fn preserves_outer_multiplicity_and_releases_empty_keys() {
    let mut join = SemiJoin::new(1);
    let row = order(1, 7);
    let duplicate = vec![row.clone(), row.clone()];
    let batch = BatchInsert {
        new: duplicate.clone(),
    };
    let added = Insert { new: member(7) };
    let removed = Delete { old: member(7) };

    assert!(send(&mut join, LEFT_JOIN_PORT, batch.clone()).is_empty());
    assert_eq!(
        send(&mut join, RIGHT_JOIN_PORT, added.clone()),
        vec![Insert { new: row.clone() }; 2]
    );
    assert_eq!(
        send(&mut join, RIGHT_JOIN_PORT, removed.clone()),
        vec![Delete { old: row.clone() }; 2]
    );
    assert_eq!(send(&mut join, RIGHT_JOIN_PORT, added).len(), 2);
    assert_eq!(
        send(
            &mut join,
            LEFT_JOIN_PORT,
            BatchInsert {
                new: [duplicate, vec![order(2, 9)]].concat()
            }
        ),
        vec![batch]
    );
    for _ in 0..4 {
        let delete = Delete { old: row.clone() };
        assert_eq!(
            send(&mut join, LEFT_JOIN_PORT, delete.clone()),
            vec![delete]
        );
    }
    assert!(send(&mut join, LEFT_JOIN_PORT, Delete { old: order(2, 9) }).is_empty());
    assert!(send(&mut join, RIGHT_JOIN_PORT, removed).is_empty());
    assert!(join.outer.is_empty() && join.inner.is_empty());
}

// Use a small key space to exercise duplicate rows and changes of membership.
// Recompute the SQL result from the two input bags after every operation.
#[test]
fn matches_recomputed_membership() {
    use proptest::prelude::*;
    fn remove(rows: &mut Vec<Record>, old: &Record) {
        let index = rows.iter().position(|row| row == old).unwrap();
        rows.swap_remove(index);
    }
    fn apply(rows: &mut Vec<Record>, op: Operation) {
        match op {
            Insert { new } => rows.push(new),
            Delete { old } => remove(rows, &old),
            Update { old, new } => {
                remove(rows, &old);
                rows.push(new);
            }
            BatchInsert { new } => rows.extend(new),
        }
    }
    fn bag<'a>(rows: impl Iterator<Item = &'a Record>) -> HashMap<&'a Record, usize> {
        let mut counts = HashMap::new();
        for row in rows {
            *counts.entry(row).or_default() += 1;
        }
        counts
    }

    proptest!(|(steps in prop::collection::vec((0u16..2, 0u8..4, any::<usize>(), 0i64..4, 0i64..4), 1..64))| {
        let mut join = SemiJoin::new(1);
        let mut outer: Vec<Record> = vec![];
        let mut inner = vec![];
        let mut result = vec![];
        for (port, action, index, id, key) in steps {
            let (source, mut new) = if port == LEFT_JOIN_PORT {
                (&mut outer, order(id, key))
            } else {
                (&mut inner, member(key))
            };
            if key == 0 { *new.values.last_mut().unwrap() = Field::Null; }
            let op = if action == 0 || source.is_empty() {
                Insert { new }
            } else if action == 1 {
                BatchInsert { new: vec![new.clone(), new] }
            } else {
                let old = source[index % source.len()].clone();
                if action == 2 { Delete { old } } else { Update { old, new } }
            };
            apply(source, op.clone());
            for event in send(&mut join, port, op) { apply(&mut result, event); }
            let expected = outer.iter().filter(|row| {
                row.values[1] != Field::Null && inner.iter().any(|r| r.values[0] == row.values[1])
            });
            prop_assert_eq!(bag(result.iter()), bag(expected));
        }
    });
}
