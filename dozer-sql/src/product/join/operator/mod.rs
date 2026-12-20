use dozer_types::types::{Field, Record, Schema, Timestamp};

use crate::errors::JoinError;

use self::table::{JoinKey, JoinTable};

use super::JoinResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinBranch {
    Left,
    Right,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    LeftSemi,
    LeftOuter,
    RightOuter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinAction {
    Insert,
    Delete,
}

mod table;

#[derive(Debug, Clone)]
pub struct JoinOperator {
    join_type: JoinType,

    left: JoinTable,
    right: JoinTable,
}

impl JoinOperator {
    pub fn new(
        join_type: JoinType,
        (left_join_key_indexes, right_join_key_indexes): (Vec<usize>, Vec<usize>),
        (left_schema, right_schema): (&Schema, &Schema),
        enable_probabilistic_optimizations: bool,
    ) -> Result<Self, JoinError> {
        let accurate_keys = join_type == JoinType::LeftSemi || !enable_probabilistic_optimizations;
        let left = JoinTable::new(left_schema, left_join_key_indexes, accurate_keys)?;
        let right = JoinTable::new(right_schema, right_join_key_indexes, accurate_keys)?;
        Ok(Self {
            join_type,
            left,
            right,
        })
    }

    pub fn is_left_semi(&self) -> bool {
        self.join_type == JoinType::LeftSemi
    }

    fn inner_join(
        &self,
        action: JoinAction,
        join_key: &JoinKey,
        record: &Record,
        record_branch: JoinBranch,
        default_if_no_match: bool,
    ) -> Vec<(JoinAction, Record)> {
        let table = match record_branch {
            JoinBranch::Left => &self.right,
            JoinBranch::Right => &self.left,
        };
        let join_records = create_join_records_fn(record, record_branch);

        table
            .get_matching_records(join_key, default_if_no_match)
            .map(|matching_record| (action, join_records(matching_record)))
            .collect()
    }

    fn outer_join(
        &self,
        action: JoinAction,
        join_key: &JoinKey,
        record: &Record,
        record_branch: JoinBranch,
    ) -> Vec<(JoinAction, Record)> {
        let (table_to_match, table_of_record) = match record_branch {
            JoinBranch::Left => (&self.right, &self.left),
            JoinBranch::Right => (&self.left, &self.right),
        };
        let join_records = create_join_records_fn(record, record_branch);
        let default_join_records =
            create_join_records_fn(table_of_record.default_record(), record_branch);

        // We need to query from the table where this record is from:
        // - For JoinAction::Insert, did this join key exist before this insert? If not, we need to remove the default record.
        // - For JoinAction::Delete, does this join key exist after this delete? If not, we need to insert the default record.
        let need_to_act_on_default_record = membership_changed(table_of_record, join_key, action);

        let mut output_records = vec![];
        for matching_record in table_to_match.get_matching_records(join_key, false) {
            let join_record = join_records(matching_record);

            if need_to_act_on_default_record {
                let default_join_record = default_join_records(matching_record);
                match action {
                    JoinAction::Insert => {
                        // delete the default join record
                        output_records.push((JoinAction::Delete, default_join_record));
                        // insert the new join record
                        output_records.push((JoinAction::Insert, join_record));
                    }
                    JoinAction::Delete => {
                        output_records.push((JoinAction::Delete, join_record));
                        output_records.push((JoinAction::Insert, default_join_record));
                    }
                }
            } else {
                output_records.push((action, join_record));
            }
        }

        output_records
    }

    fn join(
        &self,
        action: JoinAction,
        join_key: &JoinKey,
        record: &Record,
        record_branch: JoinBranch,
    ) -> Vec<(JoinAction, Record)> {
        if self.is_left_semi()
            && matches!(join_key, JoinKey::Accurate(fields) if fields.contains(&Field::Null))
        {
            return vec![];
        }
        match (&self.join_type, record_branch) {
            (JoinType::LeftSemi, JoinBranch::Left) => {
                if self
                    .right
                    .get_matching_records(join_key, false)
                    .next()
                    .is_some()
                {
                    vec![(action, record.clone())]
                } else {
                    vec![]
                }
            }
            (JoinType::LeftSemi, JoinBranch::Right) => {
                if !membership_changed(&self.right, join_key, action) {
                    return vec![];
                }
                self.left
                    .get_matching_records(join_key, false)
                    .map(|row| (action, row.clone()))
                    .collect()
            }
            (JoinType::Inner, _) => self.inner_join(action, join_key, record, record_branch, false),
            (JoinType::LeftOuter, JoinBranch::Left) => {
                self.inner_join(action, join_key, record, JoinBranch::Left, true)
            }
            (JoinType::LeftOuter, JoinBranch::Right) => {
                self.outer_join(action, join_key, record, JoinBranch::Right)
            }
            (JoinType::RightOuter, JoinBranch::Left) => {
                self.outer_join(action, join_key, record, JoinBranch::Left)
            }
            (JoinType::RightOuter, JoinBranch::Right) => {
                self.inner_join(action, join_key, record, JoinBranch::Right, true)
            }
        }
    }

    pub fn delete(
        &mut self,
        from: JoinBranch,
        old: &Record,
        old_decoded: &Record,
    ) -> Vec<(JoinAction, Record)> {
        let join_key = match from {
            JoinBranch::Left => self.left.remove(old_decoded),
            JoinBranch::Right => self.right.remove(old_decoded),
        };

        self.join(JoinAction::Delete, &join_key, old, from)
    }

    pub fn insert(
        &mut self,
        from: JoinBranch,
        new: &Record,
        new_decoded: &Record,
    ) -> JoinResult<Vec<(JoinAction, Record)>> {
        let join_key = match from {
            JoinBranch::Left => self.left.insert(new.clone(), new_decoded)?,
            JoinBranch::Right => self.right.insert(new.clone(), new_decoded)?,
        };

        Ok(self.join(JoinAction::Insert, &join_key, new, from))
    }

    pub fn evict_index(&mut self, now: &Timestamp) {
        self.left.evict_index(now);
        self.right.evict_index(now);
    }
}

// Called after the table mutation. Only the first insert or last delete changes membership.
fn membership_changed(table: &JoinTable, key: &JoinKey, action: JoinAction) -> bool {
    let mut matches = table.get_matching_records(key, false);
    match action {
        JoinAction::Insert => matches.take(2).count() == 1,
        JoinAction::Delete => matches.next().is_none(),
    }
}

fn create_join_records_fn(
    record: &Record,
    record_branch: JoinBranch,
) -> impl Fn(&Record) -> Record + '_ {
    let lifetime = record.get_lifetime();
    move |matching_record| {
        let matching_lifetime = matching_record.get_lifetime();

        let mut output_record = match record_branch {
            JoinBranch::Left => {
                let len = record.values().len() + matching_record.values().len();
                let mut data = Vec::with_capacity(len);
                data.extend_from_slice(record.values());
                data.extend_from_slice(matching_record.values());
                Record::new(data)
            }
            JoinBranch::Right => {
                let len = record.values().len() + matching_record.values().len();
                let mut data = Vec::with_capacity(len);
                data.extend_from_slice(matching_record.values());
                data.extend_from_slice(record.values());
                Record::new(data)
            }
        };

        if let Some(lifetime) = &lifetime {
            if let Some(matching_lifetime) = matching_lifetime {
                if lifetime.reference > matching_lifetime.reference {
                    output_record.set_lifetime(Some(lifetime.clone()));
                } else {
                    output_record.set_lifetime(Some(matching_lifetime));
                }
            } else {
                output_record.set_lifetime(Some(lifetime.clone()));
            }
        } else if let Some(matching_lifetime) = matching_lifetime {
            output_record.set_lifetime(Some(matching_lifetime));
        }

        output_record
    }
}
