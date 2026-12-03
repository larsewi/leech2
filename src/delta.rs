use std::collections::HashMap;
use std::fmt;

use anyhow::{Context, Result, bail};
use prost_types::Timestamp;

use crate::cell::Cell;
use crate::cell::display_proto_cells;
use crate::delete::DeleteMap;
use crate::insert::InsertMap;
use crate::proto::block::Delta as ProtoBlockDelta;
use crate::proto::cell::Cell as ProtoCell;
use crate::proto::patch::Delta as ProtoPatchDelta;
use crate::record::decode_proto_records_without_timestamps;
use crate::state::State;
use crate::table::Table;
use crate::update::UpdateMap;
use crate::update::decode_proto_updates;
use crate::utils;

/// Delta represents the changes to a single table between two states.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Delta {
    /// The primary-key column names, in tuple order.
    pub primary_key_names: Vec<String>,
    /// The subsidiary (non-key) column names, in tuple order.
    pub subsidiary_value_names: Vec<String>,
    /// Records that were added (key -> (value, change_timestamp)).
    pub inserts: InsertMap,
    /// Records that were removed (key -> (value, change_timestamp)).
    pub deletes: DeleteMap,
    /// Records that were modified (key -> (old_value, new_value, change_timestamp)).
    pub updates: UpdateMap,
}

impl TryFrom<ProtoBlockDelta> for Delta {
    type Error = anyhow::Error;

    fn try_from(proto: ProtoBlockDelta) -> Result<Self> {
        let inserts = decode_proto_records_without_timestamps(proto.inserts)
            .context("decoding delta inserts")?;
        let deletes = decode_proto_records_without_timestamps(proto.deletes)
            .context("decoding delta deletes")?;
        let updates = decode_proto_updates(proto.updates).context("decoding delta updates")?;

        // The three operation maps must be pairwise key-disjoint.
        // `Delta::compute` produces them this way by construction, so an
        // overlap means the block is corrupt or was written by a buggy
        // version; reject it rather than let the merge result depend on
        // iteration order.
        for key in inserts.keys() {
            if deletes.contains_key(key) {
                bail!("delta key {:?} appears in both inserts and deletes", key);
            }
            if updates.contains_key(key) {
                bail!("delta key {:?} appears in both inserts and updates", key);
            }
        }
        for key in deletes.keys() {
            if updates.contains_key(key) {
                bail!("delta key {:?} appears in both deletes and updates", key);
            }
        }

        Ok(Delta {
            primary_key_names: proto.primary_key_names,
            subsidiary_value_names: proto.subsidiary_value_names,
            inserts,
            deletes,
            updates,
        })
    }
}

impl From<Delta> for ProtoBlockDelta {
    fn from(delta: Delta) -> Self {
        ProtoBlockDelta {
            primary_key_names: delta.primary_key_names,
            subsidiary_value_names: delta.subsidiary_value_names,
            inserts: delta.inserts.into_iter().map(Into::into).collect(),
            deletes: delta.deletes.into_iter().map(Into::into).collect(),
            updates: delta.updates.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<Delta> for ProtoPatchDelta {
    /// Convert a merged delta into the shape sent to the hub: deletes carry
    /// only their key, and updates are sparse-encoded.
    fn from(delta: Delta) -> Self {
        ProtoPatchDelta {
            primary_key_names: delta.primary_key_names,
            subsidiary_value_names: delta.subsidiary_value_names,
            inserts: delta.inserts.into_iter().map(Into::into).collect(),
            deletes: delta.deletes.into_iter().map(Into::into).collect(),
            updates: delta.updates.into_iter().map(Into::into).collect(),
        }
    }
}

impl fmt::Display for ProtoBlockDelta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_field_names(&self.primary_key_names, &self.subsidiary_value_names, f)?;
        let num_subsidiary = self.subsidiary_value_names.len();

        fmt_section("Inserts", self.inserts.len(), f)?;
        for record in &self.inserts {
            fmt_row(&record.key, &display_proto_cells(&record.value), f)?;
        }

        fmt_section("Deletes", self.deletes.len(), f)?;
        for record in &self.deletes {
            fmt_row(&record.key, &display_proto_cells(&record.value), f)?;
        }

        fmt_section("Updates", self.updates.len(), f)?;
        for update in &self.updates {
            let columns = update.format_columns(num_subsidiary);
            fmt_row(&update.key, &columns.join(", "), f)?;
        }
        Ok(())
    }
}

impl fmt::Display for ProtoPatchDelta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_field_names(&self.primary_key_names, &self.subsidiary_value_names, f)?;
        let num_subsidiary = self.subsidiary_value_names.len();

        fmt_section("Inserts", self.inserts.len(), f)?;
        for insert in &self.inserts {
            fmt_row(&insert.key, &display_proto_cells(&insert.value), f)?;
            fmt_change_timestamp(insert.change_timestamp.as_ref(), f)?;
        }

        // Deletes carry only their key; show each value column as "_".
        fmt_section("Deletes", self.deletes.len(), f)?;
        for delete in &self.deletes {
            fmt_row(&delete.key, &vec!["_"; num_subsidiary].join(", "), f)?;
            fmt_change_timestamp(delete.change_timestamp.as_ref(), f)?;
        }

        fmt_section("Updates", self.updates.len(), f)?;
        for update in &self.updates {
            let columns = update.format_columns(num_subsidiary);
            fmt_row(&update.key, &columns.join(", "), f)?;
            fmt_change_timestamp(update.change_timestamp.as_ref(), f)?;
        }
        Ok(())
    }
}

fn fmt_field_names(
    primary_key_names: &[String],
    subsidiary_value_names: &[String],
    f: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    let mut field_names = primary_key_names.to_vec();
    field_names.extend_from_slice(subsidiary_value_names);
    write!(f, "[{}]", field_names.join(", "))
}

/// Write a section header such as "Inserts (2):", or nothing when empty.
fn fmt_section(label: &str, count: usize, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if count == 0 {
        return Ok(());
    }
    write!(f, "\n  {} ({}):", label, count)
}

fn fmt_row(key: &[ProtoCell], values: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "\n    ({}) {}", display_proto_cells(key), values)
}

fn fmt_change_timestamp(timestamp: Option<&Timestamp>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match timestamp {
        Some(timestamp) => write!(f, " @ {}", utils::format_timestamp(timestamp)),
        None => Ok(()),
    }
}

impl Delta {
    /// Merge child delta into parent delta, producing a single delta that
    /// represents the combined effect of both. See DELTA_MERGING_RULES.md for
    /// the full specification of the 15 rules.
    ///
    /// `created` is the creation time of the child's block, or `None` for
    /// tables that don't track changes. Entries the child produces or changes
    /// take it as their change timestamp.
    pub fn merge(&mut self, child: Delta, created: Option<Timestamp>) -> Result<()> {
        if self.primary_key_names != child.primary_key_names
            || self.subsidiary_value_names != child.subsidiary_value_names
        {
            bail!(
                "field mismatch (parent primary_key={:?} subsidiary={:?} vs child primary_key={:?} subsidiary={:?})",
                self.primary_key_names,
                self.subsidiary_value_names,
                child.primary_key_names,
                child.subsidiary_value_names
            );
        }

        // Block deltas carry no change timestamps, so the child's are ignored
        // in favor of `created`.
        for (key, (value, _)) in child.inserts {
            self.merge_insert(key, value, created)
                .context("failed to merge inserts")?;
        }
        for (key, (value, _)) in child.deletes {
            self.merge_delete(key, value, created)
                .context("failed to merge deletes")?;
        }
        for (key, (child_old, child_new, _)) in child.updates {
            self.merge_update(key, child_old, child_new, created)
                .context("failed to merge updates")?;
        }
        Ok(())
    }

    fn merge_insert(
        &mut self,
        key: Vec<Cell>,
        insert_value: Vec<Cell>,
        change_timestamp: Option<Timestamp>,
    ) -> Result<()> {
        if self.inserts.contains_key(&key) {
            // Rule 5: double insert -> error
            bail!("rule 5: key {:?} inserted in both blocks", key);
        } else if let Some((delete_value, _)) = self.deletes.remove(&key) {
            if delete_value == insert_value {
                // Rule 9a: delete then insert with same value -> cancels out
                log::trace!("Rule 9a: delete + insert cancel out for key {:?}", key);
            } else {
                // Rule 9b: delete then insert with different value -> update
                log::trace!("Rule 9b: delete + insert becomes update for key {:?}", key);
                self.updates
                    .insert(key, (delete_value, insert_value, change_timestamp));
            }
        } else if self.updates.contains_key(&key) {
            // Rule 13: insert after update -> error
            bail!(
                "rule 13: key {:?} updated in parent, inserted in child",
                key
            );
        } else {
            // Rule 1: pass through
            log::trace!("Rule 1: insert passes through for key {:?}", key);
            self.inserts.insert(key, (insert_value, change_timestamp));
        }
        Ok(())
    }

    fn merge_delete(
        &mut self,
        key: Vec<Cell>,
        delete_value: Vec<Cell>,
        change_timestamp: Option<Timestamp>,
    ) -> Result<()> {
        if let Some((insert_value, _)) = self.inserts.remove(&key) {
            if delete_value != insert_value {
                // Rule 6b: insert then delete, values mismatch -> error
                bail!(
                    "rule 6b: key {:?} inserted with {:?} in parent, but deleted with {:?}",
                    key,
                    insert_value,
                    delete_value
                );
            }
            // Rule 6a: insert then delete -> cancels out
            log::trace!("Rule 6a: insert + delete cancel out for key {:?}", key);
        } else if self.deletes.contains_key(&key) {
            // Rule 10: double delete -> error
            bail!("rule 10: key {:?} deleted in both blocks", key);
        } else if let Some((old_value, new_value, _)) = self.updates.remove(&key) {
            if delete_value == new_value {
                // Rule 14a: update then delete, values match -> delete(old)
                log::trace!("Rule 14a: update + delete becomes delete for key {:?}", key);
                self.deletes.insert(key, (old_value, change_timestamp));
            } else {
                // Rule 14b: update then delete, values mismatch -> error
                bail!(
                    "rule 14b: key {:?} updated to {:?} in parent, but deleted with {:?}",
                    key,
                    new_value,
                    delete_value
                );
            }
        } else {
            // Rule 2: pass through
            log::trace!("Rule 2: delete passes through for key {:?}", key);
            self.deletes.insert(key, (delete_value, change_timestamp));
        }
        Ok(())
    }

    fn merge_update(
        &mut self,
        key: Vec<Cell>,
        child_old: Vec<Cell>,
        child_new: Vec<Cell>,
        change_timestamp: Option<Timestamp>,
    ) -> Result<()> {
        if let Some((insert_value, insert_timestamp)) = self.inserts.get_mut(&key) {
            if *insert_value != child_old {
                // Rule 7b: insert then update, values mismatch -> error
                bail!(
                    "rule 7b: key {:?} inserted with {:?} in parent, but child's \
                     update expects {:?}",
                    key,
                    insert_value,
                    child_old
                );
            }
            // Rule 7a: insert then update -> insert(new_value)
            log::trace!("Rule 7a: insert + update becomes insert for key {:?}", key);
            *insert_value = child_new;
            *insert_timestamp = change_timestamp;
        } else if self.deletes.contains_key(&key) {
            // Rule 11: update after delete -> error
            bail!("rule 11: key {:?} deleted in parent, updated in child", key);
        } else if let Some((merged_old, mut merged_new, _)) = self.updates.remove(&key) {
            // Rules 15a/15b: combine parent and child updates per column.
            // The merged result is `(parent's old, child's new)`. For that
            // to be coherent, the child's per-column "old" must match the
            // parent's per-column "new" -- otherwise the child is acting
            // on a state the parent didn't produce, which is the same
            // kind of inconsistency Rule 14b catches between update +
            // delete.
            if merged_old.len() != merged_new.len()
                || merged_old.len() != child_old.len()
                || merged_old.len() != child_new.len()
            {
                bail!(
                    "rule 15: vector length mismatch for key {:?}: \
                     parent old/new = {}/{}, child old/new = {}/{}",
                    key,
                    merged_old.len(),
                    merged_new.len(),
                    child_old.len(),
                    child_new.len()
                );
            }
            for i in 0..merged_old.len() {
                if merged_new[i] != child_old[i] {
                    bail!(
                        "rule 15c conflict: parent's update of key {:?} \
                         leaves column {} at {:?}, but child's update \
                         expects {:?}",
                        key,
                        i,
                        merged_new[i],
                        child_old[i]
                    );
                }
                merged_new[i] = child_new[i].clone();
            }
            if merged_old != merged_new {
                // Rule 15a: net change is non-zero, keep the merged update.
                log::trace!("Rule 15a: update + update merged for key {:?}", key);
                self.updates
                    .insert(key, (merged_old, merged_new, change_timestamp));
            } else {
                // Rule 15b: parent's update was cancelled by the child
                // (e.g. column went A->B then B->A). Drop the record rather
                // than emit a degenerate update; the SQL layer rejects
                // updates with no SET assignments.
                log::trace!("Rule 15b: update + update cancel out for key {:?}", key);
            }
        } else {
            // Rule 3: pass through
            log::trace!("Rule 3: update passes through for key {:?}", key);
            self.updates
                .insert(key, (child_old, child_new, change_timestamp));
        }
        Ok(())
    }

    /// Compute deltas between a previous and current state.
    ///
    /// Returns `None` for tables missing from the previous state, since the
    /// receiver may already hold rows for them. Also returns `None` for
    /// tables whose field layout changed, since positional record values are
    /// not comparable across different layouts. Callers should treat `None` as "use full state instead of a
    /// delta".
    pub fn compute(
        previous_state: Option<State>,
        current_state: &State,
    ) -> HashMap<String, Option<Delta>> {
        let mut deltas = HashMap::new();

        // Process tables in current state
        for (table_name, current_table) in &current_state.tables {
            let previous_table = previous_state
                .as_ref()
                .and_then(|state| state.tables.get(table_name));

            // A new table must replace whatever the receiver has for it.
            let Some(previous_table) = previous_table else {
                log::info!("Table '{}': new table, will use full state", table_name);
                deltas.insert(table_name.clone(), None);
                continue;
            };

            // If the field layout changed, a meaningful delta cannot be computed.
            if previous_table.primary_key_names != current_table.primary_key_names
                || previous_table.subsidiary_value_names != current_table.subsidiary_value_names
            {
                log::warn!(
                    "Table '{}': field layout changed, will use full state",
                    table_name
                );
                deltas.insert(table_name.clone(), None);
                continue;
            }

            let (inserts, deletes, updates) = Self::diff_table(previous_table, current_table);

            log::trace!(
                "Table '{}': {} inserts, {} deletes, {} updates",
                table_name,
                inserts.len(),
                deletes.len(),
                updates.len()
            );

            // Skip tables with no changes
            if inserts.is_empty() && deletes.is_empty() && updates.is_empty() {
                continue;
            }

            deltas.insert(
                table_name.clone(),
                Some(Delta {
                    primary_key_names: current_table.primary_key_names.clone(),
                    subsidiary_value_names: current_table.subsidiary_value_names.clone(),
                    inserts,
                    deletes,
                    updates,
                }),
            );
        }

        // Tables only in previous state: all records are deletes
        if let Some(ref previous_state) = previous_state {
            for (table_name, table) in &previous_state.tables {
                // Skip empty tables
                if table.records.is_empty() {
                    continue;
                }

                // Skip if table exists in current state (this is already handled above)
                if current_state.tables.contains_key(table_name) {
                    continue;
                }

                deltas.insert(
                    table_name.clone(),
                    Some(Delta {
                        primary_key_names: table.primary_key_names.clone(),
                        subsidiary_value_names: table.subsidiary_value_names.clone(),
                        inserts: HashMap::new(),
                        deletes: table
                            .records
                            .iter()
                            .map(|(key, value)| (key.clone(), (value.clone(), None)))
                            .collect(),
                        updates: HashMap::new(),
                    }),
                );
            }
        }

        deltas
    }

    fn diff_table(
        previous_table: &Table,
        current_table: &Table,
    ) -> (InsertMap, DeleteMap, UpdateMap) {
        let mut inserts = HashMap::new();
        let mut deletes = HashMap::new();
        let mut updates = HashMap::new();

        // Keys in previous but not current -> deletes
        for (key, value) in &previous_table.records {
            if !current_table.records.contains_key(key) {
                deletes.insert(key.clone(), (value.clone(), None));
            }
        }

        // Keys in current but not previous -> inserts
        // Keys in both with different values -> updates
        for (key, current_value) in &current_table.records {
            match previous_table.records.get(key) {
                None => {
                    inserts.insert(key.clone(), (current_value.clone(), None));
                }
                Some(previous_value) if previous_value != current_value => {
                    updates.insert(
                        key.clone(),
                        (previous_value.clone(), current_value.clone(), None),
                    );
                }
                _ => {} // Same value, skip
            }
        }

        (inserts, deletes, updates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cell::text_cells;

    fn make_table(rows: &[(&[&str], &[&str])]) -> Table {
        let records = rows
            .iter()
            .map(|(key, value)| (text_cells(key), text_cells(value)))
            .collect();
        Table {
            primary_key_names: vec![],
            subsidiary_value_names: vec![],
            records,
        }
    }

    #[test]
    fn test_no_previous_state_returns_none() {
        let mut tables = HashMap::new();
        tables.insert(
            "users".to_string(),
            make_table(&[(&["1"], &["alice"]), (&["2"], &["bob"])]),
        );
        let current = State { tables };

        let deltas = Delta::compute(None, &current);

        assert_eq!(deltas.len(), 1);
        assert!(deltas.get("users").unwrap().is_none());
    }

    #[test]
    fn test_new_empty_table_returns_none() {
        let previous_state = State {
            tables: HashMap::new(),
        };
        let mut current_tables = HashMap::new();
        current_tables.insert("users".to_string(), make_table(&[]));
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        assert_eq!(deltas.len(), 1);
        assert!(deltas.get("users").unwrap().is_none());
    }

    #[test]
    fn test_table_only_in_previous_all_deletes() {
        let mut prev_tables = HashMap::new();
        prev_tables.insert(
            "old_table".to_string(),
            make_table(&[(&["1"], &["data1"]), (&["2"], &["data2"])]),
        );
        let previous = State {
            tables: prev_tables,
        };
        let current = State {
            tables: HashMap::new(),
        };

        let deltas = Delta::compute(Some(previous), &current);

        assert_eq!(deltas.len(), 1);
        let delta = deltas.get("old_table").unwrap().as_ref().unwrap();
        assert_eq!(delta.inserts.len(), 0);
        assert_eq!(delta.deletes.len(), 2);
        assert_eq!(delta.updates.len(), 0);
    }

    #[test]
    fn test_table_in_both_states_mixed_changes() {
        let mut previous_tables = HashMap::new();
        previous_tables.insert(
            "users".to_string(),
            make_table(&[
                (&["1"], &["alice"]),   // will be updated
                (&["2"], &["bob"]),     // will be deleted
                (&["3"], &["charlie"]), // unchanged
            ]),
        );
        let previous_state = State {
            tables: previous_tables,
        };

        let mut current_tables = HashMap::new();
        current_tables.insert(
            "users".to_string(),
            make_table(&[
                (&["1"], &["alice_updated"]), // update
                (&["3"], &["charlie"]),       // unchanged
                (&["4"], &["dave"]),          // insert
            ]),
        );
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        assert_eq!(deltas.len(), 1);
        let delta = deltas.get("users").unwrap().as_ref().unwrap();

        // Key "4" is new -> insert
        assert_eq!(delta.inserts.len(), 1);
        assert!(delta.inserts.contains_key(&text_cells(&["4"])));

        // Key "2" removed -> delete
        assert_eq!(delta.deletes.len(), 1);
        assert!(delta.deletes.contains_key(&text_cells(&["2"])));

        // Key "1" changed value -> update
        // Key "3" has same value -> skipped
        assert_eq!(delta.updates.len(), 1);
        assert!(delta.updates.contains_key(&text_cells(&["1"])));
    }

    #[test]
    fn test_multiple_tables() {
        let mut previous_tables = HashMap::new();
        previous_tables.insert("table_a".to_string(), make_table(&[(&["1"], &["a"])]));
        previous_tables.insert("table_b".to_string(), make_table(&[(&["1"], &["b"])]));
        let previous_state = State {
            tables: previous_tables,
        };

        let mut current_tables = HashMap::new();
        current_tables.insert("table_b".to_string(), make_table(&[(&["2"], &["b2"])]));
        current_tables.insert("table_c".to_string(), make_table(&[(&["1"], &["c"])]));
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        assert_eq!(deltas.len(), 3);

        // table_a: only in previous -> all deletes
        let delta_a = deltas.get("table_a").unwrap().as_ref().unwrap();
        assert_eq!(delta_a.deletes.len(), 1);
        assert_eq!(delta_a.inserts.len(), 0);

        // table_b: in both -> key "1" deleted, key "2" inserted
        let delta_b = deltas.get("table_b").unwrap().as_ref().unwrap();
        assert_eq!(delta_b.deletes.len(), 1);
        assert!(delta_b.deletes.contains_key(&text_cells(&["1"])));
        assert_eq!(delta_b.inserts.len(), 1);
        assert!(delta_b.inserts.contains_key(&text_cells(&["2"])));

        // table_c: only in current -> full state
        assert!(deltas.get("table_c").unwrap().is_none());
    }

    #[test]
    fn test_empty_states() {
        let previous_state = State {
            tables: HashMap::new(),
        };
        let current_state = State {
            tables: HashMap::new(),
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);
        assert_eq!(deltas.len(), 0);
    }

    #[test]
    fn test_unchanged_table_skipped() {
        let mut previous_tables = HashMap::new();
        previous_tables.insert(
            "unchanged".to_string(),
            make_table(&[(&["1"], &["alice"]), (&["2"], &["bob"])]),
        );
        previous_tables.insert(
            "changed".to_string(),
            make_table(&[(&["1"], &["old_value"])]),
        );
        let previous_state = State {
            tables: previous_tables,
        };

        let mut current_tables = HashMap::new();
        current_tables.insert(
            "unchanged".to_string(),
            make_table(&[(&["1"], &["alice"]), (&["2"], &["bob"])]),
        );
        current_tables.insert(
            "changed".to_string(),
            make_table(&[(&["1"], &["new_value"])]),
        );
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        // Only the changed table should have a delta
        assert_eq!(deltas.len(), 1);
        assert!(deltas.contains_key("changed"));
        assert!(!deltas.contains_key("unchanged"));
    }

    #[test]
    fn test_layout_change_returns_none() {
        let mut previous_tables = HashMap::new();
        previous_tables.insert(
            "users".to_string(),
            Table {
                primary_key_names: vec!["id".to_string()],
                subsidiary_value_names: vec!["name".to_string()],
                records: HashMap::from([(text_cells(&["1"]), text_cells(&["alice"]))]),
            },
        );
        let previous_state = State {
            tables: previous_tables,
        };

        let mut current_tables = HashMap::new();
        current_tables.insert(
            "users".to_string(),
            Table {
                primary_key_names: vec!["id".to_string()],
                subsidiary_value_names: vec!["name".to_string(), "email".to_string()],
                records: HashMap::from([(
                    text_cells(&["1"]),
                    text_cells(&["alice", "alice@example.com"]),
                )]),
            },
        );
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        assert_eq!(deltas.len(), 1);
        assert!(deltas.get("users").unwrap().is_none());
    }

    #[test]
    fn test_composite_key() {
        let mut previous_tables = HashMap::new();
        previous_tables.insert(
            "orders".to_string(),
            make_table(&[
                (&["user1", "order1"], &["100"]),
                (&["user1", "order2"], &["200"]),
            ]),
        );
        let previous_state = State {
            tables: previous_tables,
        };

        let mut current_tables = HashMap::new();
        current_tables.insert(
            "orders".to_string(),
            make_table(&[
                (&["user1", "order1"], &["150"]), // update
                (&["user2", "order1"], &["300"]), // insert (different user)
            ]),
        );
        let current_state = State {
            tables: current_tables,
        };

        let deltas = Delta::compute(Some(previous_state), &current_state);

        let delta = deltas.get("orders").unwrap().as_ref().unwrap();
        assert_eq!(delta.inserts.len(), 1);
        assert!(
            delta
                .inserts
                .contains_key(&text_cells(&["user2", "order1"]))
        );
        assert_eq!(delta.deletes.len(), 1);
        assert!(
            delta
                .deletes
                .contains_key(&text_cells(&["user1", "order2"]))
        );
        assert_eq!(delta.updates.len(), 1);
        assert!(
            delta
                .updates
                .contains_key(&text_cells(&["user1", "order1"]))
        );
    }

    // ---- Merge tests ----

    fn empty_delta() -> Delta {
        Delta {
            primary_key_names: vec![],
            subsidiary_value_names: vec![],
            inserts: HashMap::new(),
            deletes: HashMap::new(),
            updates: HashMap::new(),
        }
    }

    // Rule 1: child insert, no parent -> insert passes through
    #[test]
    fn test_merge_rule1_child_insert_only() {
        let mut parent_delta = empty_delta();
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.inserts.len(), 1);
        assert_eq!(
            parent_delta.inserts[&text_cells(&["3"])],
            (text_cells(&["Charlie"]), None)
        );
        assert!(parent_delta.deletes.is_empty());
        assert!(parent_delta.updates.is_empty());
    }

    // Rule 2: child delete, no parent -> delete passes through
    #[test]
    fn test_merge_rule2_child_delete_only() {
        let mut parent_delta = empty_delta();
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.deletes.len(), 1);
        assert_eq!(
            parent_delta.deletes[&text_cells(&["2"])],
            (text_cells(&["Bob"]), None)
        );
        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.updates.is_empty());
    }

    // Rule 3: child update, no parent -> update passes through
    #[test]
    fn test_merge_rule3_child_update_only() {
        let mut parent_delta = empty_delta();
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["Alice"]));
        assert_eq!(new_value, &text_cells(&["Alicia"]));
        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
    }

    // Rule 4: parent insert, no child -> insert stays
    #[test]
    fn test_merge_rule4_parent_insert_only() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let child_delta = empty_delta();

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.inserts.len(), 1);
        assert_eq!(
            parent_delta.inserts[&text_cells(&["3"])],
            (text_cells(&["Charlie"]), None)
        );
    }

    // Rule 5: insert in both -> error
    #[test]
    fn test_merge_rule5_double_insert_error() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charles"]), None));

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 5"), "got: {msg}");
    }

    // Rule 6a: insert then delete with matching value -> cancels out
    #[test]
    fn test_merge_rule6a_insert_then_delete_cancels() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
        assert!(parent_delta.updates.is_empty());
    }

    // Rule 6b: insert then delete with mismatched value -> error. Blocks are
    // merged oldest-first with no gaps, so an intermediate update would have
    // been folded into the insert by rule 7a already.
    #[test]
    fn test_merge_rule6b_insert_then_delete_mismatch_errors() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["3"]), (text_cells(&["Charles"]), None));

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 6b"), "got: {msg}");
    }

    // Rule 7a: insert then update -> insert with new value
    #[test]
    fn test_merge_rule7a_insert_then_update() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["3"]),
            (text_cells(&["Charlie"]), text_cells(&["Charles"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.inserts.len(), 1);
        assert_eq!(
            parent_delta.inserts[&text_cells(&["3"])],
            (text_cells(&["Charles"]), None)
        );
        assert!(parent_delta.deletes.is_empty());
        assert!(parent_delta.updates.is_empty());
    }

    // Rule 7b: insert then update whose old value disagrees with the insert
    // -> error. Mirrors rule 15c's strictness about the intermediate value.
    #[test]
    fn test_merge_rule7b_insert_then_update_mismatch_errors() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None));
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["3"]),
            (text_cells(&["Bob"]), text_cells(&["Charles"]), None),
        );

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 7b"), "got: {msg}");
    }

    // Rule 8: parent delete, no child -> delete stays
    #[test]
    fn test_merge_rule8_parent_delete_only() {
        let mut parent_delta = empty_delta();
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));
        let child_delta = empty_delta();

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.deletes.len(), 1);
        assert_eq!(
            parent_delta.deletes[&text_cells(&["2"])],
            (text_cells(&["Bob"]), None)
        );
    }

    // Rule 9a: delete then insert with same value -> cancels out
    #[test]
    fn test_merge_rule9a_delete_then_insert_same_cancels() {
        let mut parent_delta = empty_delta();
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
        assert!(parent_delta.updates.is_empty());
    }

    // Rule 9b: delete then insert with different value -> update
    #[test]
    fn test_merge_rule9b_delete_then_insert_different_becomes_update() {
        let mut parent_delta = empty_delta();
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["2"]), (text_cells(&["Robert"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["2"])];
        assert_eq!(old_value, &text_cells(&["Bob"]));
        assert_eq!(new_value, &text_cells(&["Robert"]));
    }

    // Rule 10: double delete -> error
    #[test]
    fn test_merge_rule10_double_delete_error() {
        let mut parent_delta = empty_delta();
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 10"), "got: {msg}");
    }

    // Rule 11: delete then update -> error
    #[test]
    fn test_merge_rule11_delete_then_update_error() {
        let mut parent_delta = empty_delta();
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None));
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["2"]),
            (text_cells(&["Bob"]), text_cells(&["Robert"]), None),
        );

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 11"), "got: {msg}");
    }

    // Rule 12: parent update, no child -> update stays
    #[test]
    fn test_merge_rule12_parent_update_only() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let child_delta = empty_delta();

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["Alice"]));
        assert_eq!(new_value, &text_cells(&["Alicia"]));
    }

    // Rule 13: update then insert -> error
    #[test]
    fn test_merge_rule13_update_then_insert_error() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["1"]), (text_cells(&["Alice"]), None));

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 13"), "got: {msg}");
    }

    // Rule 14a: update then delete with matching value -> delete(old)
    #[test]
    fn test_merge_rule14a_update_then_delete_matching() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["1"]), (text_cells(&["Alicia"]), None));

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.updates.is_empty());
        assert_eq!(parent_delta.deletes.len(), 1);
        assert_eq!(
            parent_delta.deletes[&text_cells(&["1"])],
            (text_cells(&["Alice"]), None)
        );
    }

    // Rule 14b: update then delete with mismatched value -> error
    #[test]
    fn test_merge_rule14b_update_then_delete_mismatch_error() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta
            .deletes
            .insert(text_cells(&["1"]), (text_cells(&["Alice"]), None));

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("rule 14b"), "got: {msg}");
    }

    // Rule 15b: parent A->B then child B->A cancels, no record remains.
    #[test]
    fn test_merge_rule15b_update_then_update_cancels() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alicia"]), text_cells(&["Alice"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.updates.is_empty());
        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
    }

    // Rule 15b multi-column: each column's net change cancels independently
    // -> no record remains.
    #[test]
    fn test_merge_rule15b_multi_column_cancels() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["a", "b"]), text_cells(&["x", "y"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["x", "y"]), text_cells(&["a", "b"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert!(parent_delta.updates.is_empty());
    }

    // Rule 15 conflict: parent's update ends at a value the child's update
    // doesn't expect (single-column case). Mirrors Rule 14b's strictness
    // about the intermediate value.
    #[test]
    fn test_merge_rule15_intermediate_mismatch_errors() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Bob"]), text_cells(&["Robert"]), None),
        );

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("rule 15c conflict"), "got: {msg}");
        assert!(msg.contains("column 0"), "got: {msg}");
    }

    // Rule 15 conflict in one column of a multi-column update: parent
    // changed col 0, child operates on a different value for col 1 than
    // parent left it at.
    #[test]
    fn test_merge_rule15_per_column_mismatch_errors() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["a", "b"]), text_cells(&["x", "b"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["x", "zzz"]), text_cells(&["x", "y"]), None),
        );

        let err = parent_delta.merge(child_delta, None).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("rule 15c conflict"), "got: {msg}");
        assert!(msg.contains("column 1"), "got: {msg}");
    }

    // Rule 15a: update then update -> update(old1 -> new2)
    #[test]
    fn test_merge_rule15_update_then_update() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alicia"]), text_cells(&["Ali"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["Alice"]));
        assert_eq!(new_value, &text_cells(&["Ali"]));
        assert!(parent_delta.inserts.is_empty());
        assert!(parent_delta.deletes.is_empty());
    }

    // Rule 15a cross-column: parent changes col 0, child changes col 1.
    // Both columns end up in the merged update, taking parent's "before" for
    // col 0 and child's "after" for col 1 (parent passed col 1 through, so
    // its "after" equals the row's prior value for that column).
    #[test]
    fn test_merge_rule15_cross_column_parent_col0_child_col1() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["a", "b"]), text_cells(&["x", "b"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["x", "b"]), text_cells(&["x", "y"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["a", "b"]));
        assert_eq!(new_value, &text_cells(&["x", "y"]));
    }

    // Symmetric inverse of the above: parent changes col 1, child changes
    // col 0.
    #[test]
    fn test_merge_rule15_cross_column_parent_col1_child_col0() {
        let mut parent_delta = empty_delta();
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["a", "b"]), text_cells(&["a", "y"]), None),
        );
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["a", "y"]), text_cells(&["x", "y"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.updates.len(), 1);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["a", "b"]));
        assert_eq!(new_value, &text_cells(&["x", "y"]));
    }

    // Test merging with multiple keys exercising different rules simultaneously
    #[test]
    fn test_merge_multiple_keys_mixed_rules() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["Charlie"]), None)); // will be updated (rule 7)
        parent_delta
            .deletes
            .insert(text_cells(&["2"]), (text_cells(&["Bob"]), None)); // will be re-inserted different (rule 9b)
        parent_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), text_cells(&["Alicia"]), None),
        ); // will be updated again (rule 15)

        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["3"]),
            (text_cells(&["Charlie"]), text_cells(&["Charles"]), None),
        ); // rule 7
        child_delta
            .inserts
            .insert(text_cells(&["2"]), (text_cells(&["Robert"]), None)); // rule 9b
        child_delta.updates.insert(
            text_cells(&["1"]),
            (text_cells(&["Alicia"]), text_cells(&["Ali"]), None),
        ); // rule 15
        child_delta
            .inserts
            .insert(text_cells(&["4"]), (text_cells(&["Dave"]), None)); // rule 1

        parent_delta.merge(child_delta, None).unwrap();

        // Rule 7: insert(3, Charlie) + update(3, Charlie->Charles) = insert(3, Charles)
        assert_eq!(parent_delta.inserts.len(), 2);
        assert_eq!(
            parent_delta.inserts[&text_cells(&["3"])],
            (text_cells(&["Charles"]), None)
        );
        // Rule 1: insert(4, Dave) passes through
        assert_eq!(
            parent_delta.inserts[&text_cells(&["4"])],
            (text_cells(&["Dave"]), None)
        );

        // Rule 9b: delete(2, Bob) + insert(2, Robert) = update(2, Bob->Robert)
        // Rule 15: update(1, Alice->Alicia) + update(1, Alicia->Ali) = update(1, Alice->Ali)
        assert_eq!(parent_delta.updates.len(), 2);
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["2"])];
        assert_eq!(old_value, &text_cells(&["Bob"]));
        assert_eq!(new_value, &text_cells(&["Robert"]));
        let (old_value, new_value, _) = &parent_delta.updates[&text_cells(&["1"])];
        assert_eq!(old_value, &text_cells(&["Alice"]));
        assert_eq!(new_value, &text_cells(&["Ali"]));

        assert!(parent_delta.deletes.is_empty());
    }

    // Merge with mismatched field names -> error
    #[test]
    fn test_merge_field_mismatch_error() {
        let mut parent_delta = Delta {
            primary_key_names: vec!["id".to_string()],
            subsidiary_value_names: vec!["name".to_string()],
            inserts: HashMap::new(),
            deletes: HashMap::new(),
            updates: HashMap::new(),
        };
        let child_delta = Delta {
            primary_key_names: vec!["id".to_string()],
            subsidiary_value_names: vec!["email".to_string()],
            inserts: HashMap::new(),
            deletes: HashMap::new(),
            updates: HashMap::new(),
        };

        let merged_delta = parent_delta.merge(child_delta, None);
        assert!(merged_delta.is_err());
        assert!(
            merged_delta
                .unwrap_err()
                .to_string()
                .contains("field mismatch"),
            "error should mention field mismatch"
        );
    }

    // Test merging with composite keys
    #[test]
    fn test_merge_composite_keys() {
        let mut parent_delta = empty_delta();
        parent_delta
            .inserts
            .insert(text_cells(&["u1", "o1"]), (text_cells(&["100"]), None));
        let mut child_delta = empty_delta();
        child_delta.updates.insert(
            text_cells(&["u1", "o1"]),
            (text_cells(&["100"]), text_cells(&["150"]), None),
        );

        parent_delta.merge(child_delta, None).unwrap();

        assert_eq!(parent_delta.inserts.len(), 1);
        assert_eq!(
            parent_delta.inserts[&text_cells(&["u1", "o1"])],
            (text_cells(&["150"]), None)
        );
        assert!(parent_delta.updates.is_empty());
    }

    // ---- Change timestamp tests ----

    fn timestamp(seconds: i64) -> Timestamp {
        Timestamp { seconds, nanos: 0 }
    }

    // Merging into an empty delta is how the first block enters a merge, so
    // every insert, update and delete takes that block's time.
    #[test]
    fn test_merge_into_empty_sets_change_timestamps() {
        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["1"]), (text_cells(&["Alice"]), None));
        child_delta.updates.insert(
            text_cells(&["2"]),
            (text_cells(&["Bob"]), text_cells(&["Robert"]), None),
        );
        child_delta
            .deletes
            .insert(text_cells(&["3"]), (text_cells(&["Carol"]), None));

        let mut merged_delta = empty_delta();
        merged_delta
            .merge(child_delta, Some(timestamp(100)))
            .unwrap();

        assert_eq!(
            merged_delta.inserts[&text_cells(&["1"])],
            (text_cells(&["Alice"]), Some(timestamp(100)))
        );
        assert_eq!(
            merged_delta.updates[&text_cells(&["2"])],
            (
                text_cells(&["Bob"]),
                text_cells(&["Robert"]),
                Some(timestamp(100))
            )
        );
        assert_eq!(
            merged_delta.deletes[&text_cells(&["3"])],
            (text_cells(&["Carol"]), Some(timestamp(100)))
        );
    }

    // Entries the child touched take the child's time. Entries only in the
    // parent keep the parent's time.
    #[test]
    fn test_merge_change_timestamp_follows_last_change() {
        let mut first_block = empty_delta();
        first_block
            .inserts
            .insert(text_cells(&["1"]), (text_cells(&["a"]), None)); // rule 4
        first_block
            .inserts
            .insert(text_cells(&["2"]), (text_cells(&["a"]), None)); // rule 7a
        first_block
            .deletes
            .insert(text_cells(&["3"]), (text_cells(&["a"]), None)); // rule 9b
        first_block.updates.insert(
            text_cells(&["4"]),
            (text_cells(&["a"]), text_cells(&["b"]), None),
        ); // rule 12
        first_block.updates.insert(
            text_cells(&["5"]),
            (text_cells(&["a"]), text_cells(&["b"]), None),
        ); // rule 15a
        first_block
            .deletes
            .insert(text_cells(&["8"]), (text_cells(&["a"]), None)); // rule 8
        first_block.updates.insert(
            text_cells(&["9"]),
            (text_cells(&["a"]), text_cells(&["b"]), None),
        ); // rule 14a
        let mut parent_delta = empty_delta();
        parent_delta
            .merge(first_block, Some(timestamp(100)))
            .unwrap();

        let mut child_delta = empty_delta();
        child_delta
            .inserts
            .insert(text_cells(&["6"]), (text_cells(&["a"]), None)); // rule 1
        child_delta.updates.insert(
            text_cells(&["2"]),
            (text_cells(&["a"]), text_cells(&["b"]), None),
        ); // rule 7a
        child_delta
            .inserts
            .insert(text_cells(&["3"]), (text_cells(&["b"]), None)); // rule 9b
        child_delta.updates.insert(
            text_cells(&["5"]),
            (text_cells(&["b"]), text_cells(&["c"]), None),
        ); // rule 15a
        child_delta.updates.insert(
            text_cells(&["7"]),
            (text_cells(&["a"]), text_cells(&["b"]), None),
        ); // rule 3
        child_delta
            .deletes
            .insert(text_cells(&["9"]), (text_cells(&["b"]), None)); // rule 14a
        child_delta
            .deletes
            .insert(text_cells(&["10"]), (text_cells(&["a"]), None)); // rule 2

        parent_delta
            .merge(child_delta, Some(timestamp(200)))
            .unwrap();

        let insert_time = |key: &str| parent_delta.inserts[&text_cells(&[key])].1;
        let update_time = |key: &str| parent_delta.updates[&text_cells(&[key])].2;
        let delete_time = |key: &str| parent_delta.deletes[&text_cells(&[key])].1;
        assert_eq!(insert_time("1"), Some(timestamp(100)));
        assert_eq!(insert_time("2"), Some(timestamp(200)));
        assert_eq!(update_time("3"), Some(timestamp(200)));
        assert_eq!(update_time("4"), Some(timestamp(100)));
        assert_eq!(update_time("5"), Some(timestamp(200)));
        assert_eq!(insert_time("6"), Some(timestamp(200)));
        assert_eq!(update_time("7"), Some(timestamp(200)));
        assert_eq!(delete_time("8"), Some(timestamp(100)));
        assert_eq!(delete_time("9"), Some(timestamp(200)));
        assert_eq!(delete_time("10"), Some(timestamp(200)));
    }

    #[test]
    fn test_into_proto_delta_keeps_change_timestamps() {
        let mut delta = empty_delta();
        delta.inserts.insert(
            text_cells(&["1"]),
            (text_cells(&["Alice"]), Some(timestamp(100))),
        );
        delta.updates.insert(
            text_cells(&["2"]),
            (
                text_cells(&["Bob"]),
                text_cells(&["Robert"]),
                Some(timestamp(100)),
            ),
        );
        delta.deletes.insert(
            text_cells(&["3"]),
            (text_cells(&["Carol"]), Some(timestamp(100))),
        );

        let proto = ProtoPatchDelta::from(delta);

        assert_eq!(proto.inserts[0].change_timestamp, Some(timestamp(100)));
        assert_eq!(proto.updates[0].change_timestamp, Some(timestamp(100)));
        assert_eq!(proto.deletes[0].change_timestamp, Some(timestamp(100)));
    }

    // ---- TryFrom<ProtoBlockDelta> self-consistency tests ----
    //
    // Production code never produces a delta with the same key in two
    // operation sets, but a malformed block delta should be rejected at the
    // proto -> domain boundary rather than getting absorbed into the merge
    // logic in iteration-order-dependent ways.

    use crate::cell::text_proto_cells;
    use crate::proto::block::Update as ProtoBlockUpdate;
    use crate::proto::record::Record as ProtoRecord;

    fn proto_record(key: &[&str], value: &[&str]) -> ProtoRecord {
        ProtoRecord {
            key: text_proto_cells(key),
            value: text_proto_cells(value),
        }
    }

    #[test]
    fn test_try_from_proto_delta_rejects_insert_delete_overlap() {
        let proto = ProtoBlockDelta {
            primary_key_names: vec!["id".to_string()],
            subsidiary_value_names: vec!["name".to_string()],
            inserts: vec![proto_record(&["1"], &["Alice"])],
            deletes: vec![proto_record(&["1"], &["Alice"])],
            updates: vec![],
        };
        let err = Delta::try_from(proto).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("inserts and deletes"), "got: {msg}");
    }

    #[test]
    fn test_try_from_proto_delta_rejects_insert_update_overlap() {
        let proto = ProtoBlockDelta {
            primary_key_names: vec!["id".to_string()],
            subsidiary_value_names: vec!["name".to_string()],
            inserts: vec![proto_record(&["1"], &["Alice"])],
            deletes: vec![],
            updates: vec![ProtoBlockUpdate {
                key: text_proto_cells(&["1"]),
                old_value: text_proto_cells(&["Alice"]),
                new_value: text_proto_cells(&["Alicia"]),
            }],
        };
        let err = Delta::try_from(proto).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("inserts and updates"), "got: {msg}");
    }

    #[test]
    fn test_try_from_proto_delta_rejects_delete_update_overlap() {
        let proto = ProtoBlockDelta {
            primary_key_names: vec!["id".to_string()],
            subsidiary_value_names: vec!["name".to_string()],
            inserts: vec![],
            deletes: vec![proto_record(&["1"], &["Alice"])],
            updates: vec![ProtoBlockUpdate {
                key: text_proto_cells(&["1"]),
                old_value: text_proto_cells(&["Alice"]),
                new_value: text_proto_cells(&["Alicia"]),
            }],
        };
        let err = Delta::try_from(proto).unwrap_err();
        let msg = format!("{:#}", err);
        assert!(msg.contains("deletes and updates"), "got: {msg}");
    }
}
