//! Label definition helpers and mirror label-state transitions.

use std::collections::BTreeSet;

use crate::commit::LabelOp;
use crate::gmail::{Label, LabelKind};
use crate::ids::{LabelId, MessageId, Timestamp};
use crate::labels::{self, LabelSet};
use crate::revision::{Change, StateSeq};

use super::{AccountMirror, DELETED_LABEL_MEMORY};

/// Whether `label` is one of Gmail's own: listed as a system label, or one
/// of the fixed system ids. Never forgotten, whatever a listing says.
#[must_use]
pub fn is_system_label(label: &Label) -> bool {
    label.kind == LabelKind::System || labels::system::is_system(&label.id.0)
}

/// The labels `op` removes from the definitions `stored` while the label
/// generation is `generation`: those a current, complete listing lacks, or
/// the one a `Remove` names; never one of Gmail's own. Every store applies
/// the removal with [`AccountMirror`]; a SQL store loads the rows of these.
#[must_use]
pub fn removed_labels(stored: &[Label], generation: u64, op: &LabelOp) -> Vec<LabelId> {
    match op {
        LabelOp::ReplaceAll {
            labels,
            generation: listed_under,
            removed,
            ..
        } if *listed_under == generation && complete_listing(labels) => stored
            .iter()
            .filter(|label| {
                !is_system_label(label)
                    && removed.contains(&label.id)
                    && labels.iter().all(|listed| listed.id != label.id)
            })
            .map(|label| label.id.clone())
            .collect(),
        LabelOp::Remove { id, .. }
            if !labels::system::is_system(&id.0)
                && !stored
                    .iter()
                    .any(|label| &label.id == id && label.kind == LabelKind::System) =>
        {
            vec![id.clone()]
        }
        LabelOp::ReplaceAll { .. } | LabelOp::Remove { .. } | LabelOp::Upsert(_) => Vec::new(),
    }
}

/// Whether a listing names the core labels the engine uses for its inbox
/// and unread views. Other system labels can disappear from the catalogue.
#[must_use]
pub fn complete_listing(listed: &[Label]) -> bool {
    [labels::system::INBOX, labels::system::UNREAD]
        .into_iter()
        .all(|id| listed.iter().any(|label| label.id.0 == id))
}

/// Put label definitions in the order stores return them: by id, byte-wise
/// (never a database collation, so every store agrees).
pub fn sort_labels(labels: &mut [Label]) {
    labels.sort_by(|a, b| a.id.cmp(&b.id));
}

/// Whether two label lists define the same labels, in whatever order: a
/// refresh that lists what is stored changes nothing (SPEC §6.6).
#[must_use]
pub fn same_labels(stored: &[Label], listed: &[Label]) -> bool {
    let mut stored = stored.to_vec();
    let mut listed = listed.to_vec();
    sort_labels(&mut stored);
    sort_labels(&mut listed);
    stored == listed
}

impl AccountMirror {
    /// Apply one label definition change (see [`LabelOp`]); `false` if the
    /// operation was fenced out or ignored.
    pub(super) fn apply_label(&mut self, op: &LabelOp, seq: StateSeq) -> bool {
        match op {
            LabelOp::ReplaceAll {
                labels,
                generation,
                at,
                ..
            } => {
                // A local write since the listing was sent: it is stale. A
                // listing without Gmail's system labels is no listing at
                // all (a mailbox always lists them): it proves nothing.
                if *generation != self.record.label_generation || !complete_listing(labels) {
                    return false;
                }
                let cutoff = at.minus(DELETED_LABEL_MEMORY);
                let deleted = &mut self.record.deleted_labels;
                deleted.retain(|_, deleted_at| *deleted_at > cutoff);
                for label in labels {
                    deleted.remove(&label.id);
                }
                let gone = removed_labels(&self.labels, self.record.label_generation, op);
                let listed_ids: LabelSet = labels.iter().map(|label| label.id.clone()).collect();
                let merged: Vec<_> = labels
                    .iter()
                    .chain(self.labels.iter().filter(|label| {
                        !is_system_label(label)
                            && !listed_ids.contains(&label.id)
                            && !gone.contains(&label.id)
                    }))
                    .cloned()
                    .collect();
                if !same_labels(&self.labels, &merged) {
                    self.labels = merged;
                    self.note_label_definition_ages(seq);
                    self.log.push((seq, Change::LabelDefinitionsChanged));
                }
                for id in gone {
                    self.forget_label(&id, *at, seq);
                }
                true
            }
            // An answer that lands after the label's deletion was recorded
            // (a patch racing a delete) must not bring it back: only a
            // listing restores a deleted id.
            LabelOp::Upsert(label) if self.record.deleted_labels.contains_key(&label.id) => false,
            LabelOp::Upsert(label) => {
                match self.labels.iter_mut().find(|stored| stored.id == label.id) {
                    Some(stored) if stored == label => {}
                    Some(stored) => {
                        stored.clone_from(label);
                        self.log.push((seq, Change::LabelDefinitionsChanged));
                    }
                    None => {
                        self.labels.push(label.clone());
                        self.label_defined.insert(label.id.clone(), seq);
                        self.log.push((seq, Change::LabelDefinitionsChanged));
                    }
                }
                true
            }
            // Gmail's own labels are never deleted.
            LabelOp::Remove { .. }
                if removed_labels(&self.labels, self.record.label_generation, op).is_empty() =>
            {
                false
            }
            LabelOp::Remove { id, at } => {
                let before = self.labels.len();
                self.labels.retain(|label| &label.id != id);
                self.label_defined.remove(id);
                if self.labels.len() != before {
                    self.log.push((seq, Change::LabelDefinitionsChanged));
                }
                self.forget_label(id, *at, seq);
                true
            }
        }
    }

    /// A label is gone from Gmail: it leaves every row, trusted or
    /// unverified, without moving a checkpoint (Gmail's own `labelsRemoved`
    /// records then change nothing), its intents are dropped as a deleted
    /// message's are, and its id is remembered as deleted from `at`.
    pub(super) fn forget_label(&mut self, id: &LabelId, at: Timestamp, seq: StateSeq) {
        self.record.deleted_labels.insert(id.clone(), at);
        for record in self.messages.values_mut() {
            if record.labels.remove(id) {
                self.log.push((
                    seq,
                    Change::LabelsChanged {
                        id: record.id.clone(),
                        thread_id: record.thread_id.clone(),
                        added: LabelSet::new(),
                        removed: [id.clone()].into_iter().collect(),
                    },
                ));
            }
        }
        let affected: BTreeSet<MessageId> = self
            .intents
            .keys()
            .filter(|(_, label)| label == id)
            .map(|(message, _)| message.clone())
            .collect();
        self.intents.retain(|(_, label), _| label != id);
        for message in affected {
            self.log_overlay(&message, seq);
        }
    }

    pub(super) fn note_label_definition_ages(&mut self, seq: StateSeq) {
        let ids: LabelSet = self.labels.iter().map(|label| label.id.clone()).collect();
        self.label_defined.retain(|id, _| ids.contains(id));
        for id in ids {
            self.label_defined.entry(id).or_insert(seq);
        }
    }

    /// Stored user definitions from oldest to newest, breaking ties by id.
    #[must_use]
    pub fn user_labels_oldest_first(&self) -> Vec<LabelId> {
        let mut ids: Vec<_> = self
            .labels
            .iter()
            .filter(|label| !is_system_label(label))
            .map(|label| label.id.clone())
            .collect();
        ids.sort_by(|a, b| {
            self.label_defined
                .get(a)
                .cmp(&self.label_defined.get(b))
                .then(a.cmp(b))
        });
        ids
    }

    /// Record the answer of a local label write (a create, a patch or a
    /// delete the driver made): outside any engine, like
    /// [`Self::admit_action`], since a label write must survive a sync
    /// superseding another. Bumps the label generation, so a listing sent
    /// before it is not applied.
    pub fn record_label(&mut self, op: &LabelOp) {
        self.seq = StateSeq(self.seq.0 + 1);
        let seq = self.seq;
        let _ = self.apply_label(op, seq);
        self.record.label_generation += 1;
    }
}
