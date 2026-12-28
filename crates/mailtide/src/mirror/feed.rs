//! Change feed, consumer tracking, and log compaction on [`AccountMirror`].

use crate::ids::{MessageId, Timestamp};
use crate::revision::{
    AckOutcome, Change, ChangePage, ConsumerCursor, ConsumerList, ConsumerName, FeedCursor,
    FeedPosition, MAX_CONSUMERS, Retention, StateSeq, compaction_target, cut_page, page_window,
};

use super::{AccountMirror, Content, StoredContent};

impl AccountMirror {
    /// Drop change-feed entries as `retention` allows (see
    /// [`Self::retain`]). Returns how many were removed.
    pub fn compact(&mut self, retention: &Retention) -> u64 {
        let before = self.log.len();
        if let Some(through) = self.retain(retention) {
            self.log.retain(|(seq, _)| *seq > through);
        }
        (before - self.log.len()) as u64
    }

    /// Decide a compaction without touching the log (stores that keep the
    /// log elsewhere delete it themselves): every cursor at the head is seen
    /// now, then the floor rises to the target of [`compaction_target`],
    /// clamped to the head. Returns that target; `None` drops nothing.
    /// Cursors are never removed: one left behind the floor is lost.
    pub fn retain(&mut self, retention: &Retention) -> Option<StateSeq> {
        let head = FeedCursor::from(self.seq);
        for cursor in self.consumers.values_mut() {
            if cursor.at >= head {
                cursor.seen_at = cursor.seen_at.max(retention.now);
            }
        }
        let through = compaction_target(
            self.consumers.values(),
            self.record.log_floor,
            self.seq,
            retention,
        )?
        .min(self.seq);
        self.record.log_floor = self.record.log_floor.max(through);
        Some(through)
    }

    /// Consumer `name` has processed the feed up to `at`, at `now`: set its
    /// cursor there (also backwards: the consumer's own position is the
    /// truth), registering it if the name is new. A position this log can't
    /// be held from (behind the floor or inside the floor commit, beyond
    /// the head, of another generation) is `TooOld` and stores nothing.
    pub fn ack(&mut self, name: &ConsumerName, at: FeedPosition, now: Timestamp) -> AckOutcome {
        let floor = self.record.log_floor;
        if !at.fits(self.record.generation, self.seq) || at.at.is_compacted(floor) {
            return AckOutcome::TooOld {
                generation: self.record.generation,
                oldest: floor,
            };
        }
        if !self.consumers.contains_key(name) && self.consumers.len() >= MAX_CONSUMERS {
            return AckOutcome::TooManyConsumers;
        }
        let cursor = ConsumerCursor {
            name: name.clone(),
            at: at.at,
            seen_at: now,
        };
        self.consumers.insert(name.clone(), cursor.clone());
        AckOutcome::Acked(cursor)
    }

    /// Forget consumer `name`: it no longer holds the log. Whether it was
    /// registered.
    pub fn drop_consumer(&mut self, name: &ConsumerName) -> bool {
        self.consumers.remove(name).is_some()
    }

    /// The registered consumers, in name order.
    #[must_use]
    pub fn consumer_list(&self) -> ConsumerList {
        ConsumerList {
            generation: self.record.generation,
            floor: self.record.log_floor,
            cursors: self.consumers.values().cloned().collect(),
        }
    }

    /// Up to `limit` message ids after `after`, in id order (to rebuild a
    /// consumer's copy, e.g. after `ChangeFeed::TooOld`).
    #[must_use]
    pub fn message_ids(&self, after: Option<&MessageId>, limit: u32) -> Vec<MessageId> {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        self.messages
            .keys()
            .filter(|id| after.is_none_or(|after| *id > after))
            .take(limit)
            .cloned()
            .collect()
    }

    /// The feed after `since`, or `TooOld` if entries after it were
    /// compacted away (it is behind the floor, or inside the floor commit).
    #[must_use]
    pub fn feed(&self, since: FeedCursor, limit: u32) -> crate::revision::ChangeFeed {
        if since.is_compacted(self.record.log_floor) {
            return crate::revision::ChangeFeed::TooOld {
                generation: self.record.generation,
                oldest: self.record.log_floor,
            };
        }
        crate::revision::ChangeFeed::Page(self.changes(since, limit))
    }

    /// The content stored for an import or refresh entry's message, if it
    /// is still here.
    fn imported_content(&self, change: &Change) -> Option<StoredContent> {
        let (Change::MessageImported { id, .. } | Change::FactsRefreshed { id, .. }) = change
        else {
            return None;
        };
        match &self.messages.get(id)?.content {
            Content::Imported(stored) => Some((**stored).clone()),
            Content::Pending | Content::ImportedUnloaded => None,
        }
    }

    /// Changes after `since` (no compaction check; see [`Self::feed`]): at
    /// most `limit` (clamped to `1..=MAX_FEED_PAGE`), ending at the last
    /// commit boundary within it, inside a commit only when that commit is
    /// larger than `limit` (see [`crate::revision::cut_page`]). An entry's
    /// index counts from its commit's first entry, wherever the page starts.
    #[must_use]
    pub fn changes(&self, since: FeedCursor, limit: u32) -> ChangePage {
        let window = usize::try_from(page_window(limit)).unwrap_or(usize::MAX);
        // The log is in commit order: start at the first entry of `since`'s
        // commit and number entries from there.
        let first = self.log.partition_point(|(seq, _)| *seq < since.seq);
        let entries: Vec<_> = self.log[first..]
            .iter()
            .scan(
                None,
                |position: &mut Option<(StateSeq, u32)>, (seq, change)| {
                    let index = match *position {
                        Some((current, index)) if current == *seq => index + 1,
                        Some(_) | None => 0,
                    };
                    *position = Some((*seq, index));
                    Some((*seq, index, change))
                },
            )
            .filter(|(seq, index, _)| {
                FeedCursor {
                    seq: *seq,
                    entry: Some(*index),
                } > since
            })
            .take(window)
            .collect();
        let identities: Vec<_> = entries
            .iter()
            .map(|(seq, index, _)| (*seq, *index))
            .collect();
        let cut = cut_page(&identities, limit);
        let changes = entries
            .into_iter()
            .take(cut.take)
            .map(|(state, index, change)| crate::revision::ChangeEntry {
                state,
                index,
                change: change.clone(),
                content: self.imported_content(change),
            })
            .collect();
        ChangePage {
            generation: self.record.generation,
            head: self.seq,
            changes,
            next: cut.next.unwrap_or(since),
            has_more: cut.has_more,
        }
    }
}
