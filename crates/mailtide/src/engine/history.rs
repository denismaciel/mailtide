//! Live Gmail history sync pass on [`Engine`].

use crate::command::{Command, GmailRequest};
use crate::commit::{AccountOp, CursorMove};
use crate::gmail::{HistoryPage, HistoryRecord};
use crate::history::{self, CursorUpdate};
use crate::ids::{CommandId, HistoryId, PageToken, Timestamp};
use crate::labels::LabelSet;
use crate::quota::Priority;
use crate::schedule::TimerKind;

use super::{AfterCommit, Engine, HistoryPass, Waiting};

impl Engine {
    // ------------------------------------------------------------ history

    pub(super) fn request_pass(&mut self, now: Timestamp) -> Vec<Command> {
        if self.busy_syncing() {
            self.follow_up = true;
            return Vec::new();
        }
        let Some(start) = self.state.cursor else {
            return Vec::new();
        };
        self.pass = Some(HistoryPass {
            start,
            started_at: now,
            last_token: None,
        });
        self.follow_up = false;
        vec![self.gmail(
            GmailRequest::ListHistory {
                start,
                page_token: None,
            },
            Priority::Live,
            Waiting::History,
        )]
    }

    pub(super) fn on_history(
        &mut self,
        command: CommandId,
        page: &HistoryPage,
        now: Timestamp,
    ) -> Vec<Command> {
        if self.waiting.remove(&command) != Some(Waiting::History) {
            return Vec::new();
        }
        self.sync_failures = 0;
        self.expiries_in_row = 0;
        let Some(pass) = self.pass.clone() else {
            return Vec::new();
        };
        if page.records.is_empty()
            && history::is_repeated_token(pass.last_token.as_ref(), page.next_page_token.as_ref())
        {
            // An empty-page loop: give up on this pass and poll again later.
            self.pass = None;
            let poll = self.next_poll(now);
            return vec![self.schedule(TimerKind::Poll, poll)];
        }
        self.notified = Some(
            self.notified
                .map_or(page.history_id, |n| n.max(page.history_id)),
        );
        let refresh =
            self.note_label_ids(page.records.iter().filter_map(record_labels).flatten(), now);
        let fold = history::fold_page(page);
        self.discovered += u64::try_from(fold.added).unwrap_or(0);
        let cursor_move = match fold.cursor {
            CursorUpdate::AdvanceTo(to) if Some(to) > self.state.cursor => Some(CursorMove {
                expected: self.state.cursor,
                to,
            }),
            CursorUpdate::AdvanceTo(_) | CursorUpdate::Unchanged => None,
        };
        if let Some(pass) = self.pass.as_mut() {
            pass.last_token.clone_from(&fold.next_page);
        }
        if fold.messages.is_empty() && cursor_move.is_none() {
            let mut out = self.after_history_page(None, fold.next_page, now);
            out.extend(refresh);
            return out;
        }
        let after = AfterCommit::HistoryPage {
            cursor: cursor_move.map(|m| m.to),
            next_page: fold.next_page,
        };
        let mut commit = self.commit(now, Priority::Live);
        commit.cursor = cursor_move;
        let mut out = Vec::new();
        if !fold.messages.is_empty() {
            commit.account_ops = vec![AccountOp::SetLastActivity(now)];
            out.extend(self.note_activity(now));
        }
        commit.messages = fold.messages;
        out.insert(0, self.send_commit(commit, after));
        out.extend(refresh);
        out
    }

    /// The mailbox is active: poll at the active interval from now on.
    pub(super) fn note_activity(&mut self, now: Timestamp) -> Vec<Command> {
        let was_idle = self
            .state
            .last_activity
            .is_none_or(|t| now.since(t) >= self.config.idle_after);
        self.state.last_activity = Some(now);
        if self.sync_not_before.is_some_and(|at| at > now) {
            return Vec::new();
        }
        if was_idle {
            let poll = self.next_poll(now);
            vec![self.schedule(TimerKind::Poll, poll)]
        } else {
            Vec::new()
        }
    }

    pub(super) fn after_history_page(
        &mut self,
        cursor: Option<HistoryId>,
        next_page: Option<PageToken>,
        now: Timestamp,
    ) -> Vec<Command> {
        if let Some(cursor) = cursor {
            self.adopt_cursor(cursor, now);
        }
        let Some(pass) = self.pass.clone() else {
            return Vec::new();
        };
        if let Some(token) = next_page {
            return vec![self.gmail(
                GmailRequest::ListHistory {
                    start: pass.start,
                    page_token: Some(token),
                },
                Priority::Live,
                Waiting::History,
            )];
        }
        self.pass = None;
        self.history_synced_at = Some(
            self.history_synced_at
                .map_or(pass.started_at, |t| t.max(pass.started_at)),
        );
        let behind = matches!((self.notified, self.state.cursor), (Some(n), Some(c)) if n > c);
        let mut out = vec![self.schedule_jobs(now)];
        if self.follow_up || behind {
            self.follow_up = false;
            out.extend(self.request_pass(now));
        }
        out
    }

    pub(super) fn adopt_cursor(&mut self, cursor: HistoryId, now: Timestamp) {
        if Some(cursor) > self.state.cursor {
            self.state.cursor = Some(cursor);
            self.cursor_advanced_at = Some(now);
        }
    }
}

/// The label ids a history record names, if any.
fn record_labels(record: &HistoryRecord) -> Option<&LabelSet> {
    match record {
        HistoryRecord::MessageAdded { message, .. } => Some(&message.labels),
        HistoryRecord::LabelsAdded { labels, .. } | HistoryRecord::LabelsRemoved { labels, .. } => {
            Some(labels)
        }
        HistoryRecord::MessageDeleted { .. } => None,
    }
}
