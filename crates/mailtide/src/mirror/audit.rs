//! Mailbox audit state transitions on [`AccountMirror`].

use std::ops::Bound::{Excluded, Unbounded};

use crate::audit::{
    self, AUDIT_PAGE_SIZE, AuditOutcome, AuditProgress, AuditReport, AuditRequest, AuditStep,
};
use crate::ids::MessageId;
use crate::state::SyncState;

use super::AccountMirror;

impl AccountMirror {
    /// Apply one bounded audit step without writing a feed entry.
    pub fn advance_audit(&mut self, request: &AuditRequest) -> AuditOutcome {
        if let Err(reason) = request.check(
            self.record.epoch,
            self.record.generation,
            self.record.sync == SyncState::Live,
            self.record.audit_progress.as_ref(),
        ) {
            return AuditOutcome::Rejected(reason);
        }
        let mut report = AuditReport::default();
        let mut completed_at = None;
        let mut schedule = self.record.audit_schedule;
        let progress = match (&request.step, request.expected.as_ref()) {
            (AuditStep::Page { ids, next }, _) => {
                let repeated = next
                    .as_ref()
                    .is_some_and(|token| !self.audit_seen.insert(audit::token_key(token)));
                let mut added = false;
                for id in ids {
                    let fresh = self.audit_seen.insert(audit::message_key(id));
                    added |= fresh;
                    if fresh && !self.messages.contains_key(id) && !self.tombstones.contains_key(id)
                    {
                        report.found_missing += 1;
                        self.enqueue(&audit::verify(id.clone(), request.now));
                    }
                }
                let rows = u64::try_from(self.messages.len()).unwrap_or(u64::MAX);
                let bounded = schedule.page_completed(rows, next.is_some());
                let stalled = !added && (request.expected.is_some() || next.is_some());
                report.abandoned = audit::listing_failure(repeated, stalled, bounded);
                Some(audit::after_listing(next.clone()))
            }
            (AuditStep::Continue, Some(AuditProgress::Sweep(after))) => {
                let lower = after.as_ref().map_or(Unbounded, Excluded);
                let ids: Vec<_> = self
                    .messages
                    .range::<MessageId, _>((lower, Unbounded))
                    .take(AUDIT_PAGE_SIZE)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &ids {
                    if !self.audit_seen.contains(&audit::message_key(id)) {
                        report.found_unlisted += 1;
                        self.enqueue(&audit::verify(id.clone(), request.now));
                    }
                }
                let rows = u64::try_from(self.messages.len()).unwrap_or(u64::MAX);
                report.abandoned = schedule
                    .page_completed(rows, ids.len() == AUDIT_PAGE_SIZE)
                    .err();
                Some(audit::after_sweep(&ids))
            }
            (AuditStep::Continue, Some(AuditProgress::Cleanup { after, complete })) => {
                let lower = after.as_ref().map_or(Unbounded, Excluded);
                let ids: Vec<_> = self
                    .audit_seen
                    .range::<String, _>((lower, Unbounded))
                    .take(AUDIT_PAGE_SIZE)
                    .cloned()
                    .collect();
                for id in &ids {
                    self.audit_seen.remove(id);
                }
                let (next, finished) = audit::after_cleanup(&ids, *complete, request.now);
                completed_at = finished;
                if next.is_none() && !complete {
                    schedule.wait_after_abandonment(request);
                }
                next
            }
            (AuditStep::Defer(until), _) => {
                schedule.defer(*until);
                request.expected.clone()
            }
            (AuditStep::Retry(until), _) => {
                report.abandoned = schedule.failed(*until);
                request.expected.clone()
            }
            (AuditStep::Abandon(reason), _) => {
                report.abandoned = Some(*reason);
                None
            }
            (AuditStep::Continue, _) => unreachable!("validated audit step"),
        };
        self.record.audit_progress = if report.abandoned.is_some() {
            Some(schedule.abandon(request))
        } else {
            progress
        };
        if let Some(at) = completed_at {
            self.record.audited_at = Some(self.record.audited_at.map_or(at, |last| last.max(at)));
            schedule = audit::AuditSchedule::default();
        }
        self.record.audit_schedule = schedule;
        AuditOutcome::Applied {
            completed_at,
            report,
            retry_at: audit::retry_at(self.record.audit_progress.as_ref(), schedule),
        }
    }

    pub(super) fn abandon_active_audit(&mut self) {
        if matches!(
            self.record.audit_progress,
            Some(AuditProgress::Listing(_) | AuditProgress::Sweep(_))
        ) {
            self.record.audit_progress = Some(audit::cleanup(false));
            self.record.audit_schedule.pages_left = None;
        }
    }
}
