use super::*;
use crate::audit::AuditProgress;
use crate::commit::{CursorMove, LabelOp};
use crate::gmail::MessageObservation;
use crate::ids::{CommitId, ENGINE_VERSION, LabelId};
use crate::jobs::JobOutcome;
use crate::labels::set;
use crate::quota::Priority;
use crate::revision::{
    AckOutcome, ChangePage, FeedCursor, FeedPosition, MAX_CONSUMERS, MAX_FEED_PAGE, Retention,
};

fn account() -> AccountId {
    AccountId("alice@example.com".into())
}

fn plan() -> JobPlan {
    JobPlan {
        priority: Priority::Live,
        import_due_at: Timestamp(0),
        draft_import_due_at: Timestamp(120),
        verify_due_at: Timestamp(0),
        cleanup_due_at: Timestamp(1_000),
        deliver_due_at: Timestamp(0),
        confirm_due_at: Timestamp(0),
        draft_refresh_due_at: Timestamp(0),
    }
}

fn commit(mirror: &AccountMirror) -> Commit {
    Commit {
        id: CommitId {
            epoch: mirror.record.epoch,
            seq: 0,
        },
        account: account(),
        epoch: mirror.record.epoch,
        account_generation: mirror.record.generation,
        engine_version: ENGINE_VERSION,
        cursor: None,
        claim: None,
        sync: None,
        messages: Vec::new(),
        labels: Vec::new(),
        account_ops: Vec::new(),
        job_plan: plan(),
        jobs: Vec::new(),
        intents: Vec::new(),
        drafts: Vec::new(),
    }
}

fn observation(id: &str, labels: &[&str], checkpoint: u64) -> MessageObservation {
    MessageObservation {
        id: MessageId(id.into()),
        thread_id: ThreadId("t".into()),
        labels: set(labels.iter().copied()),
        checkpoint: HistoryId(checkpoint),
    }
}

fn claimed() -> AccountMirror {
    let mut mirror = AccountMirror::new(account(), 1);
    mirror.claim(ENGINE_VERSION).expect("claim");
    mirror
}

#[test]
fn observing_a_new_message_records_it_and_its_import() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Observe(observation("a", &["INBOX"], 10))];
    assert!(matches!(
        mirror.apply(&c),
        CommitOutcome::Applied { skipped: 0, .. }
    ));
    assert_eq!(
        mirror.messages[&MessageId("a".into())].content,
        Content::Pending
    );
    assert!(
        mirror
            .jobs
            .contains_key(&JobKind::Import(MessageId("a".into())))
    );
}

#[test]
fn older_observations_never_overwrite_newer_state() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![
        MessageOp::Observe(observation("a", &["INBOX"], 20)),
        MessageOp::Observe(observation("a", &["SPAM"], 10)),
    ];
    assert!(matches!(
        mirror.apply(&c),
        CommitOutcome::Applied { skipped: 1, .. }
    ));
    assert_eq!(
        mirror.messages[&MessageId("a".into())].labels,
        set(["INBOX"])
    );
}

#[test]
fn tombstones_reject_resurrection() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![
        MessageOp::Tombstone {
            id: MessageId("a".into()),
            evidence: DeletionEvidence::History { at: HistoryId(30) },
        },
        MessageOp::Observe(observation("a", &["INBOX"], 40)),
    ];
    let _ = mirror.apply(&c);
    assert!(!mirror.messages.contains_key(&MessageId("a".into())));
    assert_eq!(mirror.tombstones[&MessageId("a".into())], HistoryId(30));
}

#[test]
fn label_patches_for_unknown_messages_enqueue_verification() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::PatchLabels {
        id: MessageId("x".into()),
        add: set(["STARRED"]),
        remove: LabelSet::new(),
        checkpoint: HistoryId(5),
    }];
    let _ = mirror.apply(&c);
    assert!(
        mirror
            .jobs
            .contains_key(&JobKind::Verify(MessageId("x".into())))
    );
}

#[test]
fn guards_reject_the_whole_commit() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Observe(observation("a", &["INBOX"], 10))];
    c.cursor = Some(CursorMove {
        expected: Some(HistoryId(1)),
        to: HistoryId(2),
    });
    assert_eq!(
        mirror.apply(&c),
        CommitOutcome::Rejected(Rejection::CursorMismatch)
    );
    assert!(mirror.messages.is_empty());
    let mut stale = commit(&mirror);
    stale.epoch = Epoch(0);
    assert_eq!(
        mirror.apply(&stale),
        CommitOutcome::Rejected(Rejection::StaleEpoch)
    );
}

#[test]
fn a_new_claim_supersedes_old_writers_and_releases_their_jobs() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Observe(observation("a", &["INBOX"], 10))];
    let _ = mirror.apply(&c);
    let epoch = mirror.record.epoch;
    let jobs = mirror
        .claim_jobs(epoch, 4, Timestamp(0), AttemptId(1))
        .expect("current epoch");
    assert_eq!(jobs.len(), 1);
    let old = commit(&mirror);
    mirror.claim(ENGINE_VERSION).expect("second claim");
    assert_eq!(
        mirror.apply(&old),
        CommitOutcome::Rejected(Rejection::StaleEpoch)
    );
    let epoch = mirror.record.epoch;
    assert_eq!(
        mirror
            .claim_jobs(epoch, 4, Timestamp(0), AttemptId(2))
            .map(|j| j.len()),
        Ok(1)
    );
    assert_eq!(
        mirror.claim_jobs(Epoch(epoch.0 - 1), 4, Timestamp(0), AttemptId(3)),
        Err(Rejection::StaleEpoch)
    );
}

#[test]
fn reconciliation_verifies_every_older_message() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![
        MessageOp::Observe(observation("same", &["INBOX"], 5)),
        MessageOp::Observe(observation("differs", &["INBOX"], 5)),
        MessageOp::Observe(observation("unlisted", &["INBOX"], 5)),
    ];
    let _ = mirror.apply(&c);
    let inbox = ListScope::Label(LabelId("INBOX".into()));
    let starred = ListScope::Label(LabelId("STARRED".into()));
    let listed = |id: &str, scope: ListScope| MessageOp::Listed {
        id: MessageId(id.into()),
        thread_id: ThreadId("t".into()),
        scope,
        baseline: HistoryId(50),
    };
    let mut listing = commit(&mirror);
    listing.messages = vec![
        listed("same", ListScope::All),
        listed("same", inbox.clone()),
        listed("differs", ListScope::All),
        listed("differs", starred),
        listed("new", ListScope::All),
        listed("new", inbox),
        MessageOp::FinishReconcile {
            baseline: HistoryId(50),
        },
    ];
    let _ = mirror.apply(&listing);
    let verify = |id: &str| {
        mirror
            .jobs
            .contains_key(&JobKind::Verify(MessageId(id.into())))
    };
    assert!(
        verify("same"),
        "even an agreeing listing can't prove older labels"
    );
    assert!(
        verify("differs"),
        "a listing that disagrees is checked, not trusted"
    );
    assert_eq!(
        mirror.messages[&MessageId("differs".into())].labels,
        set(["INBOX"])
    );
    assert!(verify("unlisted"));
    let new = &mirror.messages[&MessageId("new".into())];
    assert_eq!(new.labels, set(["INBOX"]));
    assert_eq!(
        new.checkpoint, None,
        "provisional until its import observes it"
    );
    assert!(mirror.seen.is_empty());
}

#[test]
fn deleting_a_message_whose_import_may_have_crashed_schedules_cleanup() {
    // The import wrote the blob, then the process died before its
    // commit: the row still says Pending and no import is running.
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Observe(observation("a", &["INBOX"], 1))];
    mirror.apply(&c);
    let mut deleted = commit(&mirror);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("a".into()),
        evidence: DeletionEvidence::History { at: HistoryId(2) },
    }];
    mirror.apply(&deleted);
    assert!(
        mirror
            .jobs
            .contains_key(&JobKind::BlobCleanup(MessageId("a".into())))
    );
}

/// A trashed message with a pending action, as a purge finds it.
fn trashed_with_an_action() -> AccountMirror {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Observe(MessageObservation {
        thread_id: ThreadId("t-a".into()),
        ..observation("a", &["TRASH", "Label_1"], 10)
    })];
    mirror.apply(&c);
    mirror.admit_action(
        &ActionRequest::Messages {
            ids: vec![MessageId("a".into())],
            action: crate::outbox::Action::SetStar(crate::outbox::StarState::Starred),
        },
        Timestamp(0),
    );
    mirror
}

#[test]
fn a_recorded_deletion_is_a_tombstone_like_any_other() {
    let mut mirror = trashed_with_an_action();
    let a = MessageId("a".into());
    assert!(mirror.jobs.contains_key(&JobKind::Import(a.clone())));
    assert!(mirror.jobs.contains_key(&JobKind::Deliver(a.clone())));
    assert!(!mirror.intents_of(&a).is_empty());
    // Recorded outside any engine: a newer epoch doesn't fence it.
    mirror.claim(ENGINE_VERSION).expect("a newer engine");
    let before = mirror.seq;
    let deleted = mirror.record_deleted(
        &[(a.clone(), DeletionEvidence::History { at: HistoryId(12) })],
        Timestamp(5_000),
    );
    assert_eq!(deleted, 1);
    assert!(!mirror.messages.contains_key(&a), "the row goes");
    assert_eq!(mirror.tombstones.get(&a), Some(&HistoryId(12)));
    assert!(mirror.intents_of(&a).is_empty(), "its intents go too");
    assert!(!mirror.jobs.contains_key(&JobKind::Import(a.clone())));
    assert!(!mirror.jobs.contains_key(&JobKind::Deliver(a.clone())));
    assert_eq!(
        mirror.jobs[&JobKind::BlobCleanup(a.clone())].state,
        JobState::Ready {
            due_at: Timestamp(5_000).plus(crate::engine::BLOB_GRACE)
        },
        "its content is cleaned up after the usual grace period"
    );
    assert_eq!(mirror.seq, StateSeq(before.0 + 1));
    let logged: Vec<&Change> = mirror
        .log
        .iter()
        .filter(|(seq, _)| *seq == mirror.seq)
        .map(|(_, change)| change)
        .collect();
    assert_eq!(
        logged,
        [&Change::MessageDeleted {
            id: a.clone(),
            thread_id: Some(ThreadId("t-a".into())),
            labels: Some(set(["Label_1", "TRASH"])),
        }]
    );
    assert!(crate::invariants::check_state(&mirror).is_empty());
    // An observation from before the deletion can't bring it back.
    let mut late = commit(&mirror);
    late.messages = vec![MessageOp::Observe(observation("a", &["TRASH"], 11))];
    mirror.apply(&late);
    assert!(!mirror.messages.contains_key(&a));
}

#[test]
fn history_replaying_a_recorded_deletion_logs_nothing() {
    let mut mirror = trashed_with_an_action();
    let a = MessageId("a".into());
    mirror.record_deleted(
        &[(a.clone(), DeletionEvidence::History { at: HistoryId(12) })],
        Timestamp(0),
    );
    let entries = mirror.log.len();
    let seq = mirror.seq;
    // The sync reads the same messagesDeleted record later.
    let mut sync = commit(&mirror);
    sync.messages = vec![MessageOp::Tombstone {
        id: a.clone(),
        evidence: DeletionEvidence::History { at: HistoryId(12) },
    }];
    assert!(matches!(
        mirror.apply(&sync),
        CommitOutcome::Applied { skipped: 1, .. }
    ));
    assert_eq!(mirror.log.len(), entries, "no second MessageDeleted");
    // Recording it again changes nothing either, not even the state.
    let seq_after_sync = mirror.seq;
    assert_eq!(seq_after_sync.0, seq.0 + 1, "only the sync's own commit");
    assert_eq!(
        mirror.record_deleted(
            &[(a, DeletionEvidence::History { at: HistoryId(12) })],
            Timestamp(0)
        ),
        0
    );
    assert_eq!(mirror.seq, seq_after_sync);
    assert_eq!(mirror.log.len(), entries);
}

#[test]
fn content_written_for_a_deleted_message_is_cleaned_up() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Tombstone {
        id: MessageId("a".into()),
        evidence: DeletionEvidence::History { at: HistoryId(3) },
    }];
    let _ = mirror.apply(&c);
    let mut imported = commit(&mirror);
    imported.messages = vec![MessageOp::MarkImported {
        observation: observation("a", &["INBOX"], 2),
        blob: BlobRef("k".into()),
        size: 1,
        internal_date: Timestamp(0),
        headers: Box::default(),
        facts: None,
    }];
    let _ = mirror.apply(&imported);
    assert!(
        mirror
            .jobs
            .contains_key(&JobKind::BlobCleanup(MessageId("a".into())))
    );
}

#[test]
fn changes_page_through_the_log() {
    let mut mirror = claimed();
    for id in ["a", "b", "c"] {
        let mut c = commit(&mirror);
        c.messages = vec![MessageOp::Observe(observation(id, &["INBOX"], 1))];
        let _ = mirror.apply(&c);
    }
    let first = mirror.changes(StateSeq(0).into(), 2);
    assert_eq!(first.changes.len(), 2);
    assert!(first.has_more);
    let rest = mirror.changes(first.next, 10);
    let ids: Vec<_> = rest
        .changes
        .iter()
        .filter_map(|e| e.change.message())
        .collect();
    assert_eq!(ids, vec![&MessageId("c".into())]);
    assert!(!rest.has_more);
}

/// A mirror with `ids` discovered and their imports queued at `priority`.
fn pending(ids: &[&str], priority: Priority) -> AccountMirror {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.job_plan.priority = priority;
    c.messages = ids
        .iter()
        .map(|id| MessageOp::Observe(observation(id, &["INBOX"], 1)))
        .collect();
    let _ = mirror.apply(&c);
    mirror
}

fn ids(ids: &[&str]) -> Vec<MessageId> {
    ids.iter().map(|id| MessageId((*id).into())).collect()
}

fn import_of<'a>(mirror: &'a mut AccountMirror, id: &str) -> &'a mut Job {
    mirror
        .jobs
        .get_mut(&JobKind::Import(MessageId(id.into())))
        .expect("an import job")
}

#[test]
fn each_id_is_reported_in_exactly_one_group() {
    let mut mirror = pending(
        &["raise", "foreground", "imported", "gone", "blocked", "over"],
        Priority::Backfill,
    );
    import_of(&mut mirror, "foreground").priority = Priority::Foreground;
    import_of(&mut mirror, "blocked").state = JobState::Blocked(crate::retry::BlockingFailure {
        class: crate::retry::Blocking::Permanent,
        detail: String::new(),
    });
    mirror
        .jobs
        .remove(&JobKind::Import(MessageId("imported".into())));
    mirror
        .messages
        .get_mut(&MessageId("imported".into()))
        .expect("row")
        .content = Content::Imported(Box::new(StoredContent {
        blob: BlobRef("k".into()),
        size: 1,
        internal_date: Timestamp(0),
        headers: HeaderFacts::default(),
        facts: None,
    }));
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Tombstone {
        id: MessageId("gone".into()),
        evidence: DeletionEvidence::History { at: HistoryId(2) },
    }];
    let _ = mirror.apply(&c);
    let jobs = mirror.jobs.len();

    // One Foreground slot is left: the first raise takes it.
    let report = mirror.prioritise_counted(
        &ids(&[
            "raise",
            "foreground",
            "imported",
            "gone",
            "never",
            "blocked",
            "over",
            "raise",
        ]),
        Timestamp(50),
        FOREGROUND_IMPORT_CAP - 1,
    );
    assert_eq!(
        report,
        Prioritised {
            queued: ids(&["raise", "foreground"]),
            imported: ids(&["imported"]),
            unknown: ids(&["gone", "never"]),
            blocked: ids(&["blocked"]),
            over_limit: ids(&["over"]),
        }
    );
    assert_eq!(mirror.jobs.len(), jobs, "no job created or removed");
    assert_eq!(
        import_of(&mut mirror, "raise").priority,
        Priority::Foreground
    );
    assert_eq!(import_of(&mut mirror, "over").priority, Priority::Backfill);
    assert!(matches!(
        import_of(&mut mirror, "blocked").state,
        JobState::Blocked(_)
    ));
}

#[test]
fn the_foreground_import_cap_counts_jobs_already_raised() {
    let earlier: Vec<String> = (1..FOREGROUND_IMPORT_CAP)
        .map(|n| format!("earlier-{n:02}"))
        .collect();
    let mut all: Vec<&str> = earlier.iter().map(String::as_str).collect();
    all.extend(["a", "b"]);
    let mut mirror = pending(&all, Priority::Backfill);
    let raised = mirror.prioritise(&ids(&all[..FOREGROUND_IMPORT_CAP - 1]), Timestamp(0));
    assert_eq!(raised.queued.len(), FOREGROUND_IMPORT_CAP - 1);
    assert_eq!(mirror.foreground_imports(), FOREGROUND_IMPORT_CAP - 1);

    let report = mirror.prioritise(&ids(&["a", "b"]), Timestamp(0));
    assert_eq!(report.queued, ids(&["a"]));
    assert_eq!(report.over_limit, ids(&["b"]));
    // Asking again changes nothing.
    assert_eq!(mirror.prioritise(&ids(&["a", "b"]), Timestamp(0)), report);

    // One Foreground import finishes: its slot is free again.
    let epoch = mirror.record.epoch;
    let [job] = mirror
        .claim_jobs(epoch, 1, Timestamp(0), AttemptId(1))
        .expect("current epoch")
        .try_into()
        .expect("one job");
    assert_eq!(job.priority, Priority::Foreground);
    let mut done = commit(&mirror);
    done.claim = Some(job.claim());
    done.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    let _ = mirror.apply(&done);
    let report = mirror.prioritise(&ids(&["b"]), Timestamp(0));
    assert_eq!(report.queued, ids(&["b"]));
    assert_eq!(mirror.foreground_imports(), FOREGROUND_IMPORT_CAP);
}

#[test]
fn prioritising_writes_no_feed_entry_and_keeps_the_state() {
    let mut mirror = pending(&["a", "b"], Priority::Backfill);
    let before = mirror.clone();
    let report = mirror.prioritise(&ids(&["a"]), Timestamp(0));
    assert_eq!(report.queued, ids(&["a"]));
    assert_eq!(mirror.log, before.log);
    assert_eq!(mirror.seq, before.seq);
    assert_eq!(mirror.record, before.record);
    assert_eq!(mirror.messages, before.messages);
    assert_eq!(mirror.intents, before.intents);
    assert_eq!(
        mirror.changes(StateSeq(0).into(), 100),
        before.changes(StateSeq(0).into(), 100)
    );
    assert_ne!(mirror.jobs, before.jobs, "only the job changed");
}

#[test]
fn a_prioritised_import_is_claimed_before_live_and_backfill_work() {
    let mut mirror = pending(&["backfill", "opened"], Priority::Backfill);
    let mut live = commit(&mirror);
    live.messages = vec![MessageOp::Observe(observation("live", &["INBOX"], 2))];
    let _ = mirror.apply(&live);
    let _ = mirror.prioritise(&ids(&["opened"]), Timestamp(0));
    let epoch = mirror.record.epoch;

    let mut any = mirror.clone();
    let claimed = any
        .claim_jobs(epoch, 1, Timestamp(0), AttemptId(1))
        .expect("current epoch");
    assert_eq!(
        claimed
            .iter()
            .map(|j| (j.kind(), j.priority))
            .collect::<Vec<_>>(),
        vec![(
            JobKind::Import(MessageId("opened".into())),
            Priority::Foreground
        )]
    );
    let claimed = mirror
        .claim_jobs_from(epoch, 4, Timestamp(0), AttemptId(1), Priority::Foreground)
        .expect("current epoch");
    assert_eq!(
        claimed.iter().map(ClaimedJob::kind).collect::<Vec<_>>(),
        vec![JobKind::Import(MessageId("opened".into()))]
    );
}

/// A mirror whose log holds one commit per size, each discovering that
/// many new messages (one entry each), with the commits' states.
fn logged(sizes: &[usize]) -> (AccountMirror, Vec<StateSeq>) {
    let mut mirror = claimed();
    let states = sizes
        .iter()
        .map(|&size| append(&mut mirror, size))
        .collect();
    (mirror, states)
}

/// Apply a commit discovering `size` new messages; its state.
fn append(mirror: &mut AccountMirror, size: usize) -> StateSeq {
    let mut c = commit(mirror);
    let base = mirror.messages.len();
    c.messages = (base..base + size)
        .map(|n| MessageOp::Observe(observation(&format!("m{n:05}"), &["INBOX"], 1)))
        .collect();
    let _ = mirror.apply(&c);
    mirror.seq
}

/// Read from `since` to the end with `limit`: the entries, and each
/// page's size.
fn read_all(
    mirror: &AccountMirror,
    since: FeedCursor,
    limit: u32,
) -> (Vec<crate::revision::ChangeEntry>, Vec<ChangePage>) {
    let (mut entries, mut pages, mut since) = (Vec::new(), Vec::new(), since);
    loop {
        let page = mirror.changes(since, limit);
        pages.push(page.clone());
        entries.extend(page.changes);
        since = page.next;
        if !page.has_more {
            return (entries, pages);
        }
    }
}

fn identities(entries: &[crate::revision::ChangeEntry]) -> Vec<(StateSeq, u32)> {
    entries.iter().map(|e| (e.state, e.index)).collect()
}

fn start() -> FeedCursor {
    StateSeq(0).into()
}

#[test]
fn a_page_never_exceeds_its_limit() {
    let (mirror, _) = logged(&[7]);
    let mut since = start();
    let mut pages = Vec::new();
    loop {
        let page = mirror.changes(since, 3);
        pages.push((page.changes.len(), page.has_more));
        since = page.next;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(pages, vec![(3, true), (3, true), (1, false)]);
}

#[test]
fn pages_of_every_limit_concatenate_to_the_log() {
    // Every log of up to 4 commits of 0 to 4 entries.
    let mut logs: Vec<Vec<usize>> = vec![Vec::new()];
    let mut shorter = logs.clone();
    for _ in 0..4 {
        shorter = shorter
            .iter()
            .flat_map(|log| {
                (0..=4).map(move |size| {
                    let mut log = log.clone();
                    log.push(size);
                    log
                })
            })
            .collect();
        logs.extend(shorter.iter().cloned());
    }
    for sizes in logs {
        let (mirror, _) = logged(&sizes);
        let whole = mirror.changes(start(), MAX_FEED_PAGE);
        assert!(!whole.has_more);
        let logged: Vec<_> = mirror.log.iter().map(|(seq, c)| (*seq, c)).collect();
        let read: Vec<_> = whole.changes.iter().map(|e| (e.state, &e.change)).collect();
        assert_eq!(read, logged, "{sizes:?}: one read is the log");
        for limit in 1..=6 {
            let (entries, pages) = read_all(&mirror, start(), limit);
            assert_eq!(entries, whole.changes, "{sizes:?} with limit {limit}");
            for page in &pages {
                let n = page.changes.len();
                assert!(n <= limit as usize, "{sizes:?} with limit {limit}");
                // Inside a commit only as a full page of one commit
                // larger than the limit.
                if page.next.entry.is_some() {
                    let size = sizes[usize::try_from(page.next.seq.0).unwrap_or(0) - 1];
                    assert!(
                        n == limit as usize
                            && size > n
                            && page.changes.iter().all(|e| e.state == page.next.seq),
                        "{sizes:?} with limit {limit}: {page:?}"
                    );
                }
            }
            // The promise: no commit above the limit, no position
            // inside one.
            if sizes.iter().all(|&size| size <= limit as usize) {
                assert!(
                    pages.iter().all(|page| page.next.entry.is_none()),
                    "{sizes:?} with limit {limit}"
                );
            }
        }
    }
}

#[test]
fn a_commit_of_exactly_the_limit_is_one_page() {
    let (mirror, states) = logged(&[3, 3]);
    let first = mirror.changes(start(), 3);
    assert_eq!(first.changes.len(), 3);
    assert_eq!(first.next, FeedCursor::from(states[0]));
    assert!(first.has_more);
    let second = mirror.changes(first.next, 3);
    assert_eq!(second.next, FeedCursor::from(states[1]));
    assert!(!second.has_more);
}

#[test]
fn a_split_commit_resumes_then_pages_return_to_boundaries() {
    // Commits of 1, 7, 2, 2 with limit 4: the first page ends before
    // the large commit, which is split 4 + 3; its rest ends a page that
    // stops at the boundary within the limit, then whole commits.
    let (mirror, states) = logged(&[1, 7, 2, 2]);
    let (_, pages) = read_all(&mirror, start(), 4);
    let shape: Vec<_> = pages.iter().map(|p| (p.changes.len(), p.next)).collect();
    assert_eq!(
        shape,
        vec![
            (1, FeedCursor::from(states[0])),
            (
                4,
                FeedCursor {
                    seq: states[1],
                    entry: Some(3),
                }
            ),
            (3, FeedCursor::from(states[1])),
            (4, FeedCursor::from(states[3])),
        ]
    );
    assert_eq!(
        pages.iter().map(|p| p.has_more).collect::<Vec<_>>(),
        vec![true, true, true, false]
    );
}

#[test]
fn a_page_that_ends_a_commit_returns_the_commit_position() {
    let (mirror, states) = logged(&[2, 3]);
    let first = mirror.changes(start(), 2);
    assert_eq!(first.next, FeedCursor::from(states[0]), "the whole commit");
    let at = |cursor| crate::revision::FeedPosition {
        generation: 1,
        at: cursor,
    };
    assert_eq!(
        at(first.next).encode().0,
        format!("mt2-1.{:x}", states[0].0),
        "two fields: an older build reads it, compaction can go through it"
    );
    let second = mirror.changes(first.next, 2);
    assert_eq!(
        second.next,
        FeedCursor {
            seq: states[1],
            entry: Some(1),
        },
        "inside the second commit"
    );
    assert_eq!(
        at(second.next).encode().0,
        format!("mt2-1.{:x}.1", states[1].0)
    );
    let last = mirror.changes(second.next, 2);
    assert_eq!(last.changes.len(), 1);
    assert_eq!(last.next, FeedCursor::from(states[1]));
    assert!(!last.has_more);
}

#[test]
fn entry_identities_do_not_depend_on_where_pages_split() {
    let (mirror, _) = logged(&[3, 5, 1]);
    let whole = identities(&mirror.changes(start(), MAX_FEED_PAGE).changes);
    assert_eq!(whole.len(), 9);
    for limit in [1, 3] {
        assert_eq!(
            identities(&read_all(&mirror, start(), limit).0),
            whole,
            "limit {limit}"
        );
    }
}

#[test]
fn commits_appended_between_pages_are_not_skipped() {
    let (mut mirror, states) = logged(&[4]);
    let first = mirror.changes(start(), 2);
    assert!(first.has_more);
    let second_state = append(&mut mirror, 2);
    let third_state = append(&mut mirror, 1);
    let (rest, _) = read_all(&mirror, first.next, 2);
    assert_eq!(
        identities(&rest),
        vec![
            (states[0], 2),
            (states[0], 3),
            (second_state, 0),
            (second_state, 1),
            (third_state, 0),
        ]
    );
}

#[test]
fn a_position_inside_a_compacted_commit_is_too_old() {
    let (mut mirror, states) = logged(&[4, 2]);
    let inside = FeedCursor {
        seq: states[0],
        entry: Some(2),
    };
    assert!(matches!(
        mirror.feed(inside, 10),
        crate::revision::ChangeFeed::Page(_)
    ));
    mirror.compact(&Retention::new(Timestamp(0)).through(states[0]));
    assert_eq!(
        mirror.feed(inside, 10),
        crate::revision::ChangeFeed::TooOld {
            generation: 1,
            oldest: states[0],
        },
        "the rest of the commit is gone"
    );
    let crate::revision::ChangeFeed::Page(page) = mirror.feed(states[0].into(), 10) else {
        panic!("the whole compacted commit is a place to continue from");
    };
    assert_eq!(
        identities(&page.changes),
        vec![(states[1], 0), (states[1], 1)]
    );
}

#[test]
fn a_limit_of_zero_or_above_the_maximum_is_clamped() {
    let (mirror, _) = logged(&[MAX_FEED_PAGE as usize + 1]);
    let one = mirror.changes(start(), 0);
    assert_eq!(one.changes.len(), 1, "a limit of zero reads one entry");
    assert!(one.has_more);
    let most = mirror.changes(start(), u32::MAX);
    assert_eq!(most.changes.len(), MAX_FEED_PAGE as usize);
    assert!(most.has_more, "the caller continues from `next`");
    let rest = mirror.changes(most.next, u32::MAX);
    assert_eq!(rest.changes.len(), 1);
    assert!(!rest.has_more);
}

fn in_thread(thread: &str, id: &str, labels: &[&str], checkpoint: u64) -> MessageObservation {
    MessageObservation {
        thread_id: ThreadId(thread.into()),
        ..observation(id, labels, checkpoint)
    }
}

fn import_in(thread: &str, id: &str, labels: &[&str], checkpoint: u64, date: i64) -> MessageOp {
    MessageOp::MarkImported {
        observation: in_thread(thread, id, labels, checkpoint),
        blob: BlobRef(format!("{id}.eml")),
        size: 10,
        internal_date: Timestamp(date),
        headers: Box::new(HeaderFacts {
            from: Some(format!("{id}@example.com")),
            ..HeaderFacts::default()
        }),
        facts: None,
    }
}

fn applied(mirror: &mut AccountMirror, ops: Vec<MessageOp>) {
    let mut c = commit(mirror);
    c.messages = ops;
    assert!(matches!(mirror.apply(&c), CommitOutcome::Applied { .. }));
}

fn members(view: &crate::thread::ThreadView) -> Vec<&str> {
    view.messages.iter().map(|m| m.id.0.as_str()).collect()
}

#[test]
fn a_thread_action_reaches_exactly_the_views_non_draft_messages() {
    let mut mirror = claimed();
    applied(
        &mut mirror,
        vec![
            import_in("t1", "a", &["INBOX", "UNREAD"], 10, 1),
            MessageOp::Observe(in_thread("t1", "b", &["INBOX", "UNREAD"], 11)),
            import_in("t1", "d", &["DRAFT", "UNREAD"], 12, 3),
            import_in("t2", "c", &["INBOX", "UNREAD"], 13, 4),
        ],
    );
    let t1 = ThreadId("t1".into());
    let before = mirror.thread(&t1).expect("t1");
    let admitted = mirror.admit_action(
        &ActionRequest::Thread {
            id: t1.clone(),
            action: outbox::Action::SetRead(outbox::ReadState::Read),
        },
        Timestamp(0),
    );
    assert_eq!(admitted, before.message_count);
    let targets: BTreeSet<&str> = mirror
        .intents
        .keys()
        .map(|(message, _)| message.0.as_str())
        .collect();
    let non_draft: BTreeSet<&str> = before
        .messages
        .iter()
        .filter(|m| !crate::labels::is_draft(&m.labels))
        .map(|m| m.id.0.as_str())
        .collect();
    assert_eq!(targets, non_draft);
    assert_eq!(targets, BTreeSet::from(["a", "b"]));
    let after = mirror.thread(&t1).expect("t1");
    assert!(!after.unread);
    assert!(mirror.thread(&ThreadId("t2".into())).expect("t2").unread);
}

#[test]
fn a_reply_found_by_history_joins_its_thread_before_it_is_imported() {
    let mut mirror = claimed();
    applied(&mut mirror, vec![import_in("t", "a", &["INBOX"], 10, 100)]);
    let t = ThreadId("t".into());
    let first = mirror.thread(&t).expect("t");
    assert!(!first.unread);
    assert_eq!(first.latest, Some(MessageId("a".into())));
    // History discovers the reply: its labels count at once.
    applied(
        &mut mirror,
        vec![MessageOp::Observe(in_thread(
            "t",
            "b",
            &["INBOX", "UNREAD"],
            20,
        ))],
    );
    let discovered = mirror.thread(&t).expect("t");
    assert_eq!(members(&discovered), ["a", "b"]);
    assert!(discovered.unread);
    assert_eq!(discovered.latest, Some(MessageId("a".into())));
    assert_eq!(discovered.awaiting_import, 1);
    // Its import makes it latest.
    applied(
        &mut mirror,
        vec![import_in("t", "b", &["INBOX", "UNREAD"], 21, 200)],
    );
    let imported = mirror.thread(&t).expect("t");
    assert_eq!(imported.latest, Some(MessageId("b".into())));
    assert_eq!(imported.awaiting_import, 0);
    assert_eq!(imported.participants, ["a@example.com", "b@example.com"]);
}

#[test]
fn a_full_observation_in_another_thread_moves_the_message() {
    let mut mirror = claimed();
    applied(
        &mut mirror,
        vec![
            import_in("t1", "a", &["INBOX"], 10, 1),
            import_in("t1", "b", &["INBOX", "UNREAD"], 11, 2),
        ],
    );
    // A verification fetch sees b in another thread.
    applied(
        &mut mirror,
        vec![MessageOp::Observe(in_thread(
            "t2",
            "b",
            &["INBOX", "UNREAD"],
            30,
        ))],
    );
    let t1 = mirror.thread(&ThreadId("t1".into())).expect("t1");
    assert_eq!(members(&t1), ["a"]);
    assert!(!t1.unread);
    let t2 = mirror.thread(&ThreadId("t2".into())).expect("t2");
    assert_eq!(members(&t2), ["b"]);
    assert!(t2.unread);
}

#[test]
fn an_empty_thread_id_is_never_a_thread() {
    let mut mirror = claimed();
    applied(
        &mut mirror,
        vec![
            MessageOp::Observe(in_thread("", "a", &["INBOX"], 10)),
            MessageOp::Observe(in_thread("", "b", &["INBOX"], 11)),
        ],
    );
    let empty = ThreadId(String::new());
    assert_eq!(mirror.thread_members(&empty).count(), 0);
    assert_eq!(mirror.thread(&empty), None);
    let admitted = mirror.admit_action(
        &ActionRequest::Thread {
            id: empty.clone(),
            action: outbox::Action::Archive,
        },
        Timestamp(0),
    );
    assert_eq!(admitted, 0);
    assert!(mirror.intents.is_empty());
    // The import carries the real thread id and the message joins it.
    applied(&mut mirror, vec![import_in("t", "a", &["INBOX"], 12, 1)]);
    let t = mirror.thread(&ThreadId("t".into())).expect("t");
    assert_eq!(members(&t), ["a"]);
    assert_eq!(mirror.thread(&empty), None);
}

fn consumer(name: &str) -> ConsumerName {
    ConsumerName::parse(name).expect("a valid name")
}

/// A position in `mirror`'s generation.
fn position(mirror: &AccountMirror, at: impl Into<FeedCursor>) -> FeedPosition {
    FeedPosition {
        generation: mirror.record.generation,
        at: at.into(),
    }
}

#[test]
fn ack_sets_the_position_and_the_time() {
    let (mut mirror, states) = logged(&[1, 1, 1]);
    let reader = consumer("reader");
    let first = mirror.ack(&reader, position(&mirror, states[1]), Timestamp(10));
    let expected = |at: StateSeq, seen_at| ConsumerCursor {
        name: reader.clone(),
        at: at.into(),
        seen_at: Timestamp(seen_at),
    };
    assert_eq!(first, AckOutcome::Acked(expected(states[1], 10)));
    assert_eq!(
        mirror.consumer_list().cursors,
        vec![expected(states[1], 10)]
    );
    // Moving on, then back to an older checkpoint the log still holds.
    mirror.ack(&reader, position(&mirror, states[2]), Timestamp(20));
    let back = mirror.ack(&reader, position(&mirror, states[0]), Timestamp(30));
    assert_eq!(back, AckOutcome::Acked(expected(states[0], 30)));
    assert_eq!(
        mirror.consumer_list().cursors,
        vec![expected(states[0], 30)]
    );
}

#[test]
fn an_ack_behind_the_floor_is_too_old_and_stores_nothing() {
    let (mut mirror, states) = logged(&[3, 1, 1]);
    mirror.compact(&Retention::new(Timestamp(0)).through(states[1]));
    let too_old = AckOutcome::TooOld {
        generation: 1,
        oldest: states[1],
    };
    let reader = consumer("reader");
    let inside_floor = FeedCursor {
        seq: states[1],
        entry: Some(0),
    };
    for at in [states[0].into(), inside_floor] {
        assert_eq!(
            mirror.ack(&reader, position(&mirror, at), Timestamp(1)),
            too_old
        );
        assert!(mirror.consumers.is_empty(), "nothing registered");
    }
    mirror.ack(&reader, position(&mirror, states[2]), Timestamp(1));
    let registered = mirror.consumers.clone();
    assert_eq!(
        mirror.ack(&reader, position(&mirror, states[0]), Timestamp(2)),
        too_old
    );
    let beyond = position(&mirror, StateSeq(states[2].0 + 1));
    assert_eq!(mirror.ack(&reader, beyond, Timestamp(2)), too_old);
    let other_generation = FeedPosition {
        generation: 2,
        at: states[2].into(),
    };
    assert_eq!(mirror.ack(&reader, other_generation, Timestamp(2)), too_old);
    assert_eq!(mirror.consumers, registered, "the cursor is unchanged");
}

#[test]
fn a_consumer_at_the_head_is_seen_by_compaction() {
    let day = std::time::Duration::from_hours(24);
    let (mut mirror, states) = logged(&[1, 1]);
    let reader = consumer("reader");
    mirror.ack(&reader, position(&mirror, states[1]), Timestamp(0));
    // A quiet mailbox: daily compactions for a month, no acks.
    let mut now = Timestamp(0);
    for _ in 0..30 {
        now = now.plus(day);
        mirror.compact(&Retention::new(now));
        assert_eq!(mirror.consumers[&reader].seen_at, now, "seen at the head");
    }
    // Mail arrives; the reader falls behind and its idle clock starts.
    let head = append(&mut mirror, 1);
    let fell_behind = now;
    now = now.plus(day);
    mirror.compact(&Retention::new(now));
    assert_eq!(mirror.consumers[&reader].seen_at, fell_behind);
    assert_eq!(
        mirror.record.log_floor, states[1],
        "it still holds its entries"
    );
    assert_eq!(mirror.log.len(), 1);
    // Silent for longer than the idle limit: it stops holding the log.
    now = fell_behind
        .plus(crate::revision::DEFAULT_MAX_IDLE)
        .plus(day);
    assert_eq!(mirror.compact(&Retention::new(now)), 1);
    assert_eq!(mirror.record.log_floor, head);
    assert!(mirror.consumers[&reader].is_lost(mirror.record.log_floor));
}

#[test]
fn the_number_of_consumers_per_account_is_bounded() {
    let (mut mirror, states) = logged(&[1]);
    let at = position(&mirror, states[0]);
    for n in 0..MAX_CONSUMERS {
        let name = consumer(&format!("c{n}"));
        assert!(matches!(
            mirror.ack(&name, at, Timestamp(0)),
            AckOutcome::Acked(_)
        ));
    }
    let extra = consumer("extra");
    assert_eq!(
        mirror.ack(&extra, at, Timestamp(0)),
        AckOutcome::TooManyConsumers
    );
    assert!(!mirror.consumers.contains_key(&extra));
    assert!(matches!(
        mirror.ack(&consumer("c3"), at, Timestamp(1)),
        AckOutcome::Acked(_)
    ));
    assert!(mirror.drop_consumer(&consumer("c3")));
    assert!(matches!(
        mirror.ack(&extra, at, Timestamp(1)),
        AckOutcome::Acked(_)
    ));
}

fn import_op(id: &str, checkpoint: u64, facts: Option<MessageFacts>) -> MessageOp {
    MessageOp::MarkImported {
        observation: observation(id, &["INBOX"], checkpoint),
        blob: BlobRef(format!("{id}.eml")),
        size: 120,
        internal_date: Timestamp(0),
        headers: Box::default(),
        facts: facts.map(Box::new),
    }
}

fn stored(mirror: &AccountMirror, id: &str) -> Option<StoredContent> {
    mirror.view(&MessageId(id.into()))?.content
}

#[test]
fn content_stored_before_facts_existed_still_reads() {
    let before = r#"{"blob":"a.eml","size":120,"internal_date":0,"headers":{"rfc822_message_id":null,"in_reply_to":null,"references":[],"from":"a@x.org","to":[],"cc":[],"subject":"hi","snippet":null}}"#;
    let content: StoredContent = serde_json::from_str(before).expect("old content reads");
    assert_eq!(content.facts, None);
    assert_eq!(content.headers.subject.as_deref(), Some("hi"));
    assert_eq!(
        serde_json::to_string(&content).expect("serialises"),
        before,
        "written back as the previous build wrote it"
    );
    let newer = r#"{"blob":"a.eml","size":120,"internal_date":0,"headers":{"rfc822_message_id":null,"in_reply_to":null,"references":[],"from":null,"to":[],"cc":[],"subject":null,"snippet":null},"facts":{"version":9,"sender_email":"a@x.org","unknown":true},"later":1}"#;
    let content: StoredContent = serde_json::from_str(newer).expect("unknown keys are skipped");
    let facts = content.facts.expect("facts");
    assert_eq!(facts.version, 9);
    assert_eq!(facts.sender_email.as_deref(), Some("a@x.org"));
    assert!(facts.parts.is_empty());
}

#[test]
fn an_import_stores_the_facts_it_was_given() {
    let mut mirror = claimed();
    let facts = MessageFacts {
        sender_email: Some("a@x.org".into()),
        attached: 1,
        ..MessageFacts::empty()
    };
    let mut c = commit(&mirror);
    c.messages = vec![import_op("a", 3, Some(facts.clone()))];
    let _ = mirror.apply(&c);
    assert_eq!(
        stored(&mirror, "a").and_then(|content| content.facts),
        Some(facts.clone())
    );
    let page = mirror.changes(StateSeq(0).into(), 10);
    let imported = page
        .changes
        .iter()
        .find(|entry| matches!(entry.change, Change::MessageImported { .. }))
        .expect("import entry");
    assert_eq!(
        imported
            .content
            .as_ref()
            .and_then(|content| content.facts.clone()),
        Some(facts)
    );
    let mut c = commit(&mirror);
    c.messages = vec![import_op("b", 3, None)];
    let _ = mirror.apply(&c);
    assert_eq!(
        stored(&mirror, "b").map(|content| content.facts),
        Some(None)
    );
}

fn refreshed(id: &str, read_size: u64, size: u64, version: u32) -> FactsUpdate {
    FactsUpdate {
        id: MessageId(id.into()),
        blob: BlobRef(format!("{id}.eml")),
        read_size,
        size,
        facts: MessageFacts {
            version,
            sender_email: Some(format!("{id}@x.org")),
            ..MessageFacts::default()
        },
    }
}

fn imported_with(id: &str, version: Option<u32>) -> AccountMirror {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![import_op(
        id,
        3,
        version.map(|version| MessageFacts {
            version,
            ..MessageFacts::default()
        }),
    )];
    let _ = mirror.apply(&c);
    mirror
}

#[test]
fn a_refresh_applies_only_to_the_same_blob_at_an_older_version() {
    for (version, update, applies) in [
        (None, refreshed("a", 120, 120, 1), true),
        (Some(0), refreshed("a", 120, 120, 1), true),
        (Some(1), refreshed("a", 120, 120, 1), false),
        (Some(2), refreshed("a", 120, 120, 1), false),
        (Some(1), refreshed("a", 120, 130, 1), true),
        (None, refreshed("a", 110, 120, 1), false),
        (
            None,
            FactsUpdate {
                blob: BlobRef("other.eml".into()),
                ..refreshed("a", 120, 120, 1)
            },
            false,
        ),
    ] {
        let mut mirror = imported_with("a", version);
        let record = mirror.messages[&MessageId("a".into())].clone();
        assert_eq!(
            refresh_applies(&record, &update),
            applies,
            "{version:?} {update:?}"
        );
        assert_eq!(
            mirror.refresh_facts(std::slice::from_ref(&update)),
            u32::from(applies)
        );
        let content = stored(&mirror, "a").expect("imported");
        if applies {
            assert_eq!(content.facts, Some(update.facts));
            assert_eq!(content.size, update.size, "the size is the blob's length");
        } else {
            assert_eq!(content.facts.map(|facts| facts.version), version);
            assert_eq!(content.size, 120);
        }
    }
}

#[test]
fn a_refresh_of_a_deleted_or_pending_message_applies_nothing() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![
        MessageOp::Observe(observation("pending", &["INBOX"], 2)),
        import_op("gone", 2, None),
    ];
    let _ = mirror.apply(&c);
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::Tombstone {
        id: MessageId("gone".into()),
        evidence: DeletionEvidence::History { at: HistoryId(4) },
    }];
    let _ = mirror.apply(&c);
    let before = mirror.clone();
    let updates = [
        refreshed("pending", 120, 120, 1),
        refreshed("gone", 120, 120, 1),
        refreshed("never", 120, 120, 1),
    ];
    assert_eq!(mirror.refresh_facts(&updates), 0);
    assert_eq!(mirror, before, "no row, no entry, no new state");
}

#[test]
fn a_refresh_touches_only_the_facts() {
    let mut mirror = imported_with("a", None);
    let _ = mirror.admit_action(
        &ActionRequest::Messages {
            ids: vec![MessageId("a".into())],
            action: outbox::Action::Archive,
        },
        Timestamp(5),
    );
    let before = mirror.clone();
    assert_eq!(mirror.refresh_facts(&[refreshed("a", 120, 120, 1)]), 1);
    let (old, new) = (
        &before.messages[&MessageId("a".into())],
        &mirror.messages[&MessageId("a".into())],
    );
    assert_eq!(
        (&new.labels, new.checkpoint, new.unverified, &new.thread_id),
        (&old.labels, old.checkpoint, old.unverified, &old.thread_id)
    );
    let (Content::Imported(old), Content::Imported(new)) = (&old.content, &new.content) else {
        panic!("imported");
    };
    assert_eq!(
        (&new.blob, new.size, new.internal_date, &new.headers),
        (&old.blob, old.size, old.internal_date, &old.headers)
    );
    assert_eq!(mirror.intents, before.intents);
    assert_eq!(mirror.jobs, before.jobs);
    assert_eq!(mirror.record, before.record);
}

#[test]
fn a_refresh_records_one_entry_per_message_changed_in_one_state() {
    let mut mirror = claimed();
    let mut c = commit(&mirror);
    c.messages = vec![
        import_op("a", 2, None),
        import_op("b", 2, Some(MessageFacts::empty())),
        import_op("c", 2, None),
    ];
    let _ = mirror.apply(&c);
    let head = mirror.seq;
    let applied = mirror.refresh_facts(&[
        refreshed("a", 120, 120, 1),
        refreshed("b", 120, 120, 1),
        refreshed("c", 120, 120, 1),
    ]);
    assert_eq!(applied, 2, "b is current");
    assert_eq!(mirror.seq, StateSeq(head.0 + 1));
    let page = mirror.changes(head.into(), 100);
    let entries: Vec<(&Change, StateSeq)> = page
        .changes
        .iter()
        .map(|entry| (&entry.change, entry.state))
        .collect();
    let thread = ThreadId("t".into());
    assert_eq!(
        entries,
        [
            (
                &Change::FactsRefreshed {
                    id: MessageId("a".into()),
                    thread_id: thread.clone()
                },
                mirror.seq
            ),
            (
                &Change::FactsRefreshed {
                    id: MessageId("c".into()),
                    thread_id: thread
                },
                mirror.seq
            ),
        ]
    );
    assert!(page.changes.iter().all(|entry| {
        entry
            .content
            .as_ref()
            .and_then(|content| content.facts.as_ref())
            .is_some_and(|facts| facts.version == 1)
    }));
}

// ------------------------------------------------------------ label definitions

fn defined(id: &str, name: &str) -> Label {
    let kind = if id.starts_with("Label_") {
        crate::gmail::LabelKind::User
    } else {
        crate::gmail::LabelKind::System
    };
    Label::plain(LabelId(id.into()), name, kind)
}

fn listed(mirror: &mut AccountMirror, labels: &[&str], at: i64) {
    let mut c = commit(mirror);
    let removed = mirror
        .labels
        .iter()
        .filter(|label| !is_system_label(label) && !labels.contains(&label.id.0.as_str()))
        .map(|label| label.id.clone())
        .collect();
    c.labels = vec![LabelOp::ReplaceAll {
        labels: labels.iter().map(|id| defined(id, id)).collect(),
        generation: mirror.record.label_generation,
        removed,
        at: Timestamp(at),
    }];
    assert!(matches!(mirror.apply(&c), CommitOutcome::Applied { .. }));
}

fn entries(mirror: &AccountMirror) -> Vec<Change> {
    mirror
        .log
        .iter()
        .filter(|(seq, _)| *seq == mirror.seq)
        .map(|(_, change)| change.clone())
        .collect()
}

fn labels_of(mirror: &AccountMirror, id: &str) -> LabelSet {
    mirror.messages[&MessageId(id.into())].labels.clone()
}

const DAY: i64 = 24 * 60 * 60 * 1_000;

#[test]
fn a_removed_label_leaves_every_message_and_logs_each_change() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    applied(
        &mut mirror,
        vec![
            MessageOp::Observe(observation("a", &["INBOX", "Label_1"], 10)),
            MessageOp::Observe(observation("b", &["Label_1"], 10)),
            MessageOp::Observe(observation("c", &["INBOX"], 10)),
        ],
    );
    mirror
        .messages
        .get_mut(&MessageId("b".into()))
        .expect("b")
        .unverified = Some(HistoryId(12));
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(100),
    });
    assert_eq!(labels_of(&mirror, "a"), set(["INBOX"]));
    assert_eq!(labels_of(&mirror, "b"), set([]));
    assert_eq!(labels_of(&mirror, "c"), set(["INBOX"]));
    let b = &mirror.messages[&MessageId("b".into())];
    assert_eq!(
        (b.checkpoint, b.unverified),
        (Some(HistoryId(10)), Some(HistoryId(12))),
        "no checkpoint moves: an unverified row stays unverified"
    );
    let removed = |id: &str| Change::LabelsChanged {
        id: MessageId(id.into()),
        thread_id: ThreadId("t".into()),
        added: LabelSet::new(),
        removed: set(["Label_1"]),
    };
    assert_eq!(
        entries(&mirror),
        vec![Change::LabelDefinitionsChanged, removed("a"), removed("b")]
    );
    assert_eq!(
        mirror.label_definitions(),
        vec![defined("INBOX", "INBOX"), defined("UNREAD", "UNREAD")]
    );
    assert_eq!(
        mirror.record.deleted_labels,
        BTreeMap::from([(LabelId("Label_1".into()), Timestamp(100))])
    );
    // A history record of the same deletion changes nothing more.
    let mut c = commit(&mirror);
    c.messages = vec![MessageOp::PatchLabels {
        id: MessageId("a".into()),
        add: LabelSet::new(),
        remove: set(["Label_1"]),
        checkpoint: HistoryId(11),
    }];
    mirror.apply(&c);
    assert_eq!(labels_of(&mirror, "a"), set(["INBOX"]));
    assert!(entries(&mirror).is_empty());
}

#[test]
fn a_removed_label_drops_its_intents() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "STARRED", "Label_1"], 0);
    applied(
        &mut mirror,
        vec![
            MessageOp::Observe(observation("a", &["INBOX"], 1)),
            MessageOp::Observe(observation("b", &["INBOX"], 1)),
            MessageOp::Observe(observation("c", &["INBOX", "Label_1"], 1)),
        ],
    );
    let change = |ids: &[&str], add: &[&str], remove: &[&str]| ActionRequest::Messages {
        ids: ids.iter().map(|id| MessageId((*id).into())).collect(),
        action: outbox::Action::ChangeLabels(
            outbox::LabelDelta::new(
                add.iter().map(|l| LabelId((*l).into())).collect(),
                remove.iter().map(|l| LabelId((*l).into())).collect(),
            )
            .expect("a valid change"),
        ),
    };
    mirror.admit_action(&change(&["a"], &["Label_1", "STARRED"], &[]), Timestamp(0));
    mirror.admit_action(&change(&["b"], &["Label_1"], &[]), Timestamp(0));
    mirror.admit_action(&change(&["c"], &[], &["Label_1"]), Timestamp(0));
    // One delivered and one blocked: every state goes with the label.
    let key = |id: &str| (MessageId(id.into()), LabelId("Label_1".into()));
    mirror.intents.get_mut(&key("b")).expect("b").state = IntentState::Delivered {
        at: Timestamp(0),
        attempt: AttemptId(1),
    };
    mirror.intents.get_mut(&key("c")).expect("c").state =
        IntentState::Blocked(crate::retry::BlockingFailure {
            class: crate::retry::Blocking::Permanent,
            detail: String::new(),
        });
    listed(&mut mirror, &["INBOX", "UNREAD", "STARRED"], 5);
    assert_eq!(
        mirror
            .intents
            .keys()
            .map(|(m, l)| (m.0.as_str(), l.0.as_str()))
            .collect::<Vec<_>>(),
        [("a", "STARRED")]
    );
    let overlays: Vec<MessageId> = entries(&mirror)
        .into_iter()
        .filter_map(|change| match change {
            Change::OverlayChanged { id, .. } => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(overlays, ids(&["a", "b", "c"]));
    // b's delivery finds nothing to send; a's sends the star alone.
    let claimed_jobs = mirror
        .claim_jobs(mirror.record.epoch, 10, Timestamp(0), AttemptId(9))
        .expect("claim");
    let work: Vec<&ClaimedWork> = claimed_jobs
        .iter()
        .map(|job| &job.work)
        .filter(|work| matches!(work, ClaimedWork::Deliver(..)))
        .collect();
    assert!(matches!(
        work[0],
        ClaimedWork::Deliver(_, crate::jobs::Delivery::Send(group))
            if group.add == vec![LabelId("STARRED".into())]
    ));
    assert!(matches!(
        work[1],
        ClaimedWork::Deliver(_, crate::jobs::Delivery::Settled)
    ));
}

#[test]
fn an_observation_naming_a_deleted_label_is_stored_without_it() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    applied(
        &mut mirror,
        vec![MessageOp::Observe(observation("a", &["INBOX"], 10))],
    );
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(100),
    });
    // A fetch from before the deletion, and a replayed labelsAdded.
    applied(
        &mut mirror,
        vec![
            MessageOp::Observe(observation("a", &["INBOX", "Label_1"], 11)),
            MessageOp::PatchLabels {
                id: MessageId("a".into()),
                add: set(["Label_1", "STARRED"]),
                remove: LabelSet::new(),
                checkpoint: HistoryId(12),
            },
            MessageOp::MarkImported {
                observation: observation("b", &["Label_1"], 12),
                blob: BlobRef("b".into()),
                size: 1,
                internal_date: Timestamp(0),
                headers: Box::default(),
                facts: None,
            },
        ],
    );
    assert_eq!(labels_of(&mirror, "a"), set(["INBOX", "STARRED"]));
    assert_eq!(labels_of(&mirror, "b"), set([]));
    assert!(crate::invariants::check_state(&mirror).is_empty());
}

#[test]
fn a_listing_that_names_a_deleted_label_restores_it() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(100),
    });
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 200);
    assert!(mirror.record.deleted_labels.is_empty());
    assert_eq!(
        mirror.label_definitions(),
        vec![
            defined("INBOX", "INBOX"),
            defined("Label_1", "Label_1"),
            defined("UNREAD", "UNREAD")
        ]
    );
    applied(
        &mut mirror,
        vec![MessageOp::Observe(observation("a", &["Label_1"], 10))],
    );
    assert_eq!(labels_of(&mirror, "a"), set(["Label_1"]));
}

#[test]
fn the_deleted_memory_is_pruned_after_thirty_days() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(DAY),
    });
    listed(&mut mirror, &["INBOX", "UNREAD"], 30 * DAY);
    assert!(
        mirror
            .record
            .deleted_labels
            .contains_key(&LabelId("Label_1".into())),
        "29 days on"
    );
    listed(&mut mirror, &["INBOX", "UNREAD"], 31 * DAY + 1);
    assert!(mirror.record.deleted_labels.is_empty(), "past 30 days");
}

#[test]
fn a_listing_sent_before_a_local_label_write_is_not_applied() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_3"], 0);
    let sent_under = mirror.record.label_generation;
    mirror.record_label(&LabelOp::Upsert(defined("Label_2", "New")));
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_3".into()),
        at: Timestamp(10),
    });
    let mut stale = commit(&mirror);
    stale.labels = vec![LabelOp::ReplaceAll {
        labels: vec![
            defined("INBOX", "INBOX"),
            defined("Label_3", "Label_3"),
            defined("UNREAD", "UNREAD"),
        ],
        removed: set(["Label_2"]),
        generation: sent_under,
        at: Timestamp(20),
    }];
    assert!(matches!(
        mirror.apply(&stale),
        CommitOutcome::Applied { .. }
    ));
    assert!(entries(&mirror).is_empty());
    assert_eq!(
        mirror.label_definitions(),
        vec![
            defined("INBOX", "INBOX"),
            defined("Label_2", "New"),
            defined("UNREAD", "UNREAD")
        ],
        "the label just created stays, the one just deleted does not return"
    );
    assert!(
        mirror
            .record
            .deleted_labels
            .contains_key(&LabelId("Label_3".into()))
    );
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_2"], 30);
    assert_eq!(
        mirror.label_definitions(),
        vec![
            defined("INBOX", "INBOX"),
            defined("Label_2", "Label_2"),
            defined("UNREAD", "UNREAD")
        ],
        "a listing sent after the writes applies"
    );
}

#[test]
fn a_rename_changes_no_message_row() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    applied(
        &mut mirror,
        vec![MessageOp::Observe(observation("a", &["Label_1"], 10))],
    );
    let before = mirror.messages.clone();
    mirror.record_label(&LabelOp::Upsert(defined("Label_1", "Renamed")));
    assert_eq!(entries(&mirror), vec![Change::LabelDefinitionsChanged]);
    assert_eq!(mirror.messages, before);
    assert_eq!(
        mirror.label_definitions(),
        vec![
            defined("INBOX", "INBOX"),
            defined("Label_1", "Renamed"),
            defined("UNREAD", "UNREAD")
        ]
    );
}

#[test]
fn an_upsert_equal_to_the_stored_label_logs_nothing() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    let generation = mirror.record.label_generation;
    mirror.record_label(&LabelOp::Upsert(defined("Label_1", "Label_1")));
    assert!(entries(&mirror).is_empty());
    assert_eq!(mirror.record.label_generation, generation + 1);
}

#[test]
fn a_listing_without_the_system_labels_proves_nothing() {
    let mut mirror = claimed();
    listed(
        &mut mirror,
        &["INBOX", "SPAM", "UNREAD", "Label_1", "Label_2"],
        0,
    );
    applied(
        &mut mirror,
        vec![MessageOp::Observe(observation(
            "a",
            &["INBOX", "UNREAD", "Label_1"],
            10,
        ))],
    );
    let before = (mirror.label_definitions(), mirror.messages.clone());
    // Gmail answered with no labels, or a listing cut short: neither is
    // proof that what it lacks was deleted.
    for listing in [
        &[][..],
        &["INBOX", "Label_2"][..],
        &["SPAM", "UNREAD", "Label_2"][..],
    ] {
        listed(&mut mirror, listing, 5);
        assert!(entries(&mirror).is_empty(), "{listing:?}");
        assert_eq!(
            (mirror.label_definitions(), mirror.messages.clone()),
            before,
            "{listing:?}"
        );
        assert!(mirror.record.deleted_labels.is_empty(), "{listing:?}");
    }
    assert!(complete_listing(&[
        defined("INBOX", "INBOX"),
        defined("UNREAD", "UNREAD")
    ]));
    assert!(!complete_listing(&[defined("Label_1", "Label_1")]));
}

#[test]
fn a_system_label_is_never_forgotten() {
    let mut mirror = claimed();
    // YELLOW_STAR is not a fixed id: its kind says it is Gmail's.
    let mut c = commit(&mirror);
    c.labels = vec![LabelOp::ReplaceAll {
        labels: vec![
            defined("INBOX", "INBOX"),
            defined("UNREAD", "UNREAD"),
            defined("YELLOW_STAR", "YELLOW_STAR"),
            defined("Label_1", "Label_1"),
        ],
        generation: 0,
        removed: LabelSet::new(),
        at: Timestamp(0),
    }];
    mirror.apply(&c);
    applied(
        &mut mirror,
        vec![MessageOp::Observe(observation(
            "a",
            &["INBOX", "IMPORTANT", "YELLOW_STAR"],
            10,
        ))],
    );
    for id in ["IMPORTANT", "YELLOW_STAR"] {
        mirror.record_label(&LabelOp::Remove {
            id: LabelId(id.into()),
            at: Timestamp(1),
        });
    }
    // A complete listing lacking it: still Gmail's own.
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 2);
    assert_eq!(
        labels_of(&mirror, "a"),
        set(["IMPORTANT", "INBOX", "YELLOW_STAR"])
    );
    assert!(mirror.record.deleted_labels.is_empty());
}

#[test]
fn a_late_upsert_does_not_bring_a_deleted_label_back() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    // A patch answered 200, a concurrent delete recorded first, then
    // the patch's answer lands.
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(10),
    });
    mirror.record_label(&LabelOp::Upsert(defined("Label_1", "Renamed")));
    assert!(entries(&mirror).is_empty());
    assert_eq!(
        mirror.label_definitions(),
        vec![defined("INBOX", "INBOX"), defined("UNREAD", "UNREAD")]
    );
    assert!(
        mirror
            .record
            .deleted_labels
            .contains_key(&LabelId("Label_1".into()))
    );
    // Only a listing restores it.
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 20);
    assert!(mirror.record.deleted_labels.is_empty());
}

#[test]
fn a_finishing_reconciliation_lists_no_deleted_label() {
    let mut mirror = claimed();
    listed(&mut mirror, &["INBOX", "UNREAD", "Label_1"], 0);
    // A row the listing created: its labels come from the scopes it was
    // listed in, one of them a label deleted before the finish.
    let listing = |scope: ListScope| MessageOp::Listed {
        id: MessageId("n".into()),
        thread_id: ThreadId("t".into()),
        scope,
        baseline: HistoryId(50),
    };
    applied(
        &mut mirror,
        vec![
            listing(ListScope::All),
            listing(ListScope::Label(LabelId("INBOX".into()))),
            listing(ListScope::Label(LabelId("Label_1".into()))),
        ],
    );
    mirror.record_label(&LabelOp::Remove {
        id: LabelId("Label_1".into()),
        at: Timestamp(10),
    });
    applied(
        &mut mirror,
        vec![MessageOp::FinishReconcile {
            baseline: HistoryId(50),
        }],
    );
    assert_eq!(labels_of(&mirror, "n"), set(["INBOX"]));
    assert!(crate::invariants::check_state(&mirror).is_empty());
}

#[test]
fn claim_rejects_epoch_overflow_without_panicking() {
    let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
    mirror.record.epoch = Epoch(u64::MAX);
    assert_eq!(
        mirror.claim(ENGINE_VERSION),
        Err(Rejection::InvalidTransition)
    );
}

#[test]
fn reconcile_commits_abandon_active_audit_progress() {
    let mut mirror = AccountMirror::new(AccountId("a@example.com".into()), 1);
    mirror.claim(ENGINE_VERSION).expect("claim");
    mirror.record.cursor = Some(HistoryId(10));
    mirror.record.sync = SyncState::Live;
    mirror.record.audit_progress = Some(AuditProgress::Listing(crate::ids::PageToken("p1".into())));

    let mut c = commit(&mirror);
    c.sync = Some(SyncState::Reconciling(
        crate::reconcile::ReconcileProgress::begin(
            crate::reconcile::ReconcileReason::HistoryExpired,
        ),
    ));
    assert!(matches!(mirror.apply(&c), CommitOutcome::Applied { .. }));
    assert_eq!(
        mirror.record.audit_progress,
        Some(AuditProgress::Cleanup {
            after: None,
            complete: false
        })
    );
}

fn finish_reconcile_commit(mirror: &AccountMirror, baseline: u64, due_at: i64) -> Commit {
    let mut finish = commit(mirror);
    finish.job_plan.priority = Priority::Backfill;
    finish.job_plan.import_due_at = Timestamp(due_at);
    finish.job_plan.verify_due_at = Timestamp(due_at);
    finish.messages = vec![MessageOp::FinishReconcile {
        baseline: HistoryId(baseline),
    }];
    finish.cursor = Some(CursorMove {
        expected: mirror.record.cursor,
        to: HistoryId(baseline),
    });
    finish.sync = Some(SyncState::Live);
    finish
}

fn mark_imported_commit(
    mirror: &AccountMirror,
    claim: JobClaim,
    id: &str,
    labels: &[&str],
    checkpoint: u64,
    blob: &str,
) -> Commit {
    let mut c = commit(mirror);
    c.claim = Some(claim.clone());
    c.messages = vec![MessageOp::MarkImported {
        observation: observation(id, labels, checkpoint),
        blob: BlobRef(blob.into()),
        size: 10,
        internal_date: Timestamp(0),
        headers: Box::default(),
        facts: None,
    }];
    c.jobs = vec![JobOp::Finish {
        claim,
        outcome: JobOutcome::Done,
    }];
    c
}

#[test]
fn finish_reconcile_fences_running_verify_for_older_message() {
    let mut mirror = claimed();
    let m = MessageId("m".into());
    let mut seed = commit(&mirror);
    seed.messages = vec![MessageOp::Observe(observation("m", &["INBOX"], 50))];
    seed.jobs = vec![JobOp::Enqueue(NewJob {
        kind: JobKind::Verify(m.clone()),
        priority: Priority::Live,
        due_at: Timestamp(0),
    })];
    assert!(matches!(mirror.apply(&seed), CommitOutcome::Applied { .. }));

    // Claim Verify(m) under attempt_1 before reconciliation finishes.
    let epoch = mirror.record.epoch;
    let verify_claim = mirror
        .claim_jobs(epoch, 10, Timestamp(0), AttemptId(1))
        .expect("claim")
        .into_iter()
        .find(|j| j.kind() == JobKind::Verify(m.clone()))
        .expect("verify claimed")
        .claim();
    assert_eq!(
        mirror.jobs[&JobKind::Verify(m.clone())].state,
        JobState::Running(AttemptId(1))
    );

    // FinishReconcile advances baseline to 100; Verify(m) must be fenced back to Ready.
    let before = mirror.clone();
    let finish = finish_reconcile_commit(&mirror, 100, 10);
    let outcome = mirror.apply(&finish);
    assert!(matches!(outcome, CommitOutcome::Applied { .. }));
    assert!(crate::invariants::check_commit(&before, &mirror, &finish, &outcome).is_empty());
    assert_eq!(
        mirror.jobs[&JobKind::Verify(m.clone())].state,
        JobState::Ready {
            due_at: Timestamp(10)
        }
    );
    assert_eq!(
        mirror.jobs[&JobKind::Verify(m.clone())].priority,
        Priority::Live,
        "resetting a running job must not lower its priority"
    );
    assert_eq!(mirror.messages[&m].unverified, Some(HistoryId(50)));

    // Stale pre-reconciliation Verify(m) commit under attempt_1 must be rejected.
    let mut stale = commit(&mirror);
    stale.claim = Some(verify_claim.clone());
    stale.messages = vec![MessageOp::Observe(observation("m", &["INBOX"], 50))];
    stale.jobs = vec![JobOp::Finish {
        claim: verify_claim,
        outcome: JobOutcome::Done,
    }];
    assert_eq!(
        mirror.apply(&stale),
        CommitOutcome::Rejected(Rejection::StaleClaim)
    );
    assert_eq!(
        mirror.jobs[&JobKind::Verify(m.clone())].state,
        JobState::Ready {
            due_at: Timestamp(10)
        }
    );
    assert_eq!(mirror.messages[&m].unverified, Some(HistoryId(50)));

    // Re-claiming Verify(m) under attempt_2 succeeds and settles fresh labels.
    let fresh_claim = mirror
        .claim_jobs(epoch, 10, Timestamp(10), AttemptId(2))
        .expect("re-claim")
        .into_iter()
        .find(|j| j.kind() == JobKind::Verify(m.clone()))
        .expect("verify re-claimed")
        .claim();
    let mut fresh = commit(&mirror);
    fresh.claim = Some(fresh_claim.clone());
    fresh.messages = vec![MessageOp::Observe(observation("m", &["TRASH"], 105))];
    fresh.jobs = vec![JobOp::Finish {
        claim: fresh_claim,
        outcome: JobOutcome::Done,
    }];
    assert!(matches!(
        mirror.apply(&fresh),
        CommitOutcome::Applied { .. }
    ));
    assert_eq!(mirror.messages[&m].labels, set(["TRASH"]));
    assert_eq!(mirror.messages[&m].checkpoint, Some(HistoryId(105)));
    assert_eq!(mirror.messages[&m].unverified, None);
    assert!(!mirror.jobs.contains_key(&JobKind::Verify(m)));
}

#[test]
fn finish_reconcile_fences_running_import_for_listed_message() {
    let mut mirror = claimed();
    let m = MessageId("m".into());
    let mut seed = commit(&mirror);
    seed.messages = vec![
        MessageOp::Listed {
            id: m.clone(),
            thread_id: ThreadId("t".into()),
            scope: ListScope::All,
            baseline: HistoryId(100),
        },
        MessageOp::Listed {
            id: m.clone(),
            thread_id: ThreadId("t".into()),
            scope: ListScope::Label(LabelId("TRASH".into())),
            baseline: HistoryId(100),
        },
    ];
    assert!(matches!(mirror.apply(&seed), CommitOutcome::Applied { .. }));
    assert_eq!(mirror.messages[&m].checkpoint, None);
    assert_eq!(mirror.messages[&m].unverified, Some(HistoryId(0)));

    // Raise priority to Foreground and claim Import(m) under attempt_1.
    let _ = mirror.prioritise(std::slice::from_ref(&m), Timestamp(0));
    let epoch = mirror.record.epoch;
    let [claimed_import] = mirror
        .claim_jobs(epoch, 1, Timestamp(0), AttemptId(1))
        .expect("claim")
        .try_into()
        .expect("one import job");
    assert_eq!(claimed_import.kind(), JobKind::Import(m.clone()));

    // FinishReconcile writes provisional {TRASH} and must fence the running Import(m).
    let before = mirror.clone();
    let finish = finish_reconcile_commit(&mirror, 100, 20);
    let outcome = mirror.apply(&finish);
    assert!(matches!(outcome, CommitOutcome::Applied { .. }));
    assert!(crate::invariants::check_commit(&before, &mirror, &finish, &outcome).is_empty());
    assert_eq!(mirror.messages[&m].labels, set(["TRASH"]));
    assert_eq!(mirror.messages[&m].checkpoint, None);
    assert_eq!(
        mirror.jobs[&JobKind::Import(m.clone())].state,
        JobState::Ready {
            due_at: Timestamp(20)
        }
    );
    assert_eq!(
        mirror.jobs[&JobKind::Import(m.clone())].priority,
        Priority::Foreground,
        "resetting a running Import must preserve its priority"
    );

    // Delayed pre-reconciliation MarkImported({INBOX}, 50) under attempt_1 must be rejected.
    let stale = mark_imported_commit(&mirror, claimed_import.claim(), "m", &["INBOX"], 50, "old");
    assert_eq!(
        mirror.apply(&stale),
        CommitOutcome::Rejected(Rejection::StaleClaim)
    );
    assert_eq!(mirror.messages[&m].labels, set(["TRASH"]));
    assert_eq!(mirror.messages[&m].checkpoint, None);
    assert_eq!(mirror.messages[&m].unverified, Some(HistoryId(0)));
    assert_eq!(mirror.messages[&m].content, Content::Pending);
    assert_eq!(
        mirror.jobs[&JobKind::Import(m.clone())].state,
        JobState::Ready {
            due_at: Timestamp(20)
        }
    );

    // Re-claiming Import(m) under attempt_2 succeeds and settles fresh labels.
    let [reclaimed] = mirror
        .claim_jobs(epoch, 1, Timestamp(20), AttemptId(2))
        .expect("re-claim")
        .try_into()
        .expect("one import job");
    let fresh = mark_imported_commit(&mirror, reclaimed.claim(), "m", &["TRASH"], 105, "new");
    assert!(matches!(
        mirror.apply(&fresh),
        CommitOutcome::Applied { .. }
    ));
    assert_eq!(mirror.messages[&m].labels, set(["TRASH"]));
    assert_eq!(mirror.messages[&m].checkpoint, Some(HistoryId(105)));
    assert_eq!(mirror.messages[&m].unverified, None);
    assert!(matches!(mirror.messages[&m].content, Content::Imported(_)));
    assert!(!mirror.jobs.contains_key(&JobKind::Import(m)));
}

#[test]
fn finish_reconcile_only_fences_fetch_jobs_for_older_rows() {
    let mut mirror = claimed();
    let older = MessageId("older".into());
    let newer = MessageId("newer".into());
    let mut seed = commit(&mirror);
    seed.messages = vec![
        MessageOp::Observe(observation("older", &["INBOX"], 50)),
        MessageOp::Observe(observation("newer", &["INBOX"], 100)),
    ];
    seed.jobs = vec![JobOp::Enqueue(NewJob {
        kind: JobKind::Verify(newer.clone()),
        priority: Priority::Live,
        due_at: Timestamp(0),
    })];
    assert!(matches!(mirror.apply(&seed), CommitOutcome::Applied { .. }));
    // Admit an action on `older` so Deliver(older) is also queued.
    mirror.admit_action(
        &ActionRequest::Messages {
            ids: vec![older.clone()],
            action: crate::outbox::Action::SetStar(crate::outbox::StarState::Starred),
        },
        Timestamp(0),
    );
    let epoch = mirror.record.epoch;
    let claimed_jobs = mirror
        .claim_jobs(epoch, 10, Timestamp(0), AttemptId(1))
        .expect("claim");
    assert_eq!(claimed_jobs.len(), 4);

    let before = mirror.clone();
    let finish = finish_reconcile_commit(&mirror, 100, 30);
    let outcome = mirror.apply(&finish);
    assert!(matches!(outcome, CommitOutcome::Applied { .. }));
    assert!(crate::invariants::check_commit(&before, &mirror, &finish, &outcome).is_empty());

    // `older` (< baseline): Import is fenced, Verify is enqueued Ready, Deliver stays Running.
    assert_eq!(
        mirror.jobs[&JobKind::Import(older.clone())].state,
        JobState::Ready {
            due_at: Timestamp(30)
        }
    );
    assert_eq!(
        mirror.jobs[&JobKind::Verify(older.clone())].state,
        JobState::Ready {
            due_at: Timestamp(30)
        }
    );
    assert_eq!(
        mirror.jobs[&JobKind::Deliver(older)].state,
        JobState::Running(AttemptId(1)),
        "Deliver is not a label-settling fetch and must not be reset"
    );

    // `newer` (>= baseline): running Import and Verify stay Running untouched.
    assert_eq!(
        mirror.jobs[&JobKind::Import(newer.clone())].state,
        JobState::Running(AttemptId(1))
    );
    assert_eq!(
        mirror.jobs[&JobKind::Verify(newer)].state,
        JobState::Running(AttemptId(1))
    );
}
