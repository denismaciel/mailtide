//! Behaviour every store must show, as a reusable suite.
//!
//! Covers atomic commits, epoch/version/cursor fencing, conditional message
//! operations (checkpoints, tombstones, unknown ids), job claims by attempt,
//! and the change log. Each case runs against a fresh store from the factory.

use std::future::Future;

use mailtide::audit::{AuditOutcome, AuditProgress, AuditReport, AuditRequest, AuditStep};
use mailtide::commit::{
    Commit, CommitOutcome, CursorMove, DeletionEvidence, JobPlan, LabelOp, MessageOp, Rejection,
};
use mailtide::gmail::{
    HeaderFacts, Label, LabelColor, LabelKind, LabelListVisibility, MessageFacts,
    MessageListVisibility, MessageObservation,
};
use mailtide::ids::{
    AccountId, BlobRef, CommitId, ENGINE_VERSION, EngineVersion, HistoryId, LabelId, MessageId,
    PageToken, ThreadId, Timestamp,
};
use mailtide::jobs::{AttemptId, FOREGROUND_IMPORT_CAP, JobKind, JobOp, JobOutcome, Prioritised};
use mailtide::labels::{LabelSet, set};
use mailtide::mirror::{FactsUpdate, Located, MessageView};
use mailtide::outbox::{Action, ActionRequest, IntentOp, ReadState};
use mailtide::quota::Priority;
use mailtide::revision::{
    AckOutcome, Change, ChangeEntry, ChangeFeed, ConsumerName, FeedCursor, FeedPosition, Retention,
    StateSeq,
};
use mailtide::state::StoreSnapshot;
use mailtide::thread::ThreadView;

use crate::{Store, StoreError};

/// The outcome of one conformance case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaseResult {
    /// The case.
    pub name: &'static str,
    /// `None` if it passed, else why it failed.
    pub failure: Option<String>,
}

type CaseFn<S> =
    for<'a> fn(&'a S) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;

/// Run every case against fresh stores from `make`.
pub async fn run<S, F, Fut>(make: F) -> Vec<CaseResult>
where
    S: Store,
    F: Fn() -> Fut,
    Fut: Future<Output = Result<S, StoreError>>,
{
    let mut cases: Vec<(&'static str, CaseFn<S>)> = vec![
        ("claims bump the epoch and fence older writers", |s| {
            Box::pin(epoch_fencing(s))
        }),
        ("older engine versions can't claim", |s| {
            Box::pin(version_fencing(s))
        }),
        (
            "cursor moves only from the expected value, atomically",
            |s| Box::pin(cursor_fencing(s)),
        ),
        ("older observations never overwrite newer ones", |s| {
            Box::pin(checkpoints(s))
        }),
        ("tombstones are final", |s| Box::pin(tombstones(s))),
        ("unknown label patches enqueue verification", |s| {
            Box::pin(unknown_patch(s))
        }),
        ("job results apply only while the claim holds", |s| {
            Box::pin(claims(s))
        }),
        ("the change log pages in order", |s| Box::pin(change_log(s))),
        ("submission transitions and imports are atomic", |s| {
            Box::pin(submissions(s))
        }),
        ("claims from an older epoch are refused", |s| {
            Box::pin(stale_claims(s))
        }),
        (
            "actions overlay, deliver, and settle on confirmation",
            |s| Box::pin(actions(s)),
        ),
        ("thread actions reach every non-draft message", |s| {
            Box::pin(thread_actions(s))
        }),
        ("unverified labels wait for a fresh full observation", |s| {
            Box::pin(unverified(s))
        }),
        ("the feed records what each commit changed", |s| {
            Box::pin(feed_records_changes(s))
        }),
        (
            "compaction makes older states too old; ids enumerate the mirror",
            |s| Box::pin(compaction(s)),
        ),
        ("admitted actions survive a newer engine's claim", |s| {
            Box::pin(admission_is_unfenced(s))
        }),
        ("status reads without claiming", |s| {
            Box::pin(status_does_not_claim(s))
        }),
        ("account_head matches status without claiming", |s| {
            Box::pin(account_head_matches_status(s))
        }),
        ("resume restores a blocked account", |s| {
            Box::pin(resume_restores(s))
        }),
        ("forget removes an account and fences its engine", |s| {
            Box::pin(forget_fences(s))
        }),
        (
            "blocking wraps the stored state, not the engine's view",
            |s| Box::pin(block_wraps_stored_state(s)),
        ),
        ("claims follow priority, then due time, then kind", |s| {
            Box::pin(claim_order(s))
        }),
        ("claims report when the next ready job is due", |s| {
            Box::pin(claims_report_next_due(s))
        }),
        ("only tracked accounts are mirrored", |s| {
            Box::pin(tracking(s))
        }),
        ("claims skip classes below the floor", |s| {
            Box::pin(claims_respect_the_floor(s))
        }),
        ("label definitions read back as last synced", |s| {
            Box::pin(label_definitions(s))
        }),
    ];
    cases.extend(prioritise_cases());
    cases.extend(feed_page_cases());
    cases.extend(thread_cases());
    cases.extend(isolation_cases());
    cases.extend(consumer_cases());
    cases.extend(search_cases());
    cases.extend(message_facts_cases().into_iter().chain(draft_cases()));
    cases.extend(label_edit_cases().into_iter().chain(purge_cases()));
    cases.extend(audit_cases().into_iter().chain(parity_cases()));
    let mut results = Vec::new();
    for (name, case) in cases {
        let failure = match make().await {
            Ok(store) => case(&store).await.err(),
            Err(error) => Some(format!("store setup failed: {error:?}")),
        };
        results.push(CaseResult { name, failure });
    }
    results
}

/// The cases of `Store::prioritise`.
fn prioritise_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("prioritise raises queued imports to Foreground", |s| {
            Box::pin(prioritise_raises_queued_imports(s))
        }),
        ("prioritise needs no epoch", |s| {
            Box::pin(prioritise_is_unfenced(s))
        }),
        ("prioritise reports the ids it could not raise", |s| {
            Box::pin(prioritise_reports_what_it_could_not_raise(s))
        }),
        ("prioritise keeps a failed import's backoff", |s| {
            Box::pin(prioritise_keeps_a_failed_imports_backoff(s))
        }),
        ("a running claim finishes after prioritise", |s| {
            Box::pin(prioritise_survives_a_running_claim(s))
        }),
        ("prioritise stops at the Foreground import cap", |s| {
            Box::pin(prioritise_respects_the_foreground_cap(s))
        }),
        ("prioritise writes nothing to the feed", |s| {
            Box::pin(prioritise_leaves_the_feed_alone(s))
        }),
    ]
}

/// The cases of the store methods a purge uses.
fn purge_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![(
        "recorded deletions are unfenced tombstones; ids page by exact label",
        |s| Box::pin(recorded_deletions_and_ids_by_label(s)),
    )]
}

/// The cases of feed pages bounded by their limit.
fn feed_page_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("change pages split inside a commit at the limit", |s| {
            Box::pin(pages_split_inside_a_commit(s))
        }),
        ("commit positions read as before", |s| {
            Box::pin(commit_positions_read_as_before(s))
        }),
        ("compaction keeps the commit a reader is inside", |s| {
            Box::pin(compaction_keeps_a_commit_a_reader_is_inside(s))
        }),
        ("a split read survives writes between pages", |s| {
            Box::pin(a_split_read_survives_writes_between_pages(s))
        }),
        ("a large commit arrives in bounded, hydrated pages", |s| {
            Box::pin(a_large_commit_arrives_in_bounded_pages(s))
        }),
        ("a page hydrates only its own imports", |s| {
            Box::pin(a_page_hydrates_only_its_own_imports(s))
        }),
    ]
}

/// The cases of consumer cursors and the compaction that waits for them.
fn consumer_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("compaction waits for the slowest consumer", |s| {
            Box::pin(compaction_waits_for_the_slowest_consumer(s))
        }),
        ("compaction without consumers is unchanged", |s| {
            Box::pin(compaction_without_consumers_is_unchanged(s))
        }),
        ("an explicit bound cannot pass a live consumer", |s| {
            Box::pin(an_explicit_bound_cannot_pass_a_live_consumer(s))
        }),
        ("an idle consumer is cut off after max_idle", |s| {
            Box::pin(an_idle_consumer_is_cut_off_after_max_idle(s))
        }),
        ("a caught-up consumer survives a quiet period", |s| {
            Box::pin(a_caught_up_consumer_survives_a_quiet_period(s))
        }),
        ("a lost consumer can start again", |s| {
            Box::pin(a_lost_consumer_can_start_again(s))
        }),
        ("a dropped consumer stops holding the log", |s| {
            Box::pin(a_dropped_consumer_stops_holding_the_log(s))
        }),
        ("acks are unfenced and never touch the mirror", |s| {
            Box::pin(acks_are_unfenced_and_never_touch_the_mirror(s))
        }),
        (
            "forget removes cursors; a new generation starts clean",
            |s| Box::pin(forget_removes_cursors_and_a_new_generation_starts_clean(s)),
        ),
        ("a consumer inside a commit keeps it", |s| {
            Box::pin(a_consumer_inside_a_commit_keeps_it(s))
        }),
    ]
}

/// The cases of `Store::locate`, which search reads.
fn search_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("locate tells rows, tombstones and unknown ids apart", |s| {
            Box::pin(locate(s))
        }),
    ]
}

/// The cases of message facts (SPEC §4, §10.3).
fn message_facts_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("imported entries carry the stored envelope", |s| {
            Box::pin(imports_carry_envelopes(s))
        }),
        ("content written without facts reads back", |s| {
            Box::pin(content_written_without_facts_reads_back(s))
        }),
        ("a facts refresh is conditional and atomic", |s| {
            Box::pin(a_facts_refresh_is_conditional_and_atomic(s))
        }),
        (
            "a facts refresh is not fenced and does not supersede",
            |s| Box::pin(a_facts_refresh_is_not_fenced_and_does_not_supersede(s)),
        ),
        (
            "import and refresh entries carry the current content",
            |s| Box::pin(import_and_refresh_entries_carry_the_current_content(s)),
        ),
    ]
}

/// The cases of the draft index (SPEC §7a).
fn draft_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        (
            "draft rows survive, fence older listings and settle sends",
            |s| Box::pin(draft_rows(s)),
        ),
        ("the draft listing is one account-level job", |s| {
            Box::pin(draft_refresh_job(s))
        }),
        (
            "two sends of one draft begun at once have one winner",
            |s| Box::pin(racing_sends(s)),
        ),
        (
            "drafts_for_threads returns matching drafts in id order with Message-ID",
            |s| Box::pin(drafts_for_threads_lookup(s)),
        ),
        (
            "send end changed clears or refreshes stale tracking_id across stores",
            |s| Box::pin(draft_send_end_changed_tracking_id(s)),
        ),
    ]
}

/// The cases of label attributes and local label writes.
fn label_edit_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("label proof order follows first definition", |s| {
            Box::pin(label_definition_order(s))
        }),
        (
            "label refreshes persist their time; unchanged ones log nothing",
            |s| Box::pin(label_refreshes(s)),
        ),
        (
            "label attributes round-trip; local label writes record, fence and strip",
            |s| Box::pin(label_attributes_and_writes(s)),
        ),
        (
            "removing a label finds exactly the rows that carry it",
            |s| Box::pin(removing_a_label_finds_exactly_the_rows_that_carry_it(s)),
        ),
        ("a listing without the system labels changes nothing", |s| {
            Box::pin(an_incomplete_listing_changes_nothing(s))
        }),
    ]
}

async fn label_definition_order<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    for (id, name) in [
        ("Label_z", "Oldest"),
        ("Label_b", "Second"),
        ("Label_z", "Renamed"),
    ] {
        let label = Label::plain(LabelId(id.into()), name, LabelKind::User);
        store
            .record_label(&snapshot.account, &LabelOp::Upsert(label))
            .await
            .map_err(|e| format!("{e:?}"))?;
    }
    let ids = store
        .user_labels_oldest_first(&snapshot.account)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        ids == [LabelId("Label_z".into()), LabelId("Label_b".into())],
        "a rename must not change the original definition order",
    )
}

fn account() -> AccountId {
    AccountId("conformance@example.com".into())
}

fn plan() -> JobPlan {
    JobPlan {
        priority: Priority::Live,
        import_due_at: Timestamp(0),
        draft_import_due_at: Timestamp(0),
        verify_due_at: Timestamp(0),
        cleanup_due_at: Timestamp(0),
        deliver_due_at: Timestamp(0),
        confirm_due_at: Timestamp(0),
        draft_refresh_due_at: Timestamp(0),
    }
}

fn commit(snapshot: &StoreSnapshot, seq: u64) -> Commit {
    Commit {
        id: CommitId {
            epoch: snapshot.epoch,
            seq,
        },
        account: snapshot.account.clone(),
        epoch: snapshot.epoch,
        account_generation: snapshot.account_generation,
        engine_version: snapshot.engine_version,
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

/// The import of `id` with header facts derived from it.
fn import(id: &str, labels: &[&str], checkpoint: u64) -> MessageOp {
    import_in("t", id, labels, checkpoint, 1_700_000_000_000)
}

/// The import of `id` into `thread`, dated `date`.
fn import_in(thread: &str, id: &str, labels: &[&str], checkpoint: u64, date: i64) -> MessageOp {
    MessageOp::MarkImported {
        observation: MessageObservation {
            id: MessageId(id.into()),
            thread_id: ThreadId(thread.into()),
            labels: set(labels.iter().copied()),
            checkpoint: HistoryId(checkpoint),
        },
        blob: BlobRef(format!("{id}.eml")),
        size: 100,
        internal_date: Timestamp(date),
        headers: Box::new(HeaderFacts {
            rfc822_message_id: Some(format!("<{id}@example.com>")),
            from: Some(format!("{id}@example.com")),
            subject: Some(format!("Subject {id}")),
            ..HeaderFacts::default()
        }),
        facts: Some(Box::new(facts_of(id))),
    }
}

/// Facts an extractor could have found in `id`'s raw content.
fn facts_of(id: &str) -> MessageFacts {
    MessageFacts {
        sender_email: Some(format!("{id}@example.com")),
        list_id: Some("news.example.com".into()),
        ..MessageFacts::empty()
    }
}

fn observe(id: &str, labels: &[&str], checkpoint: u64) -> MessageOp {
    observe_in("t", id, labels, checkpoint)
}

fn observe_in(thread: &str, id: &str, labels: &[&str], checkpoint: u64) -> MessageOp {
    MessageOp::Observe(MessageObservation {
        id: MessageId(id.into()),
        thread_id: ThreadId(thread.into()),
        labels: set(labels.iter().copied()),
        checkpoint: HistoryId(checkpoint),
    })
}

/// The generation conformance accounts are tracked as.
const GENERATION: u64 = 1;

/// Track the account (idempotent), then claim it.
async fn claim<S: Store>(store: &S) -> Result<StoreSnapshot, String> {
    store
        .track(&account(), GENERATION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    store
        .claim(&account(), ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn apply<S: Store>(store: &S, commit: &Commit) -> Result<CommitOutcome, String> {
    store.apply(commit).await.map_err(|e| format!("{e:?}"))
}

fn expect(condition: bool, message: &str) -> Result<(), String> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned())
    }
}

async fn epoch_fencing<S: Store>(store: &S) -> Result<(), String> {
    let first = claim(store).await?;
    let second = claim(store).await?;
    expect(second.epoch > first.epoch, "a claim must bump the epoch")?;
    let outcome = apply(store, &commit(&first, 0)).await?;
    expect(
        outcome == CommitOutcome::Rejected(Rejection::StaleEpoch),
        "an older epoch must be rejected",
    )?;
    let outcome = apply(store, &commit(&second, 0)).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { .. }),
        "the current epoch must apply",
    )
}

async fn version_fencing<S: Store>(store: &S) -> Result<(), String> {
    claim(store).await?;
    let older = EngineVersion(ENGINE_VERSION.0.saturating_sub(1));
    if older == ENGINE_VERSION {
        return Ok(());
    }
    let result = store.claim(&account(), older).await;
    expect(
        result == Err(StoreError::Rejected(Rejection::StaleVersion)),
        "an older engine version must not claim",
    )
}

async fn cursor_fencing<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut wrong = commit(&snapshot, 0);
    wrong.cursor = Some(CursorMove {
        expected: Some(HistoryId(1)),
        to: HistoryId(2),
    });
    wrong.messages = vec![observe("a", &["INBOX"], 1)];
    let outcome = apply(store, &wrong).await?;
    expect(
        outcome == CommitOutcome::Rejected(Rejection::CursorMismatch),
        "a wrong expected cursor must be rejected",
    )?;
    // A cursor alone would contradict the bootstrapping lifecycle.
    let mut contradictory = commit(&snapshot, 1);
    contradictory.cursor = Some(CursorMove {
        expected: snapshot.cursor,
        to: HistoryId(2),
    });
    expect(
        apply(store, &contradictory).await?
            == CommitOutcome::Rejected(Rejection::InvalidTransition),
        "a cursor without leaving bootstrapping must be refused",
    )?;
    // The first cursor arrives with the move to Live, as reconciliation
    // finishes.
    let mut right = commit(&snapshot, 2);
    right.cursor = Some(CursorMove {
        expected: snapshot.cursor,
        to: HistoryId(2),
    });
    right.sync = Some(mailtide::state::SyncState::Live);
    let outcome = apply(store, &right).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { .. }),
        "the expected cursor must apply",
    )?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        !page
            .changes
            .iter()
            .any(|entry| entry.change.message() == Some(&MessageId("a".into()))),
        "a rejected commit must not change anything",
    )?;
    let after = claim(store).await?;
    expect(
        after.cursor == Some(HistoryId(2)),
        "the cursor must be stored",
    )
}

async fn checkpoints<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX"], 20), observe("a", &["SPAM"], 10)];
    let outcome = apply(store, &c).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { skipped: 1, .. }),
        "the older observation must be skipped",
    )
}

async fn tombstones<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        MessageOp::Tombstone {
            id: MessageId("a".into()),
            evidence: DeletionEvidence::History { at: HistoryId(30) },
        },
        observe("a", &["INBOX"], 40),
    ];
    let outcome = apply(store, &c).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { skipped: 1, .. }),
        "an observation of a tombstoned message must be skipped",
    )?;
    let jobs = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    expect(
        !jobs
            .iter()
            .any(|job| job.kind() == JobKind::Import(MessageId("a".into()))),
        "a tombstoned message must not be imported",
    )
}

async fn unknown_patch<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![MessageOp::PatchLabels {
        id: MessageId("x".into()),
        add: set(["STARRED"]),
        remove: LabelSet::new(),
        checkpoint: HistoryId(5),
    }];
    apply(store, &c).await?;
    let jobs = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    expect(
        jobs.iter()
            .any(|job| job.kind() == JobKind::Verify(MessageId("x".into()))),
        "an unknown message must get a verification job",
    )
}

async fn claims<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX"], 1)];
    apply(store, &c).await?;
    let jobs = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(7),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    let job = jobs.first().ok_or("the import must be claimable")?;
    let again = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(8),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    expect(again.is_empty(), "a running job must not be claimed twice")?;
    let mut stale = commit(&snapshot, 1);
    stale.claim = Some(mailtide::jobs::JobClaim {
        kind: job.kind().clone(),
        attempt: AttemptId(99),
    });
    stale.jobs = vec![JobOp::Finish {
        claim: stale.claim.clone().ok_or("claim")?,
        outcome: JobOutcome::Done,
    }];
    let outcome = apply(store, &stale).await?;
    expect(
        outcome == CommitOutcome::Rejected(Rejection::StaleClaim),
        "a stale claim must be rejected",
    )?;
    let mut done = commit(&snapshot, 2);
    done.claim = Some(job.claim());
    done.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    let outcome = apply(store, &done).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { .. }),
        "the current claim must apply",
    )
}

async fn change_log<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    for (seq, id) in ["a", "b", "c"].iter().enumerate() {
        let mut c = commit(&snapshot, seq as u64);
        c.messages = vec![observe(id, &["INBOX"], 1)];
        apply(store, &c).await?;
    }
    let first = store
        .changes(&account(), StateSeq(0).into(), 2)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        first.changes.len() == 2 && first.has_more,
        "the first page must hold two changes and more",
    )?;
    let rest = store
        .changes(&account(), first.next, 10)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        rest.changes
            .iter()
            .filter_map(|e| e.change.message())
            .collect::<Vec<_>>()
            == vec![&MessageId("c".into())]
            && !rest.has_more,
        "the second page must hold the rest",
    )
}

async fn stale_claims<S: Store>(store: &S) -> Result<(), String> {
    let old = claim(store).await?;
    let mut c = commit(&old, 0);
    c.messages = vec![observe("a", &["INBOX"], 1)];
    apply(store, &c).await?;
    let new = claim(store).await?;
    let stale = store
        .claim_jobs(
            &account(),
            (old.epoch, old.account_generation),
            10,
            Timestamp(0),
            AttemptId(1),
            Priority::Backfill,
        )
        .await;
    expect(
        stale
            == Ok(mailtide::jobs::ClaimOutcome::Rejected(
                Rejection::StaleEpoch,
            )),
        "a claim from an older epoch must be refused",
    )?;
    let current = store
        .claim_jobs(
            &account(),
            (new.epoch, new.account_generation),
            10,
            Timestamp(0),
            AttemptId(2),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    expect(
        current.len() == 1,
        "the current epoch must still claim the job",
    )
}

async fn view<S: Store>(store: &S, id: &str) -> Result<MessageView, String> {
    store
        .messages(&account(), &[MessageId(id.into())])
        .await
        .map_err(|e| format!("{e:?}"))?
        .pop()
        .ok_or_else(|| format!("{id} must be readable"))
}

async fn claim_all<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    attempt: u64,
) -> Result<Vec<mailtide::jobs::ClaimedJob>, String> {
    store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            100,
            Timestamp(0),
            AttemptId(attempt),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)
}

async fn actions<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX", "UNREAD"], 10)];
    apply(store, &c).await?;
    let mut act = commit(&snapshot, 1);
    act.intents = vec![IntentOp::Request(ActionRequest::Messages {
        ids: vec![MessageId("a".into())],
        action: Action::SetRead(ReadState::Read),
    })];
    apply(store, &act).await?;
    let seen = view(store, "a").await?;
    expect(
        seen.labels == set(["INBOX"]),
        "the action must overlay at once",
    )?;
    expect(
        seen.observed_labels == set(["INBOX", "UNREAD"]),
        "observed labels stay Gmail's",
    )?;
    expect(seen.pending_actions == 1, "one pending action")?;
    let jobs = claim_all(store, &snapshot, 1).await?;
    let deliver = jobs
        .iter()
        .find(|job| job.kind() == JobKind::Deliver(MessageId("a".into())))
        .ok_or("the action must be deliverable")?;
    let mailtide::jobs::ClaimedWork::Deliver(_, mailtide::jobs::Delivery::Send(group)) =
        &deliver.work
    else {
        return Err("delivery carries the change".into());
    };
    expect(
        group.remove == vec![mailtide::ids::LabelId("UNREAD".into())] && group.add.is_empty(),
        "delivery removes UNREAD",
    )?;
    let mut delivered = commit(&snapshot, 2);
    delivered.claim = Some(deliver.claim());
    delivered.jobs = vec![JobOp::Finish {
        claim: deliver.claim(),
        outcome: JobOutcome::Done,
    }];
    delivered.intents = vec![IntentOp::Delivered {
        versions: group.versions.clone(),
        at: Timestamp(5),
        by: deliver.attempt,
    }];
    apply(store, &delivered).await?;
    expect(
        view(store, "a").await?.labels == set(["INBOX"]),
        "a delivered action keeps overlaying until confirmed",
    )?;
    // History alone can't settle it: a record may predate the delivery.
    let mut history = commit(&snapshot, 3);
    history.messages = vec![MessageOp::PatchLabels {
        id: MessageId("a".into()),
        add: LabelSet::new(),
        remove: set(["UNREAD"]),
        checkpoint: HistoryId(11),
    }];
    apply(store, &history).await?;
    expect(
        view(store, "a").await?.pending_actions == 1,
        "history doesn't settle a delivered action",
    )?;
    // A confirmation fetch claimed after the delivery does.
    let jobs = claim_all(store, &snapshot, 2).await?;
    let verify = jobs
        .iter()
        .find(|job| job.kind() == JobKind::Verify(MessageId("a".into())))
        .ok_or("delivery must queue a confirmation fetch")?;
    let mut confirmed = commit(&snapshot, 4);
    confirmed.claim = Some(verify.claim());
    confirmed.messages = vec![observe("a", &["INBOX"], 11)];
    confirmed.jobs = vec![JobOp::Finish {
        claim: verify.claim(),
        outcome: JobOutcome::Done,
    }];
    apply(store, &confirmed).await?;
    let seen = view(store, "a").await?;
    expect(
        seen.pending_actions == 0,
        "the confirmation fetch settles the action",
    )?;
    expect(seen.labels == set(["INBOX"]), "labels match Gmail")
}

async fn thread_actions<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        observe_in("t1", "a", &["INBOX"], 10),
        observe_in("t1", "b", &["INBOX", "UNREAD"], 11),
        observe_in("t1", "d", &["DRAFT"], 12),
        observe_in("t2", "c", &["INBOX"], 13),
    ];
    apply(store, &c).await?;
    let mut act = commit(&snapshot, 1);
    act.intents = vec![IntentOp::Request(ActionRequest::Thread {
        id: ThreadId("t1".into()),
        action: Action::Archive,
    })];
    apply(store, &act).await?;
    for id in ["a", "b"] {
        expect(
            !view(store, id)
                .await?
                .labels
                .contains(&mailtide::ids::LabelId("INBOX".into())),
            "thread members are archived",
        )?;
    }
    expect(
        view(store, "d").await?.pending_actions == 0,
        "drafts are not targets",
    )?;
    expect(
        view(store, "c").await?.pending_actions == 0,
        "other threads are untouched",
    )
}

/// The thread view cases.
fn thread_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        (
            "thread views fold their members as messages() shows them",
            |s| Box::pin(thread_views(s)),
        ),
        ("thread views span statement chunks whole", |s| {
            Box::pin(thread_views_span_statement_chunks(s))
        }),
        ("thread views never mix accounts", |s| {
            Box::pin(thread_views_never_mix_accounts(s))
        }),
    ]
}

async fn threads<S: Store>(
    store: &S,
    account: &AccountId,
    ids: &[&str],
) -> Result<Vec<ThreadView>, String> {
    let ids: Vec<ThreadId> = ids.iter().map(|id| ThreadId((*id).into())).collect();
    store
        .threads(account, &ids)
        .await
        .map_err(|e| format!("{e:?}"))
}

fn members(thread: &ThreadView) -> Vec<&str> {
    thread.messages.iter().map(|m| m.id.0.as_str()).collect()
}

async fn thread_views<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        import_in("t1", "a", &["INBOX"], 10, 20),
        import_in("t1", "b", &["INBOX", "UNREAD"], 11, 10),
        observe_in("t1", "c", &["INBOX"], 12),
        observe_in("t1", "d", &["DRAFT"], 13),
        import_in("t2", "e", &["INBOX"], 14, 30),
        observe_in("t3", "f", &["INBOX"], 15),
    ];
    apply(store, &c).await?;
    expect(
        threads(store, &account(), &[]).await?.is_empty(),
        "no ids read nothing",
    )?;
    let read = threads(store, &account(), &["t2", "unknown", "", "t1"]).await?;
    let ids: Vec<&str> = read.iter().map(|t| t.id.0.as_str()).collect();
    expect(
        ids == ["t2", "t1"],
        &format!("answers come in the order asked, unknown and empty ids left out: {ids:?}"),
    )?;
    let t1 = &read[1];
    expect(
        members(t1) == ["b", "a", "c", "d"],
        &format!(
            "members by date, then those awaiting import: {:?}",
            members(t1)
        ),
    )?;
    expect(t1.labels == set(["INBOX", "UNREAD"]) && t1.unread, "labels")?;
    expect(t1.latest == Some(MessageId("a".into())), "latest")?;
    expect(
        (t1.message_count, t1.draft_count, t1.awaiting_import) == (3, 1, 1),
        "counts",
    )?;
    expect(
        t1.participants == ["b@example.com", "a@example.com"],
        "participants",
    )?;
    let ids: Vec<MessageId> = t1.messages.iter().map(|m| m.id.clone()).collect();
    let views = store
        .messages(&account(), &ids)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(views == t1.messages, "each member is its messages() view")?;

    // A pending action shows at once.
    store
        .admit(
            &account(),
            &ActionRequest::Thread {
                id: ThreadId("t1".into()),
                action: Action::SetRead(ReadState::Read),
            },
            Timestamp(0),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let t1 = threads(store, &account(), &["t1"])
        .await?
        .pop()
        .ok_or("t1")?;
    expect(!t1.unread && t1.labels == set(["INBOX"]), "the overlay")?;

    // A deleted member leaves; a thread whose members are all deleted goes.
    let mut d = commit(&snapshot, 1);
    d.messages = ["a", "e"]
        .iter()
        .map(|id| MessageOp::Tombstone {
            id: MessageId((*id).into()),
            evidence: DeletionEvidence::History { at: HistoryId(20) },
        })
        .collect();
    apply(store, &d).await?;
    let read = threads(store, &account(), &["t1", "t2", "t3"]).await?;
    let ids: Vec<&str> = read.iter().map(|t| t.id.0.as_str()).collect();
    expect(ids == ["t1", "t3"], "a thread with no members is gone")?;
    expect(
        members(&read[0]) == ["b", "c", "d"] && read[0].latest == Some(MessageId("b".into())),
        "the member before the deleted one is latest",
    )?;
    expect(
        threads(store, &AccountId("stranger@example.com".into()), &["t1"])
            .await?
            .is_empty(),
        "an untracked account reads as empty",
    )
}

async fn thread_views_span_statement_chunks<S: Store>(store: &S) -> Result<(), String> {
    // More thread ids than one statement takes, and one thread with more
    // rows (each joined with two intents) than a chunk of ids.
    const THREADS: u64 = 1_200;
    const BIG: u64 = 600;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = (0..THREADS)
        .map(|n| {
            import_in(
                &format!("t{n:04}"),
                &format!("m{n:04}"),
                &["INBOX"],
                n + 1,
                1,
            )
        })
        .chain((0..BIG).map(|n| {
            import_in(
                "big",
                &format!("b{n:04}"),
                &["INBOX", "UNREAD"],
                THREADS + n + 1,
                i64::try_from(n).unwrap_or(i64::MAX),
            )
        }))
        .collect();
    apply(store, &c).await?;
    let admitted = store
        .admit(
            &account(),
            &ActionRequest::Thread {
                id: ThreadId("big".into()),
                action: Action::MarkSpam,
            },
            Timestamp(0),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(u64::from(admitted) == BIG, "every member of the big thread")?;
    let mut ids: Vec<String> = (0..THREADS).rev().map(|n| format!("t{n:04}")).collect();
    ids.insert(ids.len() / 2, "big".into());
    let asked: Vec<&str> = ids.iter().map(String::as_str).collect();
    let read = threads(store, &account(), &asked).await?;
    let answered: Vec<&str> = read.iter().map(|t| t.id.0.as_str()).collect();
    expect(answered == asked, "every thread once, in the order asked")?;
    expect(
        read.iter()
            .filter(|t| t.id.0 != "big")
            .all(|t| t.message_count == 1 && t.messages.len() == 1),
        "each small thread whole",
    )?;
    let big = read
        .iter()
        .find(|t| t.id.0 == "big")
        .ok_or("the big thread")?;
    expect(
        u64::from(big.message_count) == BIG
            && big
                .messages
                .iter()
                .all(|m| m.pending_actions == 2 && !m.labels.contains(&LabelId("INBOX".into()))),
        "the big thread whole, each member with both intents",
    )?;
    expect(
        big.labels == set(["SPAM", "UNREAD"]),
        "the big thread's labels with the overlay",
    )?;
    expect(
        big.messages.windows(2).all(|w| {
            w[0].content.as_ref().map(|c| c.internal_date)
                < w[1].content.as_ref().map(|c| c.internal_date)
        }),
        "the big thread in date order",
    )
}

async fn thread_views_never_mix_accounts<S: Store>(store: &S) -> Result<(), String> {
    let other = AccountId("delegate@example.com".into());
    let mine = claim(store).await?;
    store
        .track(&other, GENERATION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let theirs = store
        .claim(&other, ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mut c = commit(&mine, 0);
    c.messages = vec![import_in("t", "a", &["INBOX"], 1, 10)];
    apply(store, &c).await?;
    let mut c = commit(&theirs, 0);
    c.messages = vec![
        import_in("t", "a", &["STARRED"], 1, 10),
        import_in("t", "b", &["INBOX", "UNREAD"], 2, 20),
    ];
    apply(store, &c).await?;
    let read = threads(store, &account(), &["t"]).await?;
    expect(
        read.len() == 1 && members(&read[0]) == ["a"] && read[0].labels == set(["INBOX"]),
        "only the account's own rows",
    )?;
    let read = threads(store, &other, &["t"]).await?;
    expect(
        read.len() == 1
            && members(&read[0]) == ["a", "b"]
            && read[0].labels == set(["INBOX", "STARRED", "UNREAD"]),
        "the other account's own rows",
    )
}

/// The cases pinning that accounts share nothing (`docs/features/blob-dedupe.md`).
fn isolation_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![(
        "a deletion and forget in one account leave another as it was",
        |s| Box::pin(accounts_are_kept_apart(s)),
    )]
}

/// What a store shows of `account`: its status, these messages and its feed.
async fn everything<S: Store>(
    store: &S,
    account: &AccountId,
    ids: &[&str],
) -> Result<
    (
        Option<mailtide::status::AccountStatus>,
        Vec<MessageView>,
        mailtide::revision::ChangeFeed,
    ),
    String,
> {
    let ids: Vec<MessageId> = ids.iter().map(|id| MessageId((*id).into())).collect();
    let status = store.status(account).await.map_err(|e| format!("{e:?}"))?;
    let views = store
        .messages(account, &ids)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let feed = store
        .changes(account, StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))?;
    Ok((status, views, feed))
}

async fn accounts_are_kept_apart<S: Store>(store: &S) -> Result<(), String> {
    // The other account's address extends this one's: rows are keyed by
    // account, never matched by prefix.
    let other = AccountId("conformance@example.com.au".into());
    let mine = claim(store).await?;
    store
        .track(&other, GENERATION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let theirs = store
        .claim(&other, ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    // The same message in both, plus one more each: mine imported, theirs
    // still waiting for its import job.
    let mut c = commit(&mine, 0);
    c.messages = vec![import("a", &["INBOX"], 1), import("c", &["INBOX"], 2)];
    apply(store, &c).await?;
    let mut c = commit(&theirs, 0);
    c.messages = vec![import("a", &["INBOX"], 1), observe("b", &["INBOX"], 2)];
    apply(store, &c).await?;
    let before = everything(store, &other, &["a", "b"]).await?;
    expect(
        before.0.as_ref().is_some_and(|s| s.jobs.ready == 1) && before.1.len() == 2,
        "the other account holds both messages and one import job",
    )?;

    // Deleting `a` here queues its cleanup here only.
    let mut c = commit(&mine, 1);
    c.messages = vec![MessageOp::Tombstone {
        id: MessageId("a".into()),
        evidence: DeletionEvidence::History { at: HistoryId(30) },
    }];
    apply(store, &c).await?;
    let jobs = store
        .claim_jobs(
            &account(),
            (mine.epoch, mine.account_generation),
            10,
            Timestamp(i64::MAX),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    expect(
        jobs.iter()
            .map(mailtide::jobs::ClaimedJob::kind)
            .collect::<Vec<_>>()
            == [JobKind::BlobCleanup(MessageId("a".into()))],
        "the cleanup is queued in the deleting account",
    )?;
    expect(
        everything(store, &other, &["a", "b"]).await? == before,
        "the other account is untouched by the deletion",
    )?;

    expect(
        store
            .forget(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::status::ForgetOutcome::Forgotten { messages: 1 },
        "forget counts only this account's rows",
    )?;
    expect(
        everything(store, &other, &["a", "b"]).await? == before,
        "the other account is untouched by forget",
    )
}

async fn unverified<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX", "STARRED"], 10)];
    apply(store, &c).await?;
    // History was lost: reconciliation finishes past the row's checkpoint.
    let mut finish = commit(&snapshot, 1);
    finish.messages = vec![MessageOp::FinishReconcile {
        baseline: HistoryId(20),
    }];
    apply(store, &finish).await?;
    expect(
        view(store, "a").await?.unverified,
        "older rows become unverified",
    )?;
    let mut patch = commit(&snapshot, 2);
    patch.messages = vec![MessageOp::PatchLabels {
        id: MessageId("a".into()),
        add: set(["IMPORTANT"]),
        remove: LabelSet::new(),
        checkpoint: HistoryId(25),
    }];
    apply(store, &patch).await?;
    let seen = view(store, "a").await?;
    expect(seen.unverified, "a delta can't verify an unverified row")?;
    expect(
        seen.checkpoint == Some(HistoryId(10)),
        "nor advance its checkpoint",
    )?;
    // A fetch from before the delta must not settle it ...
    let mut early = commit(&snapshot, 3);
    early.messages = vec![observe("a", &["INBOX"], 22)];
    apply(store, &early).await?;
    expect(
        view(store, "a").await?.unverified,
        "a fetch older than the delta is not enough",
    )?;
    // ... one from after it does.
    let mut late = commit(&snapshot, 4);
    late.messages = vec![observe("a", &["INBOX", "IMPORTANT"], 25)];
    apply(store, &late).await?;
    let seen = view(store, "a").await?;
    expect(!seen.unverified, "a fresh full observation settles the row")?;
    expect(
        seen.labels == set(["INBOX", "IMPORTANT"]),
        "with Gmail's labels",
    )
}

/// Read from `since` to the end with `limit`: every entry, and each page's
/// size.
async fn read_all<S: Store>(
    store: &S,
    since: FeedCursor,
    limit: u32,
) -> Result<(Vec<ChangeEntry>, Vec<usize>), String> {
    let (entries, sizes, _) = read_pages(store, since, limit).await?;
    Ok((entries, sizes))
}

/// Like [`read_all`], also returning each page's `next`.
async fn read_pages<S: Store>(
    store: &S,
    since: FeedCursor,
    limit: u32,
) -> Result<(Vec<ChangeEntry>, Vec<usize>, Vec<FeedCursor>), String> {
    let (mut entries, mut sizes, mut nexts, mut since) =
        (Vec::new(), Vec::new(), Vec::new(), since);
    loop {
        let page = store
            .changes(&account(), since, limit)
            .await
            .map_err(|e| format!("{e:?}"))
            .and_then(page)?;
        sizes.push(page.changes.len());
        nexts.push(page.next);
        entries.extend(page.changes);
        since = page.next;
        if !page.has_more {
            return Ok((entries, sizes, nexts));
        }
    }
}

/// The messages discovered by `entries`, in order.
fn discovered(entries: &[ChangeEntry]) -> Vec<&str> {
    entries
        .iter()
        .filter_map(|entry| match &entry.change {
            Change::MessageDiscovered { id, .. } => Some(id.0.as_str()),
            Change::MessageImported { .. }
            | Change::LabelsChanged { .. }
            | Change::OverlayChanged { .. }
            | Change::MessageDeleted { .. }
            | Change::LabelDefinitionsChanged
            | Change::FactsRefreshed { .. }
            | Change::DraftSaved { .. }
            | Change::DraftRemoved { .. }
            | Change::DraftSent { .. }
            | Change::SubmissionChanged { .. } => None,
        })
        .collect()
}

fn identities(entries: &[ChangeEntry]) -> Vec<(StateSeq, u32)> {
    entries.iter().map(|e| (e.state, e.index)).collect()
}

/// The account's feed position now (the last commit's state).
async fn state<S: Store>(store: &S) -> Result<StateSeq, String> {
    Ok(store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("status")?
        .state)
}

/// Apply one commit discovering each of `ids`; its state.
async fn discover<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    seq: u64,
    ids: &[&str],
) -> Result<StateSeq, String> {
    let mut c = commit(snapshot, seq);
    c.messages = ids.iter().map(|id| observe(id, &["INBOX"], 1)).collect();
    apply(store, &c).await?;
    state(store).await
}

async fn pages_split_inside_a_commit<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    discover(store, &snapshot, 0, &["a", "b", "c"]).await?;
    discover(store, &snapshot, 1, &["d"]).await?;
    let (entries, sizes) = read_all(store, StateSeq(0).into(), 2).await?;
    expect(
        sizes == [2, 2],
        "two pages of two, the first ending inside a commit",
    )?;
    expect(
        discovered(&entries) == ["a", "b", "c", "d"],
        "every change arrives exactly once",
    )?;
    let (whole, _) = read_all(store, StateSeq(0).into(), 100).await?;
    expect(
        identities(&entries) == identities(&whole),
        "identities are those of an unbounded read",
    )
}

async fn commit_positions_read_as_before<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let first = discover(store, &snapshot, 0, &["a", "b", "c"]).await?;
    let second = discover(store, &snapshot, 1, &["d"]).await?;
    let third = discover(store, &snapshot, 2, &["e", "f"]).await?;
    // From each commit position, exactly what followed that commit.
    for (since, rest) in [
        (StateSeq(0), &["a", "b", "c", "d", "e", "f"][..]),
        (first, &["d", "e", "f"][..]),
        (second, &["e", "f"][..]),
        (third, &[][..]),
    ] {
        let page = store
            .changes(&account(), since.into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))
            .and_then(page)?;
        expect(
            discovered(&page.changes) == rest && !page.has_more,
            &format!("from {since:?}: the commits after it"),
        )?;
        expect(
            page.next == FeedCursor::from(page.head),
            "a page that reads to the head ends on its commit",
        )?;
    }
    // No commit is larger than the limit: every page holds whole commits
    // and every position is a commit position, as before. Where the limit
    // falls on a commit boundary the pages are the ones a whole-commit reader
    // saw; elsewhere a page now ends at the last boundary before the limit
    // (the old rule went past it to finish the commit).
    for limit in [3, 4, 5, 6] {
        let (entries, sizes, nexts) = read_pages(store, StateSeq(0).into(), limit).await?;
        expect(
            discovered(&entries) == ["a", "b", "c", "d", "e", "f"]
                && nexts.iter().all(|next| next.entry.is_none()),
            &format!("limit {limit}: whole commits, commit positions"),
        )?;
        let expected: &[usize] = match limit {
            3 => &[3, 3],
            4 | 5 => &[4, 2],
            _ => &[6],
        };
        expect(
            sizes == expected,
            &format!("limit {limit}: pages {sizes:?}"),
        )?;
    }
    let page_one = store
        .changes(&account(), StateSeq(0).into(), 4)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        discovered(&page_one.changes) == ["a", "b", "c", "d"]
            && page_one.has_more
            && page_one.next == FeedCursor::from(second),
        "the first page ends on the second commit",
    )?;
    let page_two = store
        .changes(&account(), page_one.next, 4)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        discovered(&page_two.changes) == ["e", "f"]
            && !page_two.has_more
            && page_two.next == FeedCursor::from(third),
        "the second page is the third commit",
    )
}

async fn compaction_keeps_a_commit_a_reader_is_inside<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let first = discover(store, &snapshot, 0, &["a"]).await?;
    let second = discover(store, &snapshot, 1, &["b", "c", "d"]).await?;
    discover(store, &snapshot, 2, &["e"]).await?;
    // The second commit is larger than the limit: the reader is split
    // inside it.
    let reading = store
        .changes(&account(), first.into(), 2)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let inside = reading.next;
    expect(
        inside
            == FeedCursor {
                seq: second,
                entry: Some(1),
            },
        "the reader is inside the second commit",
    )?;
    expect(
        inside.compactable() == first,
        "it holds the commit it is inside",
    )?;
    let removed = store
        .compact(&account(), &bound(inside.compactable()))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(removed == 1, "only the first commit is removed")?;
    let (rest, _) = read_all(store, inside, 100).await?;
    expect(
        discovered(&rest) == ["d", "e"],
        "the reader continues where it was",
    )?;
    store
        .compact(&account(), &bound(second))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        store
            .changes(&account(), inside, 100)
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::revision::ChangeFeed::TooOld {
                generation: GENERATION,
                oldest: second,
            },
        "compacting the commit a reader is inside makes it too old",
    )
}

async fn a_split_read_survives_writes_between_pages<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let first = discover(store, &snapshot, 0, &["a", "b", "c", "d"]).await?;
    let one = store
        .changes(&account(), StateSeq(0).into(), 2)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        one.head == first && one.next.seq == first && one.has_more,
        "the first page ends inside the commit",
    )?;
    // Between the pages: a commit and an admitted action.
    discover(store, &snapshot, 1, &["e"]).await?;
    let admitted = store
        .admit(
            &account(),
            &ActionRequest::Messages {
                ids: vec![MessageId("a".into())],
                action: Action::Archive,
            },
            Timestamp(0),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(admitted == 1, "the action is admitted")?;
    let two = store
        .changes(&account(), one.next, 2)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        discovered(&two.changes) == ["c", "d"] && two.has_more,
        "the rest of the commit comes first",
    )?;
    expect(
        two.head > first && two.next == FeedCursor::from(first),
        "head moves; next ends the commit and does not jump",
    )?;
    let (rest, _) = read_all(store, two.next, 2).await?;
    expect(
        discovered(&rest) == ["e"]
            && rest
                .iter()
                .any(|entry| matches!(entry.change, Change::OverlayChanged { .. })),
        "then the commit and the admission",
    )?;
    let mut paged = one.changes;
    paged.extend(two.changes);
    paged.extend(rest);
    let (whole, _) = read_all(store, StateSeq(0).into(), 100).await?;
    expect(
        identities(&paged) == identities(&whole),
        "no entry skipped or repeated",
    )
}

async fn block_wraps_stored_state<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    // The store has moved on (cursor and Live) while the engine still
    // thought it was bootstrapping; its block must not corrupt that.
    let mut live = commit(&snapshot, 0);
    live.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(10),
    });
    live.sync = Some(mailtide::state::SyncState::Live);
    apply(store, &live).await?;
    let mut block = commit(&snapshot, 1);
    block.account_ops = vec![mailtide::commit::AccountOp::Block(
        mailtide::retry::BlockingFailure {
            class: mailtide::retry::Blocking::Account(mailtide::retry::AccountProblem::UserDeleted),
            detail: "gone".into(),
        },
    )];
    apply(store, &block).await?;
    let snapshot = claim(store).await?;
    expect(
        snapshot.clone().validate().is_ok(),
        "the stored state stays valid",
    )?;
    expect(
        matches!(&snapshot.sync, mailtide::state::SyncState::Blocked { resume, .. } if **resume == mailtide::state::SyncState::Live),
        "blocked, resuming into the stored Live state",
    )
}

async fn admission_is_unfenced<S: Store>(store: &S) -> Result<(), String> {
    let old = claim(store).await?;
    let mut c = commit(&old, 0);
    c.messages = vec![observe("a", &["INBOX"], 10)];
    apply(store, &c).await?;
    // A newer engine claims the account; the user's action still lands.
    let new = claim(store).await?;
    let admitted = store
        .admit(
            &account(),
            &ActionRequest::Messages {
                ids: vec![MessageId("a".into()), MessageId("unknown".into())],
                action: Action::Archive,
            },
            Timestamp(0),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(admitted == 1, "one known message admitted")?;
    expect(
        view(store, "a").await?.labels.is_empty(),
        "the action overlays at once",
    )?;
    let jobs = claim_all(store, &new, 1).await?;
    expect(
        jobs.iter()
            .any(|job| job.kind() == JobKind::Deliver(MessageId("a".into()))),
        "the current engine delivers it",
    )
}

fn block_commit(snapshot: &StoreSnapshot, seq: u64) -> Commit {
    let mut c = commit(snapshot, seq);
    c.account_ops = vec![mailtide::commit::AccountOp::Block(
        mailtide::retry::BlockingFailure {
            class: mailtide::retry::Blocking::Account(
                mailtide::retry::AccountProblem::DelegationRevoked,
            ),
            detail: "revoked".into(),
        },
    )];
    c
}

async fn status_does_not_claim<S: Store>(store: &S) -> Result<(), String> {
    expect(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            .is_none(),
        "an unknown account has no status",
    )?;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX"], 1), observe("b", &["INBOX"], 2)];
    apply(store, &c).await?;
    let status = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("status of a known account")?;
    expect(
        status.epoch == snapshot.epoch,
        "reading status must not bump the epoch",
    )?;
    expect(status.messages == 2, "two messages")?;
    expect(status.pending_imports == 2, "both await import")?;
    expect(status.jobs.ready == 2, "two import jobs ready")?;
    let accounts = store.accounts().await.map_err(|e| format!("{e:?}"))?;
    expect(accounts == vec![account()], "the account is listed")?;
    // The running engine's commits still apply: nothing was claimed.
    let mut later = commit(&snapshot, 1);
    later.messages = vec![observe("c", &["INBOX"], 3)];
    expect(
        matches!(apply(store, &later).await?, CommitOutcome::Applied { .. }),
        "the engine keeps its claim",
    )
}

async fn assert_head_matches_status<S: Store>(
    store: &S,
    label: &str,
    expected_pending: bool,
) -> Result<(), String> {
    let head = store
        .account_head(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    let status = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    match (head, status) {
        (None, None) => Ok(()),
        (Some(head), Some(status)) => {
            expect(head.account == status.account, &format!("{label}: account"))?;
            expect(head.sync == status.sync, &format!("{label}: sync"))?;
            expect(head.epoch == status.epoch, &format!("{label}: epoch"))?;
            expect(head.cursor == status.cursor, &format!("{label}: cursor"))?;
            expect(
                head.watch_expiration == status.watch_expiration,
                &format!("{label}: watch_expiration"),
            )?;
            expect(
                head.last_activity == status.last_activity,
                &format!("{label}: last_activity"),
            )?;
            expect(
                head.cooldown == status.cooldown,
                &format!("{label}: cooldown"),
            )?;
            expect(head.state == status.state, &format!("{label}: state"))?;
            expect(
                head.generation == status.generation,
                &format!("{label}: generation"),
            )?;
            expect(
                head.has_pending_imports == (status.pending_imports > 0),
                &format!("{label}: has_pending_imports matches pending_imports > 0"),
            )?;
            expect(
                head.has_pending_imports == expected_pending,
                &format!("{label}: has_pending_imports == {expected_pending}"),
            )
        }
        (head, status) => Err(format!(
            "{label}: head/status presence mismatch: head={head:?}, status={status:?}"
        )),
    }
}

async fn account_head_matches_status<S: Store>(store: &S) -> Result<(), String> {
    // Unknown account.
    assert_head_matches_status(store, "unknown", false).await?;

    // Empty tracked account.
    let snapshot = claim(store).await?;
    assert_head_matches_status(store, "empty", false).await?;

    // Pending-import account.
    let mut c = commit(&snapshot, 0);
    c.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(10),
    });
    c.sync = Some(mailtide::state::SyncState::Live);
    c.messages = vec![observe("a", &["INBOX"], 10)];
    apply(store, &c).await?;
    assert_head_matches_status(store, "pending-import", true).await?;

    // Imported account (all pending content imported).
    let mut c = commit(&snapshot, 1);
    c.messages = vec![import("a", &["INBOX"], 10)];
    apply(store, &c).await?;
    assert_head_matches_status(store, "imported", false).await?;

    // Blocked account.
    apply(store, &block_commit(&snapshot, 2)).await?;
    assert_head_matches_status(store, "blocked", false).await?;

    // Reading account_head never bumped the epoch.
    let mut later = commit(&snapshot, 3);
    later.messages = vec![observe("b", &["INBOX"], 11)];
    expect(
        matches!(apply(store, &later).await?, CommitOutcome::Applied { .. }),
        "the engine keeps its claim after account_head",
    )
}

async fn resume_restores<S: Store>(store: &S) -> Result<(), String> {
    expect(
        store
            .resume(&account(), Timestamp(0))
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::status::ResumeOutcome::Unknown,
        "unknown accounts can't resume",
    )?;
    let snapshot = claim(store).await?;
    expect(
        store
            .resume(&account(), Timestamp(0))
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::status::ResumeOutcome::NotBlocked,
        "a running account isn't blocked",
    )?;
    let mut c = commit(&snapshot, 0);
    c.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(5),
    });
    c.sync = Some(mailtide::state::SyncState::Live);
    apply(store, &c).await?;
    apply(store, &block_commit(&snapshot, 1)).await?;
    let outcome = store
        .resume(&account(), Timestamp(0))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        matches!(
            outcome,
            mailtide::status::ResumeOutcome::Resumed {
                phase: mailtide::state::SyncPhase::Live,
                ..
            }
        ),
        "resumes into the phase it was blocked in",
    )?;
    let status = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("status")?;
    expect(
        status.sync == mailtide::state::SyncState::Live,
        "no longer blocked",
    )
}

async fn forget_fences<S: Store>(store: &S) -> Result<(), String> {
    expect(
        store
            .forget(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::status::ForgetOutcome::Unknown,
        "nothing to forget",
    )?;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX"], 1)];
    apply(store, &c).await?;
    expect(
        store
            .forget(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::status::ForgetOutcome::Forgotten { messages: 1 },
        "one message forgotten",
    )?;
    expect(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            .is_none(),
        "the account is gone",
    )?;
    let mut late = commit(&snapshot, 1);
    late.messages = vec![observe("b", &["INBOX"], 2)];
    expect(
        matches!(apply(store, &late).await?, CommitOutcome::Rejected(_)),
        "the old engine is fenced out",
    )
}

/// The jobs of a claim that must not be refused.
fn claimed(
    outcome: mailtide::jobs::ClaimOutcome,
) -> Result<Vec<mailtide::jobs::ClaimedJob>, String> {
    match outcome {
        mailtide::jobs::ClaimOutcome::Claimed { jobs, .. } => Ok(jobs),
        mailtide::jobs::ClaimOutcome::Rejected(reason) => Err(format!("claim refused: {reason:?}")),
    }
}

async fn feed_records_changes<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![observe("a", &["INBOX", "UNREAD"], 1)];
    apply(store, &c).await?;
    let mut patch = commit(&snapshot, 1);
    patch.messages = vec![MessageOp::PatchLabels {
        id: MessageId("a".into()),
        add: set(["STARRED"]),
        remove: set(["UNREAD"]),
        checkpoint: HistoryId(2),
    }];
    apply(store, &patch).await?;
    let mut deleted = commit(&snapshot, 2);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("a".into()),
        evidence: DeletionEvidence::History { at: HistoryId(3) },
    }];
    apply(store, &deleted).await?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let kinds: Vec<&Change> = page.changes.iter().map(|e| &e.change).collect();
    expect(kinds.len() == 3, "one change per commit")?;
    expect(
        matches!(kinds[0], Change::MessageDiscovered { labels, .. } if *labels == set(["INBOX", "UNREAD"])),
        "discovery carries the labels then",
    )?;
    expect(
        matches!(kinds[1], Change::LabelsChanged { added, removed, .. }
            if *added == set(["STARRED"]) && *removed == set(["UNREAD"])),
        "label changes carry what was added and removed",
    )?;
    expect(
        matches!(kinds[2], Change::MessageDeleted { thread_id: Some(_), labels: Some(labels), .. }
            if *labels == set(["INBOX", "STARRED"])),
        "deletion carries the last thread and labels",
    )?;
    expect(
        page.changes.iter().all(|e| e.index == 0)
            && page.changes.windows(2).all(|w| w[0].state < w[1].state),
        "entries are identified by state and index",
    )
}

async fn labelled<S: Store>(
    store: &S,
    label: &str,
    after: Option<&str>,
    limit: u32,
) -> Result<Vec<String>, String> {
    let after = after.map(|id| MessageId(id.into()));
    let ids = store
        .message_ids_labelled(&account(), &LabelId(label.into()), after.as_ref(), limit)
        .await
        .map_err(|e| format!("{e:?}"))?;
    Ok(ids.into_iter().map(|id| id.0).collect())
}

async fn recorded_deletions_and_ids_by_label<S: Store>(store: &S) -> Result<(), String> {
    ids_page_by_exact_label(store).await?;
    deletions_are_recorded_unfenced(store).await?;
    let evidence = DeletionEvidence::History { at: HistoryId(12) };
    let untracked = store
        .record_deleted(
            &AccountId("nobody@example.com".into()),
            &[(MessageId("a".into()), evidence)],
            Timestamp(0),
        )
        .await;
    expect(
        matches!(untracked, Err(StoreError::NotTracked)),
        "an untracked account is distinguished from a replayed deletion",
    )
}

/// Messages a, b in TRASH (a in thread `t-a` with `Label_1`), c, d and e
/// with labels that hold the text or LIKE's wildcards but not TRASH.
async fn ids_page_by_exact_label<S: Store>(store: &S) -> Result<(), String> {
    let old = claim(store).await?;
    let mut c = commit(&old, 0);
    c.messages = vec![
        observe_in("t-a", "a", &["TRASH", "Label_1"], 10),
        observe("b", &["TRASH"], 10),
        // Labels whose ids hold the text, or LIKE's wildcards, but not
        // the label itself.
        observe("c", &["INBOX", "Label_TRASH"], 10),
        observe("d", &["TRASHED"], 10),
        observe("e", &["SPAM", "LabelX1"], 10),
        observe("f", &["Lab!el%"], 10),
    ];
    apply(store, &c).await?;
    expect(
        labelled(store, "TRASH", None, 10).await? == ["a", "b"],
        "ids carrying exactly TRASH",
    )?;
    expect(
        labelled(store, "TRASH", None, 1).await? == ["a"]
            && labelled(store, "TRASH", Some("a"), 1).await? == ["b"]
            && labelled(store, "TRASH", Some("b"), 1).await?.is_empty(),
        "ids page in id order after `after`",
    )?;
    expect(
        labelled(store, "Label_1", None, 10).await? == ["a"],
        "`_` matches only itself",
    )?;
    expect(
        labelled(store, "Lab!el%", None, 10).await? == ["f"]
            && labelled(store, "Lab!el", None, 10).await?.is_empty(),
        "the escape character and `%` match only themselves",
    )?;
    expect(
        labelled(store, "SPAM", None, 10).await? == ["e"],
        "spam pages too",
    )
}

async fn deletions_are_recorded_unfenced<S: Store>(store: &S) -> Result<(), String> {
    store
        .admit(
            &account(),
            &ActionRequest::Messages {
                ids: vec![MessageId("a".into())],
                action: Action::SetRead(ReadState::Read),
            },
            Timestamp(0),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let before = state(store).await?;
    // A newer engine holds the account: the purge's record is not fenced.
    let new = claim(store).await?;
    let evidence = DeletionEvidence::History { at: HistoryId(12) };
    let deleted = store
        .record_deleted(
            &account(),
            &[
                (MessageId("a".into()), evidence),
                (MessageId("b".into()), evidence),
            ],
            Timestamp(1_000),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(deleted == 2, "both deletions are recorded")?;
    let views = store
        .messages(&account(), &[MessageId("a".into()), MessageId("b".into())])
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(views.is_empty(), "the rows are gone")?;
    let (entries, _) = read_all(store, before.into(), 100).await?;
    expect(
        entries.len() == 2 && entries.iter().all(|e| e.state == entries[0].state),
        "two MessageDeleted entries, in one state",
    )?;
    expect(
        matches!(&entries[0].change, Change::MessageDeleted { id, thread_id: Some(thread), labels: Some(labels) }
            if id.0 == "a" && thread.0 == "t-a" && *labels == set(["TRASH", "Label_1"])),
        "the entry carries the last thread and labels",
    )?;
    let after = state(store).await?;
    let jobs = store
        .claim_jobs(
            &account(),
            (new.epoch, new.account_generation),
            100,
            Timestamp(1_000).plus(mailtide::engine::BLOB_GRACE),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    let kinds: Vec<JobKind> = jobs.iter().map(mailtide::jobs::ClaimedJob::kind).collect();
    let a = MessageId("a".into());
    expect(
        !kinds.contains(&JobKind::Import(a.clone()))
            && !kinds.contains(&JobKind::Deliver(a.clone())),
        "the message's import and delivery are cancelled",
    )?;
    expect(
        kinds.contains(&JobKind::BlobCleanup(a.clone()))
            && kinds.contains(&JobKind::BlobCleanup(MessageId("b".into()))),
        "their content is cleaned up after the grace period",
    )?;
    let again = store
        .record_deleted(&account(), &[(a.clone(), evidence)], Timestamp(2_000))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(again == 0, "a repeated deletion records nothing")?;
    expect(
        state(store).await? == after,
        "and logs nothing: the state stays",
    )?;
    // The sync later reads the same history: nothing comes back, nothing
    // is logged twice.
    let mut sync = commit(&new, 0);
    sync.messages = vec![
        MessageOp::Tombstone {
            id: a.clone(),
            evidence,
        },
        observe("a", &["INBOX"], 13),
    ];
    apply(store, &sync).await?;
    let (entries, _) = read_all(store, after.into(), 100).await?;
    expect(entries.is_empty(), "the replayed deletion logs nothing")?;
    expect(
        labelled(store, "TRASH", None, 10).await?.is_empty(),
        "no row holds TRASH any more",
    )
}

/// The page of a feed read that must not be too old.
fn page(feed: mailtide::revision::ChangeFeed) -> Result<mailtide::revision::ChangePage, String> {
    match feed {
        mailtide::revision::ChangeFeed::Page(page) => Ok(page),
        mailtide::revision::ChangeFeed::TooOld { oldest, .. } => {
            Err(format!("too old (oldest {oldest:?})"))
        }
    }
}

async fn compaction<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    for (seq, id) in [(0, "a"), (1, "b"), (2, "c")] {
        let mut c = commit(&snapshot, seq);
        c.messages = vec![observe(id, &["INBOX"], seq + 1)];
        apply(store, &c).await?;
    }
    let first = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let middle = first.changes[1].state;
    let removed = store
        .compact(&account(), &bound(middle))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(removed == 2, "the first two commits' entries are removed")?;
    expect(
        store
            .changes(&account(), StateSeq(0).into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?
            == mailtide::revision::ChangeFeed::TooOld {
                generation: GENERATION,
                oldest: middle,
            },
        "reading from before the floor is too old",
    )?;
    let rest = store
        .changes(&account(), middle.into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(rest.changes.len() == 1, "the remaining entry is kept")?;
    let ids = store
        .message_ids(&account(), None, 2)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let more = store
        .message_ids(&account(), ids.last(), 2)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        ids == vec![MessageId("a".into()), MessageId("b".into())]
            && more == vec![MessageId("c".into())],
        "ids page in order",
    )
}

fn enqueue(kind: JobKind, priority: mailtide::quota::Priority, due_at: i64) -> JobOp {
    JobOp::Enqueue(mailtide::jobs::NewJob {
        kind,
        priority,
        due_at: Timestamp(due_at),
    })
}

/// SQL orders claims in its query and memory in `pick_next`: pin the order
/// so they can't drift.
async fn claim_order<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::quota::Priority::{Backfill, Foreground, Live};
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    let m = |id: &str| MessageId(id.into());
    c.jobs = vec![
        enqueue(JobKind::Import(m("late")), Live, 5),
        enqueue(JobKind::Import(m("early")), Live, 1),
        enqueue(JobKind::Import(m("backfill")), Backfill, 0),
        enqueue(JobKind::BlobCleanup(m("early")), Live, 1),
        enqueue(JobKind::Verify(m("early")), Live, 1),
        enqueue(JobKind::Import(m("user")), Foreground, 9),
        enqueue(JobKind::Import(m("future")), Foreground, 100),
    ];
    apply(store, &c).await?;
    let mut order = Vec::new();
    for attempt in 1..=7 {
        let jobs = store
            .claim_jobs(
                &account(),
                (snapshot.epoch, snapshot.account_generation),
                1,
                Timestamp(10),
                AttemptId(attempt),
                Priority::Backfill,
            )
            .await
            .map_err(|e| format!("{e:?}"))
            .and_then(claimed)?;
        order.extend(jobs.iter().map(mailtide::jobs::ClaimedJob::kind));
    }
    let expected = vec![
        JobKind::Import(m("user")),
        JobKind::Import(m("early")),
        JobKind::Verify(m("early")),
        JobKind::BlobCleanup(m("early")),
        JobKind::Import(m("late")),
        JobKind::Import(m("backfill")),
    ];
    expect(order == expected, &format!("claim order {order:?}"))
}

async fn claims_report_next_due<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::jobs::ClaimOutcome;
    use mailtide::quota::Priority::Live;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.jobs = vec![
        enqueue(JobKind::Import(MessageId("now".into())), Live, 0),
        enqueue(JobKind::Verify(MessageId("later".into())), Live, 60_000),
        enqueue(JobKind::Verify(MessageId("latest".into())), Live, 90_000),
    ];
    apply(store, &c).await?;
    let outcome = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let ClaimOutcome::Claimed { jobs, next_due } = outcome else {
        return Err("the claim must succeed".into());
    };
    expect(jobs.len() == 1, "only the due job is claimed")?;
    expect(
        next_due == Some(Timestamp(60_000)),
        &format!("the running job doesn't count; the next is at 60s, got {next_due:?}"),
    )
}

async fn claims_respect_the_floor<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::quota::Priority::{Backfill, Live};
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.jobs = vec![
        enqueue(JobKind::Import(MessageId("old".into())), Backfill, 0),
        enqueue(JobKind::Import(MessageId("new".into())), Live, 0),
    ];
    apply(store, &c).await?;
    let jobs = store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            10,
            Timestamp(0),
            AttemptId(1),
            Live,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)?;
    let kinds: Vec<_> = jobs.iter().map(mailtide::jobs::ClaimedJob::kind).collect();
    expect(
        kinds == vec![JobKind::Import(MessageId("new".into()))],
        &format!("only live work above a backfill floor, got {kinds:?}"),
    )
}

async fn tracking<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::status::TrackOutcome;
    let stranger = AccountId("stranger@example.com".into());
    expect(
        matches!(
            store.claim(&stranger, ENGINE_VERSION).await,
            Err(StoreError::NotTracked)
        ),
        "claiming an untracked account is refused",
    )?;
    expect(
        store
            .status(&stranger)
            .await
            .map_err(|e| format!("{e:?}"))?
            .is_none(),
        "a refused claim creates nothing",
    )?;
    let first = store
        .track(&stranger, 5)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(first == TrackOutcome::Tracked { generation: 5 }, "tracked")?;
    let again = store
        .track(&stranger, 6)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        again == TrackOutcome::AlreadyTracked,
        "tracking twice is a no-op",
    )?;
    store
        .claim(&stranger, ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let feed = page(
        store
            .changes(&stranger, StateSeq(0).into(), 10)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?;
    expect(feed.generation == 5, "pages name the generation")?;
    let status = store
        .status(&stranger)
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("status")?;
    expect(status.generation == 5, "status names the generation")
}

fn label(id: &str, name: &str, kind: LabelKind) -> Label {
    Label::plain(LabelId(id.into()), name, kind)
}

/// A listing made under label generation 0 (no local label write yet).
fn listing(labels: Vec<Label>) -> LabelOp {
    LabelOp::ReplaceAll {
        labels,
        removed: LabelSet::new(),
        generation: 0,
        at: Timestamp(0),
    }
}

async fn labels<S: Store>(store: &S, account: &AccountId) -> Result<Vec<Label>, String> {
    store.labels(account).await.map_err(|e| format!("{e:?}"))
}

async fn label_definitions<S: Store>(store: &S) -> Result<(), String> {
    let stranger = AccountId("stranger@example.com".into());
    expect(
        labels(store, &stranger).await?.is_empty(),
        "an untracked account has no labels",
    )?;
    let snapshot = claim(store).await?;
    expect(
        labels(store, &account()).await?.is_empty(),
        "no labels before the first label sync",
    )?;
    let mut first = commit(&snapshot, 0);
    first.labels = vec![listing(vec![
        label("Label_2", "Receipts", LabelKind::User),
        label("INBOX", "INBOX", LabelKind::System),
        label("Label_1", "Travel", LabelKind::User),
        label("UNREAD", "UNREAD", LabelKind::System),
    ])];
    apply(store, &first).await?;
    expect(
        labels(store, &account()).await?
            == vec![
                label("INBOX", "INBOX", LabelKind::System),
                label("Label_1", "Travel", LabelKind::User),
                label("Label_2", "Receipts", LabelKind::User),
                label("UNREAD", "UNREAD", LabelKind::System),
            ],
        "labels round-trip in id order",
    )?;
    let mut refresh = commit(&snapshot, 1);
    refresh.labels = vec![listing(vec![
        label("INBOX", "INBOX", LabelKind::System),
        label("Label_2", "Invoices", LabelKind::User),
        label("UNREAD", "UNREAD", LabelKind::System),
    ])];
    if let LabelOp::ReplaceAll { removed, .. } = &mut refresh.labels[0] {
        removed.insert(LabelId("Label_1".into()));
    }
    apply(store, &refresh).await?;
    expect(
        labels(store, &account()).await?
            == vec![
                label("INBOX", "INBOX", LabelKind::System),
                label("Label_2", "Invoices", LabelKind::User),
                label("UNREAD", "UNREAD", LabelKind::System),
            ],
        "a refresh replaces the definitions: renames show, removed labels go",
    )?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        page.changes
            .iter()
            .filter(|e| e.change == Change::LabelDefinitionsChanged)
            .count()
            == 2,
        "each refresh is a feed entry",
    )?;
    expect(
        labels(store, &stranger).await?.is_empty(),
        "labels belong to their account",
    )
}

/// When labels were last listed, and which ids are defined, reach the next
/// engine (SPEC §6.6); a listing equal to the stored one changes nothing.
async fn label_refreshes<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    expect(
        snapshot.labels_refreshed_at.is_none() && snapshot.label_ids.is_empty(),
        "never listed",
    )?;
    let listed = vec![
        label("INBOX", "INBOX", LabelKind::System),
        label("Label_1", "Travel", LabelKind::User),
        label("UNREAD", "UNREAD", LabelKind::System),
    ];
    let mut first = commit(&snapshot, 0);
    first.labels = vec![listing(listed.clone())];
    first.account_ops = vec![mailtide::commit::AccountOp::SetLabelsRefreshedAt(
        Timestamp(5_000),
    )];
    apply(store, &first).await?;
    let snapshot = claim(store).await?;
    expect(
        snapshot.labels_refreshed_at == Some(Timestamp(5_000)),
        "the refresh time survives a hand-over",
    )?;
    expect(
        snapshot.label_ids == set(["INBOX", "Label_1", "UNREAD"]),
        "the next engine knows the defined ids",
    )?;
    let mut same = commit(&snapshot, 0);
    let mut reordered = listed.clone();
    reordered.reverse();
    same.labels = vec![listing(reordered)];
    same.account_ops = vec![mailtide::commit::AccountOp::SetLabelsRefreshedAt(
        Timestamp(9_000),
    )];
    apply(store, &same).await?;
    // An older time never moves it back.
    let mut late = commit(&snapshot, 1);
    late.account_ops = vec![mailtide::commit::AccountOp::SetLabelsRefreshedAt(
        Timestamp(7_000),
    )];
    apply(store, &late).await?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        page.changes
            .iter()
            .filter(|e| e.change == Change::LabelDefinitionsChanged)
            .count()
            == 1,
        "an unchanged listing is no feed entry",
    )?;
    expect(
        labels(store, &account()).await? == listed,
        "an unchanged listing keeps the definitions",
    )?;
    let snapshot = claim(store).await?;
    expect(
        snapshot.labels_refreshed_at == Some(Timestamp(9_000)),
        "an unchanged listing still records its time, which never moves back",
    )
}

fn audit_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    use mailtide::audit::AuditAbandonment;
    vec![
        ("re-tracking fences all work from a recycled epoch", |s| {
            Box::pin(recycled_epoch(s))
        }),
        (
            "mailbox audits persist progress and queue bounded verification",
            |s| Box::pin(mailbox_audit(s)),
        ),
        ("audit abandons a token cycle with new ids", |s| {
            Box::pin(abandon_audit(s, AuditAbandonment::RepeatedToken))
        }),
        ("audit abandons a continuation with no new ids", |s| {
            Box::pin(abandon_audit(s, AuditAbandonment::NoProgress))
        }),
        (
            "audit abandons a continually advancing listing at its durable page limit",
            |s| Box::pin(abandon_audit(s, AuditAbandonment::PageBudget)),
        ),
    ]
}

async fn recycled_epoch<S: Store>(store: &S) -> Result<(), String> {
    let account = account();
    store
        .track_new(&account)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let first = store
        .claim(&account, ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mut activity = commit(&first, 0);
    activity.account_ops = vec![mailtide::commit::AccountOp::SetLastActivity(Timestamp(1))];
    store.forget(&account).await.map_err(|e| format!("{e:?}"))?;
    store
        .track_new(&account)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let second = store
        .claim(&account, ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(first.epoch == second.epoch, "the numeric epoch is recycled")?;
    expect(
        first.account_generation != second.account_generation,
        "the incarnation must change",
    )?;
    expect(
        apply(store, &activity).await? == CommitOutcome::Rejected(Rejection::StaleEpoch),
        "stale activity updates must be fenced",
    )?;
    let audit = AuditRequest {
        account: account.clone(),
        epoch: first.epoch,
        account_generation: first.account_generation,
        expected: None,
        step: AuditStep::Defer(Timestamp(1)),
        now: Timestamp(0),
        interval: std::time::Duration::from_hours(24),
    };
    expect(
        store
            .advance_audit(&audit)
            .await
            .map_err(|e| format!("{e:?}"))?
            == AuditOutcome::Rejected(Rejection::StaleEpoch),
        "the stale audit must be fenced",
    )?;
    let stale_jobs = store
        .claim_jobs(
            &account,
            (first.epoch, first.account_generation),
            1,
            Timestamp(0),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        stale_jobs == mailtide::jobs::ClaimOutcome::Rejected(Rejection::StaleEpoch),
        "the stale job claim must be fenced",
    )
}

async fn abandon_audit<S: Store>(
    store: &S,
    reason: mailtide::audit::AuditAbandonment,
) -> Result<(), String> {
    use mailtide::audit::AuditAbandonment;
    let first = claim(store).await?;
    let mut live = commit(&first, 0);
    live.sync = Some(mailtide::state::SyncState::Live);
    live.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(10),
    });
    apply(store, &live).await?;
    let pages = match reason {
        AuditAbandonment::RepeatedToken => vec![("A", "one"), ("B", "two"), ("A", "three")],
        AuditAbandonment::NoProgress => vec![("A", "one"), ("B", "one")],
        AuditAbandonment::PageBudget => vec![
            ("A", "one"),
            ("B", "two"),
            ("C", "three"),
            ("D", "four"),
            ("E", "five"),
            ("F", "six"),
            ("G", "seven"),
            ("H", "eight"),
        ],
        _ => unreachable!("these reasons are exercised by the runner"),
    };
    let final_page = pages.len() - 1;
    for (index, (token, id)) in pages.into_iter().enumerate() {
        let snapshot = claim(store).await?;
        let outcome = audit_step(store, &snapshot, audit_page(&[id], Some(token)), 10).await?;
        let AuditOutcome::Applied {
            report,
            completed_at: None,
            retry_at: None,
        } = outcome
        else {
            return Err(format!("unexpected page result {outcome:?}"));
        };
        expect(
            report.abandoned == (index == final_page).then_some(reason),
            "audit abandons on the expected page",
        )?;
    }
    let snapshot = claim(store).await?;
    expect(
        matches!(
            snapshot.audit_progress,
            Some(AuditProgress::Cleanup {
                complete: false,
                ..
            })
        ),
        "abandoned audit skips the sweep",
    )?;
    expect(
        snapshot.audit_schedule.retry_at == Some(Timestamp(60_010)),
        "abandonment sets a durable retry floor",
    )?;
    let result = audit_step(store, &snapshot, AuditStep::Continue, 70_000).await?;
    expect(
        matches!(
            result,
            AuditOutcome::Applied {
                retry_at: Some(Timestamp(130_000)),
                completed_at: None,
                ..
            }
        ),
        "cleanup preserves a future wake",
    )?;
    let snapshot = claim(store).await?;
    expect(
        snapshot.audit_progress.is_none()
            && snapshot.audited_at.is_none()
            && snapshot.audit_schedule.retry_at == Some(Timestamp(130_000)),
        "restart keeps retry schedule without marking the audit complete",
    )
}

async fn mailbox_audit<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::audit::AUDIT_PAGE_SIZE;
    use mailtide::state::SyncState;
    let snapshot = claim(store).await?;
    expect(
        snapshot.audited_at.is_none() && snapshot.audit_progress.is_none(),
        "new audit state is empty",
    )?;
    let mut live = commit(&snapshot, 0);
    live.sync = Some(SyncState::Live);
    live.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(10),
    });
    live.messages = vec![
        import("kept", &["INBOX"], 10),
        import("vanished", &["INBOX"], 10),
        MessageOp::Tombstone {
            id: MessageId("tombstone".into()),
            evidence: DeletionEvidence::History { at: HistoryId(10) },
        },
    ];
    let CommitOutcome::Applied { state, .. } = apply(store, &live).await? else {
        return Err("could not seed a live account".into());
    };
    let snapshot = claim(store).await?;
    let overlarge = vec!["missing"; AUDIT_PAGE_SIZE + 1];
    expect(
        audit_step(store, &snapshot, audit_page(&overlarge, None), 10).await?
            == AuditOutcome::Rejected(mailtide::commit::Rejection::InvalidTransition),
        "oversized page is refused",
    )?;
    expect(
        audit_step(
            store,
            &snapshot,
            audit_page(&["kept", "missing", "missing"], Some("page2")),
            11,
        )
        .await?
            == audit_applied(1, 0, None),
        "verify just one newly discovered id",
    )?;
    let next = claim(store).await?;
    expect(
        next.audit_progress == Some(AuditProgress::Listing(PageToken("page2".into())))
            && next.audited_at.is_none(),
        "continuation survives a claim",
    )?;
    expect(
        audit_step(store, &snapshot, audit_page(&[], None), 12).await?
            == AuditOutcome::Rejected(mailtide::commit::Rejection::StaleEpoch),
        "an old worker cannot advance the audit",
    )?;
    expect(
        audit_step(
            store,
            &next,
            audit_page(&["missing", "tombstone"], None),
            12,
        )
        .await?
            == audit_applied(0, 0, None),
        "repeated id is counted once",
    )?;
    sweep_and_complete_audit(store, state).await
}

fn audit_page(ids: &[&str], next: Option<&str>) -> AuditStep {
    AuditStep::Page {
        ids: ids.iter().map(|id| MessageId((*id).into())).collect(),
        next: next.map(|token| PageToken(token.into())),
    }
}

fn audit_applied(
    found_missing: u32,
    found_unlisted: u32,
    completed_at: Option<Timestamp>,
) -> AuditOutcome {
    AuditOutcome::Applied {
        completed_at,
        retry_at: None,
        report: AuditReport {
            found_missing,
            found_unlisted,
            abandoned: None,
        },
    }
}

async fn audit_step<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    step: AuditStep,
    now: i64,
) -> Result<AuditOutcome, String> {
    store
        .advance_audit(&AuditRequest {
            account: snapshot.account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: snapshot.audit_progress.clone(),
            step,
            now: Timestamp(now),
            interval: std::time::Duration::from_hours(24),
        })
        .await
        .map_err(|error| format!("{error:?}"))
}

async fn sweep_and_complete_audit<S: Store>(store: &S, state: StateSeq) -> Result<(), String> {
    use mailtide::jobs::ClaimOutcome;
    let next = claim(store).await?;
    expect(
        audit_step(store, &next, AuditStep::Continue, 13).await? == audit_applied(0, 1, None),
        "verify the row Gmail omitted",
    )?;
    let next = claim(store).await?;
    expect(
        audit_step(store, &next, AuditStep::Continue, 14).await?
            == audit_applied(0, 0, Some(Timestamp(14))),
        "cleanup completes the audit",
    )?;
    let next = claim(store).await?;
    expect(
        next.audited_at == Some(Timestamp(14))
            && next.audit_progress.is_none()
            && next.cursor == Some(HistoryId(10)),
        "completion survives a claim and keeps the cursor",
    )?;
    let outcome = store
        .claim_jobs(
            &account(),
            (next.epoch, next.account_generation),
            10,
            Timestamp(14),
            AttemptId(1),
            Priority::Backfill,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let ClaimOutcome::Claimed { jobs, .. } = outcome else {
        return Err("unable to claim verification jobs".into());
    };
    let checks: Vec<_> = jobs
        .iter()
        .filter(|job| matches!(job.kind(), JobKind::Verify(_)))
        .map(|job| (job.kind(), job.priority))
        .collect();
    expect(
        checks
            == [
                (
                    JobKind::Verify(MessageId("missing".into())),
                    Priority::Backfill,
                ),
                (
                    JobKind::Verify(MessageId("vanished".into())),
                    Priority::Backfill,
                ),
            ],
        "only the two verifications are queued at Backfill",
    )?;
    let changes = store
        .changes(&account(), state.into(), 10)
        .await
        .map_err(|error| format!("{error:?}"))?;
    expect(
        matches!(changes, ChangeFeed::Page(page) if page.changes.is_empty()),
        "audit bookkeeping produces no feed entries",
    )
}

/// The feed's import entries, by message, with their content.
fn imports(entries: &[ChangeEntry]) -> Vec<(&str, Option<&mailtide::mirror::StoredContent>)> {
    entries
        .iter()
        .filter_map(|entry| match &entry.change {
            Change::MessageImported { id, .. } => Some((id.0.as_str(), entry.content.as_ref())),
            Change::MessageDiscovered { .. }
            | Change::LabelsChanged { .. }
            | Change::OverlayChanged { .. }
            | Change::MessageDeleted { .. }
            | Change::LabelDefinitionsChanged
            | Change::FactsRefreshed { .. }
            | Change::DraftSaved { .. }
            | Change::DraftRemoved { .. }
            | Change::DraftSent { .. }
            | Change::SubmissionChanged { .. } => None,
        })
        .collect()
}

async fn imports_carry_envelopes<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![import("a", &["INBOX"], 1), import("b", &["INBOX"], 2)];
    apply(store, &c).await?;
    let mut deleted = commit(&snapshot, 1);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("b".into()),
        evidence: DeletionEvidence::History { at: HistoryId(3) },
    }];
    apply(store, &deleted).await?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let views = store
        .messages(&account(), &[MessageId("a".into())])
        .await
        .map_err(|e| format!("{e:?}"))?;
    let stored = views.first().and_then(|view| view.content.as_ref());
    expect(
        stored.is_some_and(|content| content.headers.subject.as_deref() == Some("Subject a")),
        "the import is stored with its header facts",
    )?;
    expect(
        imports(&page.changes) == vec![("a", stored), ("b", None)],
        "an import carries what the mirror stores, nothing once deleted",
    )?;
    expect(
        page.changes
            .iter()
            .filter(|entry| !matches!(entry.change, Change::MessageImported { .. }))
            .all(|entry| entry.content.is_none()),
        "other kinds carry no content",
    )
}

async fn a_large_commit_arrives_in_bounded_pages<S: Store>(store: &S) -> Result<(), String> {
    // More imports than one chunk of ids, in one commit (of imports only:
    // the messages were discovered before).
    const COUNT: u64 = 1_200;
    let snapshot = claim(store).await?;
    let ids: Vec<String> = (0..COUNT).map(|n| format!("m{n:04}")).collect();
    let mut seen = commit(&snapshot, 0);
    seen.messages = ids.iter().map(|id| observe(id, &["INBOX"], 1)).collect();
    apply(store, &seen).await?;
    let since = state(store).await?;
    let mut c = commit(&snapshot, 1);
    c.messages = ids.iter().map(|id| import(id, &["INBOX"], 1)).collect();
    apply(store, &c).await?;
    let (entries, sizes) = read_all(store, since.into(), 500).await?;
    expect(sizes == [500, 500, 200], "pages of at most 500")?;
    let entries = imports(&entries);
    expect(
        u64::try_from(entries.len()) == Ok(COUNT)
            && entries
                .iter()
                .map(|(id, _)| *id)
                .eq(ids.iter().map(String::as_str)),
        "every import arrives once, in order",
    )?;
    expect(
        entries.iter().all(|(id, content)| {
            content.is_some_and(|content| {
                content.headers.subject.as_deref() == Some(format!("Subject {id}").as_str())
                    && content.blob.0 == format!("{id}.eml")
            })
        }),
        "every import carries its own envelope",
    )
}

fn ids(ids: &[&str]) -> Vec<MessageId> {
    ids.iter().map(|id| MessageId((*id).into())).collect()
}

/// Discover `names` with their imports queued at Backfill, due at once.
async fn pending_backfill<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    seq: u64,
    names: &[&str],
) -> Result<(), String> {
    let mut c = commit(snapshot, seq);
    c.job_plan.priority = Priority::Backfill;
    c.messages = names.iter().map(|id| observe(id, &["INBOX"], 1)).collect();
    let outcome = apply(store, &c).await?;
    expect(
        matches!(outcome, CommitOutcome::Applied { .. }),
        "the discovery must apply",
    )
}

async fn prioritise<S: Store>(
    store: &S,
    account: &AccountId,
    names: &[&str],
    now: i64,
) -> Result<Prioritised, String> {
    store
        .prioritise(account, &ids(names), Timestamp(now))
        .await
        .map_err(|e| format!("{e:?}"))
}

/// Claim up to `limit` jobs of at least `floor` due at `now`.
async fn claim_at<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    limit: u32,
    now: i64,
    attempt: u64,
    floor: Priority,
) -> Result<Vec<mailtide::jobs::ClaimedJob>, String> {
    store
        .claim_jobs(
            &account(),
            (snapshot.epoch, snapshot.account_generation),
            limit,
            Timestamp(now),
            AttemptId(attempt),
            floor,
        )
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(claimed)
}

/// The claimed jobs as (message, class).
fn classes(jobs: &[mailtide::jobs::ClaimedJob]) -> Vec<(String, Priority)> {
    jobs.iter()
        .map(|job| {
            (
                job.kind()
                    .message()
                    .map_or_else(String::new, |m| m.0.clone()),
                job.priority,
            )
        })
        .collect()
}

async fn prioritise_raises_queued_imports<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    pending_backfill(store, &snapshot, 0, &["a", "b", "c"]).await?;
    let report = prioritise(store, &account(), &["b"], 0).await?;
    expect(report.queued == ids(&["b"]), &format!("{report:?}"))?;
    let first = claim_at(store, &snapshot, 1, 0, 1, Priority::Backfill).await?;
    expect(
        classes(&first) == vec![("b".to_owned(), Priority::Foreground)],
        &format!("the opened message is claimed first, got {first:?}"),
    )?;
    let rest = claim_at(store, &snapshot, 10, 0, 2, Priority::Backfill).await?;
    expect(
        classes(&rest)
            == vec![
                ("a".to_owned(), Priority::Backfill),
                ("c".to_owned(), Priority::Backfill),
            ],
        &format!("the others keep their class, got {rest:?}"),
    )
}

async fn prioritise_is_unfenced<S: Store>(store: &S) -> Result<(), String> {
    let first = claim(store).await?;
    pending_backfill(store, &first, 0, &["a"]).await?;
    let held = claim_at(store, &first, 10, 0, 1, Priority::Backfill).await?;
    expect(held.len() == 1, "engine 1 holds the import")?;
    let second = claim(store).await?;
    let report = prioritise(store, &account(), &["a"], 0).await?;
    expect(
        report.queued == ids(&["a"]),
        "prioritise needs no epoch, and a released job is still queued",
    )?;
    let jobs = claim_at(store, &second, 10, 0, 2, Priority::Backfill).await?;
    expect(
        classes(&jobs) == vec![("a".to_owned(), Priority::Foreground)],
        &format!("engine 2 runs it in the Foreground class, got {jobs:?}"),
    )?;
    let stale = store
        .claim_jobs(
            &account(),
            (first.epoch, first.account_generation),
            10,
            Timestamp(0),
            AttemptId(3),
            Priority::Backfill,
        )
        .await;
    expect(
        stale
            == Ok(mailtide::jobs::ClaimOutcome::Rejected(
                Rejection::StaleEpoch,
            )),
        "engine 1's claims are still refused",
    )
}

async fn prioritise_reports_what_it_could_not_raise<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        import("done", &["INBOX"], 1),
        observe("gone", &["INBOX"], 1),
        observe("stuck", &["INBOX"], 1),
    ];
    apply(store, &c).await?;
    let mut deleted = commit(&snapshot, 1);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("gone".into()),
        evidence: DeletionEvidence::History { at: HistoryId(2) },
    }];
    apply(store, &deleted).await?;
    let stuck = claim_all(store, &snapshot, 1)
        .await?
        .into_iter()
        .find(|job| job.kind() == JobKind::Import(MessageId("stuck".into())))
        .ok_or("the import of stuck is claimable")?;
    let mut block = commit(&snapshot, 2);
    block.claim = Some(stuck.claim());
    block.jobs = vec![JobOp::Finish {
        claim: stuck.claim(),
        outcome: JobOutcome::Block(mailtide::retry::BlockingFailure {
            class: mailtide::retry::Blocking::Permanent,
            detail: "malformed".into(),
        }),
    }];
    apply(store, &block).await?;
    let jobs = |status: Option<mailtide::status::AccountStatus>| status.map(|s| s.jobs);
    let before = jobs(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?,
    );
    let report = prioritise(store, &account(), &["done", "never", "gone", "stuck"], 0).await?;
    expect(
        report
            == Prioritised {
                imported: ids(&["done"]),
                unknown: ids(&["never", "gone"]),
                blocked: ids(&["stuck"]),
                ..Prioritised::default()
            },
        &format!("{report:?}"),
    )?;
    let after = jobs(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?,
    );
    expect(before == after, "no job is created, removed or unblocked")
}

async fn prioritise_keeps_a_failed_imports_backoff<S: Store>(store: &S) -> Result<(), String> {
    const BACKOFF: i64 = 60_000;
    let snapshot = claim(store).await?;
    pending_backfill(store, &snapshot, 0, &["a"]).await?;
    let [job] = <[_; 1]>::try_from(claim_all(store, &snapshot, 1).await?)
        .map_err(|jobs| format!("one job, got {jobs:?}"))?;
    let mut failed = commit(&snapshot, 1);
    failed.claim = Some(job.claim());
    failed.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Retry {
            due_at: Timestamp(BACKOFF),
        },
    }];
    apply(store, &failed).await?;
    let report = prioritise(store, &account(), &["a"], 1_000).await?;
    expect(
        report.queued == ids(&["a"]),
        "a backing-off import is raised",
    )?;
    let early = claim_at(store, &snapshot, 10, BACKOFF - 1, 2, Priority::Backfill).await?;
    expect(early.is_empty(), "the backoff stands")?;
    let due = claim_at(store, &snapshot, 10, BACKOFF, 3, Priority::Backfill).await?;
    expect(
        classes(&due) == vec![("a".to_owned(), Priority::Foreground)]
            && due.first().map(|job| job.failed_attempts) == Some(1),
        &format!("raised, with its failed attempt counted, got {due:?}"),
    )
}

async fn prioritise_survives_a_running_claim<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    pending_backfill(store, &snapshot, 0, &["a", "b"]).await?;
    let running = claim_all(store, &snapshot, 1).await?;
    let report = prioritise(store, &account(), &["a", "b"], 0).await?;
    expect(
        report.queued == ids(&["a", "b"]),
        "running imports are raised for their next attempt",
    )?;
    for (seq, job) in (1..).zip(&running) {
        let outcome = if job.kind() == JobKind::Import(MessageId("a".into())) {
            JobOutcome::Done
        } else {
            JobOutcome::Retry {
                due_at: Timestamp(0),
            }
        };
        let mut finish = commit(&snapshot, seq);
        finish.claim = Some(job.claim());
        finish.jobs = vec![JobOp::Finish {
            claim: job.claim(),
            outcome,
        }];
        let applied = apply(store, &finish).await?;
        expect(
            matches!(applied, CommitOutcome::Applied { skipped: 0, .. }),
            "the claim still holds after prioritise",
        )?;
    }
    let next = claim_all(store, &snapshot, 2).await?;
    expect(
        classes(&next) == vec![("b".to_owned(), Priority::Foreground)],
        &format!("the finished job is gone, the retried one is Foreground, got {next:?}"),
    )
}

async fn prioritise_respects_the_foreground_cap<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let names: Vec<String> = (0..FOREGROUND_IMPORT_CAP + 5)
        .map(|n| format!("m{n:02}"))
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    pending_backfill(store, &snapshot, 0, &names).await?;
    let report = prioritise(store, &account(), &names, 0).await?;
    expect(
        report.queued == ids(&names[..FOREGROUND_IMPORT_CAP])
            && report.over_limit == ids(&names[FOREGROUND_IMPORT_CAP..]),
        &format!("the first {FOREGROUND_IMPORT_CAP} are raised, got {report:?}"),
    )?;
    let raised = claim_at(store, &snapshot, 100, 0, 1, Priority::Foreground).await?;
    expect(
        raised.len() == FOREGROUND_IMPORT_CAP,
        &format!(
            "{FOREGROUND_IMPORT_CAP} Foreground imports, got {}",
            raised.len()
        ),
    )?;
    let rest = claim_at(store, &snapshot, 100, 0, 2, Priority::Backfill).await?;
    expect(
        rest.len() == 5 && rest.iter().all(|job| job.priority == Priority::Backfill),
        &format!("the rest stay in their class, got {rest:?}"),
    )?;
    let stranger = AccountId("stranger@example.com".into());
    let report = prioritise(store, &stranger, &["a", "a", "b"], 0).await?;
    expect(
        report == Prioritised::unknown(&ids(&["a", "b"])),
        "an untracked account answers every id as unknown",
    )
}

async fn prioritise_leaves_the_feed_alone<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    pending_backfill(store, &snapshot, 0, &["a", "b"]).await?;
    let state = |status: Option<mailtide::status::AccountStatus>| status.map(|s| s.state);
    let before = state(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?,
    );
    let feed_before = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let report = prioritise(store, &account(), &["a"], 0).await?;
    expect(report.queued == ids(&["a"]), "raised")?;
    let after = state(
        store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?,
    );
    let feed_after = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(before == after, "the state string does not move")?;
    expect(feed_before == feed_after, "no feed entry is written")
}

/// The feed's import entries, by message, with whether they carry content.
fn has_content(entries: &[ChangeEntry]) -> Vec<(&str, bool)> {
    imports(entries)
        .into_iter()
        .map(|(id, content)| (id, content.is_some()))
        .collect()
}

async fn a_page_hydrates_only_its_own_imports<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    // Each new import logs a discovery and an import: eight entries.
    let mut c = commit(&snapshot, 0);
    c.messages = ["a", "b", "c", "d"]
        .iter()
        .zip(1..)
        .map(|(id, checkpoint)| import(id, &["INBOX"], checkpoint))
        .collect();
    apply(store, &c).await?;
    let mut deleted = commit(&snapshot, 1);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("c".into()),
        evidence: DeletionEvidence::History { at: HistoryId(9) },
    }];
    apply(store, &deleted).await?;
    let first = store
        .changes(&account(), StateSeq(0).into(), 4)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let second = store
        .changes(&account(), first.next, 4)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        has_content(&first.changes) == [("a", true), ("b", true)],
        "the first page's imports carry their content",
    )?;
    expect(
        has_content(&second.changes) == [("c", false), ("d", true)],
        "a deleted import has none; its neighbour in the page keeps its own",
    )?;
    expect(
        first
            .changes
            .iter()
            .chain(&second.changes)
            .filter(|entry| !matches!(entry.change, Change::MessageImported { .. }))
            .all(|entry| entry.content.is_none()),
        "other kinds carry no content",
    )
}

// ------------------------------------------------------------ consumer cursors

/// Compaction no further than `through`, as before consumers existed.
fn bound(through: StateSeq) -> Retention {
    Retention::new(Timestamp(0)).through(through)
}

/// The idle limit the consumer cases use.
const MAX_IDLE: std::time::Duration = std::time::Duration::from_hours(1);
const MAX_IDLE_MS: i64 = 3_600_000;

/// Compaction at `now` with no bound and [`MAX_IDLE`].
fn at(now: i64) -> Retention {
    Retention {
        through: None,
        now: Timestamp(now),
        max_idle: MAX_IDLE,
    }
}

fn consumer(name: &str) -> ConsumerName {
    ConsumerName::parse(name).unwrap_or_else(|_| unreachable!("a valid name"))
}

async fn ack<S: Store>(
    store: &S,
    name: &str,
    at: impl Into<FeedCursor>,
    now: i64,
) -> Result<AckOutcome, String> {
    store
        .ack(
            &account(),
            &consumer(name),
            FeedPosition {
                generation: GENERATION,
                at: at.into(),
            },
            Timestamp(now),
        )
        .await
        .map_err(|e| format!("{e:?}"))
}

/// An ack that must register or move the cursor.
async fn acked<S: Store>(
    store: &S,
    name: &str,
    at: impl Into<FeedCursor>,
    now: i64,
) -> Result<(), String> {
    match ack(store, name, at, now).await? {
        AckOutcome::Acked(_) => Ok(()),
        other => Err(format!("ack of {name} refused: {other:?}")),
    }
}

async fn compact<S: Store>(store: &S, retention: &Retention) -> Result<u64, String> {
    store
        .compact(&account(), retention)
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn feed<S: Store>(store: &S, since: impl Into<FeedCursor>) -> Result<ChangeFeed, String> {
    store
        .changes(&account(), since.into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
}

/// Three commits discovering `a`, `b` and `c`; their states.
async fn three_commits<S: Store>(store: &S) -> Result<[StateSeq; 3], String> {
    let snapshot = claim(store).await?;
    Ok([
        discover(store, &snapshot, 0, &["a"]).await?,
        discover(store, &snapshot, 1, &["b"]).await?,
        discover(store, &snapshot, 2, &["c"]).await?,
    ])
}

async fn compaction_waits_for_the_slowest_consumer<S: Store>(store: &S) -> Result<(), String> {
    let [first, _, third] = three_commits(store).await?;
    acked(store, "slow", first, 0).await?;
    acked(store, "fast", third, 0).await?;
    expect(
        compact(store, &at(0)).await? == 1,
        "only the first commit goes",
    )?;
    let rest = feed(store, first).await.and_then(page)?;
    expect(
        discovered(&rest.changes) == ["b", "c"],
        "the slow consumer reads on",
    )?;
    acked(store, "slow", third, 1).await?;
    expect(
        compact(store, &at(1)).await? == 2,
        "once it acks the head, the rest goes",
    )
}

async fn compaction_without_consumers_is_unchanged<S: Store>(store: &S) -> Result<(), String> {
    let [_, second, _] = three_commits(store).await?;
    expect(
        compact(store, &at(0)).await? == 0,
        "no bound and no consumer: nothing",
    )?;
    expect(
        compact(store, &bound(second)).await? == 2,
        "an explicit bound: exactly through it",
    )?;
    expect(
        feed(store, StateSeq(0)).await?
            == ChangeFeed::TooOld {
                generation: GENERATION,
                oldest: second,
            },
        "the floor is the bound",
    )
}

async fn an_explicit_bound_cannot_pass_a_live_consumer<S: Store>(store: &S) -> Result<(), String> {
    let [first, _, third] = three_commits(store).await?;
    acked(store, "reader", first, 0).await?;
    let mut retention = at(0);
    retention.through = Some(third);
    expect(compact(store, &retention).await? == 1, "commit 1 only")?;
    let rest = feed(store, first).await.and_then(page)?;
    expect(
        discovered(&rest.changes) == ["b", "c"],
        "the consumer continues",
    )
}

async fn an_idle_consumer_is_cut_off_after_max_idle<S: Store>(store: &S) -> Result<(), String> {
    let [first, _, third] = three_commits(store).await?;
    let t0 = 1_000;
    acked(store, "idle", first, t0).await?;
    expect(
        compact(store, &at(t0 + MAX_IDLE_MS - 1)).await? == 1,
        "still live: only what it acknowledged goes",
    )?;
    expect(
        matches!(feed(store, first).await?, ChangeFeed::Page(_)),
        "its entries are kept",
    )?;
    expect(
        compact(store, &at(t0 + MAX_IDLE_MS + 1)).await? == 2,
        "idle: its entries go",
    )?;
    let too_old = ChangeFeed::TooOld {
        generation: GENERATION,
        oldest: third,
    };
    expect(
        feed(store, first).await? == too_old,
        "its next read is too old",
    )?;
    let list = store
        .consumers(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        list.cursors.len() == 1 && list.cursors[0].is_lost(list.floor),
        "it is listed as lost",
    )?;
    expect(
        ack(store, "idle", first, t0 + MAX_IDLE_MS + 2).await?
            == AckOutcome::TooOld {
                generation: GENERATION,
                oldest: third,
            },
        "an ack at its old position is too old",
    )
}

async fn a_caught_up_consumer_survives_a_quiet_period<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let head = discover(store, &snapshot, 0, &["a"]).await?;
    acked(store, "reader", head, 0).await?;
    // Compactions every half idle limit for three limits; no acks.
    let mut now = 0;
    for _ in 0..6 {
        now += MAX_IDLE_MS / 2;
        compact(store, &at(now)).await?;
    }
    discover(store, &snapshot, 1, &["b"]).await?;
    discover(store, &snapshot, 2, &["c"]).await?;
    now += MAX_IDLE_MS / 2;
    compact(store, &at(now)).await?;
    let rest = feed(store, head).await.and_then(page)?;
    expect(
        discovered(&rest.changes) == ["b", "c"],
        "nothing after its position is removed",
    )
}

async fn a_lost_consumer_can_start_again<S: Store>(store: &S) -> Result<(), String> {
    let [first, _, third] = three_commits(store).await?;
    acked(store, "reader", first, 0).await?;
    compact(store, &at(MAX_IDLE_MS + 1)).await?;
    expect(
        matches!(feed(store, first).await?, ChangeFeed::TooOld { .. }),
        "cut off",
    )?;
    // Rebuilt from the mirror, it registers again at the head.
    acked(store, "reader", third, MAX_IDLE_MS + 2).await?;
    let snapshot = claim(store).await?;
    discover(store, &snapshot, 0, &["d"]).await?;
    expect(
        compact(store, &at(MAX_IDLE_MS + 3)).await? == 0,
        "it holds the log from there",
    )?;
    let rest = feed(store, third).await.and_then(page)?;
    expect(discovered(&rest.changes) == ["d"], "and reads on")
}

async fn a_dropped_consumer_stops_holding_the_log<S: Store>(store: &S) -> Result<(), String> {
    let [first, _, third] = three_commits(store).await?;
    acked(store, "slow", first, 0).await?;
    acked(store, "fast", third, 0).await?;
    let drop = || async {
        store
            .drop_consumer(&account(), &consumer("slow"))
            .await
            .map_err(|e| format!("{e:?}"))
    };
    expect(drop().await?, "dropped once")?;
    expect(!drop().await?, "not twice")?;
    expect(
        compact(store, &at(0)).await? == 3,
        "the next compaction no longer waits for it",
    )
}

async fn acks_are_unfenced_and_never_touch_the_mirror<S: Store>(store: &S) -> Result<(), String> {
    let old = claim(store).await?;
    let mut c = commit(&old, 0);
    c.messages = vec![import("a", &["INBOX"], 1)];
    apply(store, &c).await?;
    let head = state(store).await?;
    let read = || async {
        let status = store
            .status(&account())
            .await
            .map_err(|e| format!("{e:?}"))?
            .ok_or("status")?;
        let views = store
            .messages(&account(), &[MessageId("a".into())])
            .await
            .map_err(|e| format!("{e:?}"))?;
        let log = feed(store, StateSeq(0)).await?;
        Ok::<_, String>((
            status.state,
            status.messages,
            status.jobs,
            status.epoch,
            views,
            log,
        ))
    };
    let before = read().await?;
    acked(store, "reader", head, 0).await?;
    expect(read().await? == before, "an ack changes nothing else")?;
    // A newer engine claims the account: acks still land, and commits
    // before and after one apply.
    let new = claim(store).await?;
    let mut next = commit(&new, 0);
    next.messages = vec![observe("b", &["INBOX"], 2)];
    expect(
        matches!(apply(store, &next).await?, CommitOutcome::Applied { .. }),
        "the engine's commit before the ack applies",
    )?;
    acked(store, "reader", state(store).await?, 1).await?;
    let mut after = commit(&new, 1);
    after.messages = vec![observe("c", &["INBOX"], 3)];
    expect(
        matches!(apply(store, &after).await?, CommitOutcome::Applied { .. }),
        "and the one after it",
    )
}

async fn forget_removes_cursors_and_a_new_generation_starts_clean<S: Store>(
    store: &S,
) -> Result<(), String> {
    let [first, ..] = three_commits(store).await?;
    acked(store, "reader", first, 0).await?;
    store
        .forget(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    store
        .track(&account(), GENERATION + 1)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let list = store
        .consumers(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        list.cursors.is_empty() && list.generation == GENERATION + 1,
        "no cursors in the new generation",
    )?;
    let snapshot = store
        .claim(&account(), ENGINE_VERSION)
        .await
        .map_err(|e| format!("{e:?}"))?;
    discover(store, &snapshot, 0, &["a"]).await?;
    expect(
        compact(store, &at(MAX_IDLE_MS * 10)).await? == 0,
        "no bound and no consumer: nothing is compacted",
    )
}

async fn a_consumer_inside_a_commit_keeps_it<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let commit = discover(store, &snapshot, 0, &["a", "b", "c"]).await?;
    let inside = FeedCursor {
        seq: commit,
        entry: Some(0),
    };
    acked(store, "reader", inside, 0).await?;
    expect(compact(store, &at(0)).await? == 0, "the commit stays")?;
    let rest = feed(store, inside).await.and_then(page)?;
    expect(
        discovered(&rest.changes) == ["b", "c"],
        "the rest of the commit is read",
    )
}

/// `Store::locate`: a row with content, a row without, a tombstone and an
/// unknown id are told apart, for a full page of 500 ids, by a read that
/// claims nothing; an untracked account holds nothing.
async fn locate<S: Store>(store: &S) -> Result<(), String> {
    let untracked = store
        .locate(&account(), &ids(&["a"]))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        untracked == [(MessageId("a".into()), Located::Absent)],
        "an untracked account holds nothing",
    )?;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        import("stored", &["INBOX"], 2),
        observe("queued", &["INBOX"], 3),
        observe("gone", &["INBOX"], 4),
    ];
    apply(store, &c).await?;
    let mut c = commit(&snapshot, 1);
    c.messages = vec![MessageOp::Tombstone {
        id: MessageId("gone".into()),
        evidence: DeletionEvidence::History { at: HistoryId(5) },
    }];
    apply(store, &c).await?;
    let before = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mut asked = ids(&["queued", "unknown", "stored", "gone"]);
    asked.extend((0..496).map(|n| MessageId(format!("other-{n}"))));
    let located = store
        .locate(&account(), &asked)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(located.len() == 500, "one answer per id")?;
    expect(
        located[..4]
            == [
                (MessageId("queued".into()), Located::Row { imported: false }),
                (MessageId("unknown".into()), Located::Absent),
                (MessageId("stored".into()), Located::Row { imported: true }),
                (MessageId("gone".into()), Located::Tombstone),
            ],
        &format!("rows, tombstones and absent ids are told apart: {located:?}"),
    )?;
    expect(
        located[4..].iter().all(|(_, at)| *at == Located::Absent),
        "every other id is absent",
    )?;
    let after = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(before == after, "locate claims and writes nothing")?;
    let mut later = commit(&snapshot, 2);
    later.messages = vec![observe("later", &["INBOX"], 6)];
    expect(
        matches!(apply(store, &later).await?, CommitOutcome::Applied { .. }),
        "the engine keeps its claim",
    )
}

/// A row as a build from before message facts wrote it: an import that
/// carries none serialises exactly as that build did.
async fn content_written_without_facts_reads_back<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut old = import("a", &["INBOX"], 1);
    if let MessageOp::MarkImported { facts, .. } = &mut old {
        *facts = None;
    }
    let mut c = commit(&snapshot, 0);
    c.messages = vec![old, import("b", &["INBOX"], 2)];
    apply(store, &c).await?;
    let content = |id: &str| {
        let id = id.to_owned();
        async move {
            view(store, &id)
                .await?
                .content
                .ok_or_else(|| format!("{id} is imported"))
        }
    };
    let a = content("a").await?;
    expect(a.facts.is_none(), "a row without facts reads as None")?;
    expect(
        a.headers.subject.as_deref() == Some("Subject a"),
        "the rest of the record reads as written",
    )?;
    expect(
        content("b").await?.facts == Some(facts_of("b")),
        "a row with facts reads them back",
    )?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    expect(
        page.changes.iter().any(|entry| {
            matches!(&entry.change, Change::MessageImported { id, .. } if id.0 == "a")
                && entry.content.as_ref().is_some_and(|c| c.facts.is_none())
        }),
        "its import entry carries the content with no facts",
    )
}

/// An import of `id` that carries no facts (as before they existed).
fn import_without_facts(id: &str, checkpoint: u64) -> MessageOp {
    let mut op = import(id, &["INBOX"], checkpoint);
    if let MessageOp::MarkImported { facts, .. } = &mut op {
        *facts = None;
    }
    op
}

/// Facts extracted again for `id`, whose row holds a 100-byte blob.
fn update(id: &str) -> FactsUpdate {
    FactsUpdate {
        id: MessageId(id.into()),
        blob: BlobRef(format!("{id}.eml")),
        read_size: 100,
        size: 100,
        facts: MessageFacts {
            precedence: Some("bulk".into()),
            ..facts_of(id)
        },
    }
}

async fn refresh<S: Store>(store: &S, updates: &[FactsUpdate]) -> Result<u32, String> {
    store
        .refresh_facts(&account(), updates)
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn a_facts_refresh_is_conditional_and_atomic<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![
        import_without_facts("a", 1),
        import("b", &["INBOX"], 2),
        import_without_facts("c", 3),
    ];
    apply(store, &c).await?;
    let head = page(
        store
            .changes(&account(), StateSeq(0).into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?
    .head;
    let other_blob = FactsUpdate {
        blob: BlobRef("elsewhere.eml".into()),
        ..update("c")
    };
    let applied = refresh(store, &[update("a"), update("b"), other_blob, update("d")]).await?;
    expect(applied == 1, "only the stale row of the same blob applies")?;
    expect(
        view(store, "a").await?.content.and_then(|c| c.facts) == Some(update("a").facts),
        "a's facts are refreshed",
    )?;
    expect(
        view(store, "b").await?.content.and_then(|c| c.facts) == Some(facts_of("b")),
        "b was current and is untouched",
    )?;
    expect(
        view(store, "c")
            .await?
            .content
            .and_then(|c| c.facts)
            .is_none(),
        "c's blob is another one: untouched",
    )?;
    let after = page(
        store
            .changes(&account(), head.into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?;
    expect(
        after.changes.len() == 1 && after.changes.iter().all(|e| e.state == after.head),
        "one entry, in one new state",
    )?;
    let unknown = AccountId("nobody@example.com".into());
    expect(
        store
            .refresh_facts(&unknown, &[update("a")])
            .await
            .map_err(|e| format!("{e:?}"))?
            == 0,
        "an unknown account applies nothing",
    )
}

async fn a_facts_refresh_is_not_fenced_and_does_not_supersede<S: Store>(
    store: &S,
) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![import_without_facts("a", 1)];
    apply(store, &c).await?;
    expect(
        refresh(store, &[update("a")]).await? == 1,
        "it applies while an engine holds the account",
    )?;
    let status = store
        .status(&account())
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("tracked")?;
    expect(status.epoch == snapshot.epoch, "the epoch is unchanged")?;
    let mut next = commit(&snapshot, 1);
    next.messages = vec![observe("a", &["INBOX", "STARRED"], 5)];
    expect(
        matches!(apply(store, &next).await?, CommitOutcome::Applied { .. }),
        "the engine's next commit is accepted",
    )?;
    expect(
        view(store, "a").await?.content.and_then(|c| c.facts) == Some(update("a").facts),
        "and leaves the refreshed facts",
    )
}

async fn import_and_refresh_entries_carry_the_current_content<S: Store>(
    store: &S,
) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    c.messages = vec![import_without_facts("a", 1)];
    apply(store, &c).await?;
    refresh(store, &[update("a")]).await?;
    let entries = |page: &mailtide::revision::ChangePage| {
        page.changes
            .iter()
            .filter(|entry| {
                matches!(
                    entry.change,
                    Change::MessageImported { .. } | Change::FactsRefreshed { .. }
                )
            })
            .map(|entry| entry.content.clone().map(|content| content.facts))
            .collect::<Vec<_>>()
    };
    let feed = page(
        store
            .changes(&account(), StateSeq(0).into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?;
    let refreshed = Some(Some(update("a").facts));
    expect(
        entries(&feed) == vec![refreshed.clone(), refreshed],
        "the import entry and the refresh entry both show the facts stored now",
    )?;
    let mut deleted = commit(&snapshot, 1);
    deleted.messages = vec![MessageOp::Tombstone {
        id: MessageId("a".into()),
        evidence: DeletionEvidence::History { at: HistoryId(4) },
    }];
    apply(store, &deleted).await?;
    let feed = page(
        store
            .changes(&account(), StateSeq(0).into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?;
    expect(
        entries(&feed) == vec![None, None],
        "nothing once the message is deleted",
    )
}

/// A user label with both visibilities and a colour.
fn styled(id: &str, name: &str) -> Label {
    Label {
        list_visibility: Some(LabelListVisibility::ShowIfUnread),
        message_visibility: Some(MessageListVisibility::Hide),
        color: Some(LabelColor {
            text: "#ffffff".into(),
            background: "#16a766".into(),
        }),
        ..label(id, name, LabelKind::User)
    }
}

async fn record_label<S: Store>(store: &S, op: &LabelOp) -> Result<(), String> {
    store
        .record_label(&account(), op)
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn label_generation<S: Store>(store: &S, account: &AccountId) -> Result<u64, String> {
    store
        .label_generation(account)
        .await
        .map_err(|e| format!("{e:?}"))
}

/// Every store keeps both visibilities and the colour; `record_label`
/// writes Gmail's answer to a local write (definition, strip, feed entries)
/// in one go and bumps the generation, which fences a listing sent before
/// it; `forget` deletes all of it.
async fn label_attributes_and_writes<S: Store>(store: &S) -> Result<(), String> {
    let stranger = AccountId("stranger@example.com".into());
    expect(
        store
            .record_label(&stranger, &LabelOp::Upsert(styled("Label_1", "A")))
            .await
            == Err(StoreError::NotTracked),
        "an untracked account records nothing",
    )?;
    expect(
        label_generation(store, &stranger).await? == 0,
        "an untracked account is at generation 0",
    )?;
    let snapshot = claim(store).await?;
    let inbox = Label {
        list_visibility: Some(LabelListVisibility::Show),
        message_visibility: Some(MessageListVisibility::Show),
        ..label("INBOX", "INBOX", LabelKind::System)
    };
    let unread = label("UNREAD", "UNREAD", LabelKind::System);
    let initial = vec![
        inbox.clone(),
        styled("Label_1", "Travel"),
        label("Label_2", "Receipts", LabelKind::User),
        unread.clone(),
    ];
    let mut first = commit(&snapshot, 0);
    first.labels = vec![listing(initial.clone())];
    first.messages = vec![observe("a", &["INBOX", "Label_2"], 1)];
    apply(store, &first).await?;
    expect(
        labels(store, &account()).await? == initial,
        "visibility and colour round-trip; none reads as none",
    )?;
    let generation = label_generation(store, &account()).await?;
    expect(generation == 0, "no local write yet")?;
    let created = Label {
        color: None,
        ..styled("Label_3", "New")
    };
    record_label(store, &LabelOp::Upsert(created.clone())).await?;
    record_label(
        store,
        &LabelOp::Remove {
            id: LabelId("Label_2".into()),
            at: Timestamp(10),
        },
    )
    .await?;
    expect(
        label_generation(store, &account()).await? == 2,
        "each local write bumps the generation",
    )?;
    expect(
        view(store, "a").await?.labels == set(["INBOX"]),
        "a deleted label leaves the rows that carried it",
    )?;
    // A listing sent before the writes: stale, not applied.
    let mut stale = commit(&snapshot, 1);
    stale.labels = vec![listing(vec![
        inbox.clone(),
        label("Label_2", "Receipts", LabelKind::User),
        unread.clone(),
    ])];
    apply(store, &stale).await?;
    let current = vec![inbox, styled("Label_1", "Travel"), created, unread];
    expect(
        labels(store, &account()).await? == current,
        "a stale listing neither removes a new label nor restores a deleted one",
    )?;
    // An observation from before the deletion keeps it off the row.
    let mut late = commit(&snapshot, 2);
    late.messages = vec![observe("a", &["INBOX", "Label_2"], 2)];
    apply(store, &late).await?;
    expect(
        view(store, "a").await?.labels == set(["INBOX"]),
        "a remembered-deleted id is not stored again",
    )?;
    let page = store
        .changes(&account(), StateSeq(0).into(), 100)
        .await
        .map_err(|e| format!("{e:?}"))
        .and_then(page)?;
    let kinds: Vec<&Change> = page.changes.iter().map(|e| &e.change).collect();
    expect(
        kinds
            .iter()
            .filter(|c| ***c == Change::LabelDefinitionsChanged)
            .count()
            == 3,
        "the listing and both writes changed the definitions",
    )?;
    expect(
        kinds.iter().any(
            |c| matches!(c, Change::LabelsChanged { removed, .. } if *removed == set(["Label_2"])),
        ),
        "the strip is in the feed",
    )?;
    forgetting_drops_the_label_state(store).await
}

/// After [`label_attributes_and_writes`]: forget deletes the definitions,
/// the generation and the deleted memory with the account.
async fn forgetting_drops_the_label_state<S: Store>(store: &S) -> Result<(), String> {
    store
        .forget(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    store
        .track(&account(), GENERATION + 1)
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        labels(store, &account()).await?.is_empty()
            && label_generation(store, &account()).await? == 0,
        "forget deletes the definitions and the generation",
    )?;
    let snapshot = claim(store).await?;
    let mut again = commit(&snapshot, 0);
    again.messages = vec![observe("a", &["Label_2"], 1)];
    apply(store, &again).await?;
    expect(
        view(store, "a").await?.labels == set(["Label_2"]),
        "and the deleted memory",
    )
}

/// The SQL store finds the rows a removal touches by a text match on the
/// labels column; each is confirmed by the shared rule, so `Label_1` is
/// stripped and `Label_10`, `LabelX1` (`_` is a `LIKE` wildcard) and
/// `label_1` (`SQLite` compares ASCII case-insensitively) are not. Intents
/// on the label go, also on a row that does not carry it.
async fn removing_a_label_finds_exactly_the_rows_that_carry_it<S: Store>(
    store: &S,
) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut first = commit(&snapshot, 0);
    first.labels = vec![listing(
        [
            "INBOX", "UNREAD", "Label_1", "Label_10", "LabelX1", "label_1",
        ]
        .into_iter()
        .map(|id| label(id, id, LabelKind::User))
        .collect(),
    )];
    first.messages = vec![
        observe("a", &["Label_1"], 1),
        observe("b", &["Label_10"], 1),
        observe("c", &["LabelX1"], 1),
        observe("d", &["label_1"], 1),
        observe("e", &["Label_1", "Label_10"], 1),
        observe("f", &["INBOX"], 1),
    ];
    apply(store, &first).await?;
    let add_label_1 = ActionRequest::Messages {
        ids: vec![MessageId("f".into())],
        action: Action::ChangeLabels(
            mailtide::outbox::LabelDelta::new(vec![LabelId("Label_1".into())], Vec::new())
                .map_err(|e| e.to_string())?,
        ),
    };
    store
        .admit(&account(), &add_label_1, Timestamp(0))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        view(store, "f").await?.labels == set(["INBOX", "Label_1"]),
        "the action overlays",
    )?;
    record_label(
        store,
        &LabelOp::Remove {
            id: LabelId("Label_1".into()),
            at: Timestamp(5),
        },
    )
    .await?;
    let labels_of = |views: &[MessageView]| -> Vec<(String, LabelSet)> {
        views
            .iter()
            .map(|v| (v.id.0.clone(), v.labels.clone()))
            .collect()
    };
    let views = store
        .messages(&account(), &ids(&["a", "b", "c", "d", "e", "f"]))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        labels_of(&views)
            == vec![
                ("a".into(), set([])),
                ("b".into(), set(["Label_10"])),
                ("c".into(), set(["LabelX1"])),
                ("d".into(), set(["label_1"])),
                ("e".into(), set(["Label_10"])),
                ("f".into(), set(["INBOX"])),
            ],
        "exactly the rows carrying Label_1 lose it",
    )?;
    expect(
        views.iter().all(|v| v.pending_actions == 0),
        "the intent on the deleted label went",
    )?;
    // A listing sent after the write that lacks a label removes it the
    // same way.
    let mut later = commit(&snapshot, 1);
    later.labels = vec![LabelOp::ReplaceAll {
        labels: ["INBOX", "UNREAD", "LabelX1", "label_1"]
            .into_iter()
            .map(|id| label(id, id, LabelKind::User))
            .collect(),
        generation: label_generation(store, &account()).await?,
        at: Timestamp(6),
        removed: set(["Label_10"]),
    }];
    apply(store, &later).await?;
    let views = store
        .messages(&account(), &ids(&["b", "c", "d", "e"]))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        labels_of(&views)
            == vec![
                ("b".into(), set([])),
                ("c".into(), set(["LabelX1"])),
                ("d".into(), set(["label_1"])),
                ("e".into(), set([])),
            ],
        "a label the listing lacks leaves exactly its rows",
    )
}

/// A listing that lacks Gmail's system labels (empty, or cut short) is no
/// proof that what it lacks was deleted: every store applies none of it.
async fn an_incomplete_listing_changes_nothing<S: Store>(store: &S) -> Result<(), String> {
    let snapshot = claim(store).await?;
    let mut first = commit(&snapshot, 0);
    first.labels = vec![listing(vec![
        label("INBOX", "INBOX", LabelKind::System),
        label("UNREAD", "UNREAD", LabelKind::System),
        label("Label_1", "Travel", LabelKind::User),
    ])];
    first.messages = vec![observe("a", &["INBOX", "UNREAD", "Label_1"], 1)];
    apply(store, &first).await?;
    let before = labels(store, &account()).await?;
    for (seq, listed) in [
        (1, Vec::new()),
        (2, vec![label("Label_2", "Other", LabelKind::User)]),
        (3, vec![label("INBOX", "INBOX", LabelKind::System)]),
    ] {
        let mut cut = commit(&snapshot, seq);
        cut.labels = vec![listing(listed)];
        apply(store, &cut).await?;
        expect(
            labels(store, &account()).await? == before,
            "the definitions stay",
        )?;
        expect(
            view(store, "a").await?.labels == set(["INBOX", "Label_1", "UNREAD"]),
            "no row loses a label",
        )?;
    }
    Ok(())
}

// ------------------------------------------------------------ drafts

const TRACKING: &str = "conformance-tracking-01";

fn listed(id: &str, message: &str) -> mailtide::drafts::ListedDraft {
    listed_in_thread(id, message, "t")
}

fn listed_in_thread(id: &str, message: &str, thread: &str) -> mailtide::drafts::ListedDraft {
    mailtide::drafts::ListedDraft {
        id: mailtide::ids::DraftId(id.into()),
        message: MessageId(message.into()),
        thread_id: ThreadId(thread.into()),
    }
}

async fn drafts_for_threads_lookup<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::DraftWrite;
    use mailtide::ids::DraftId;

    // Untracked account and empty thread_ids return empty.
    let empty_untracked = store
        .drafts_for_threads(&account(), &[ThreadId("t1".into())])
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(empty_untracked.is_empty(), "untracked account is empty")?;

    let snapshot = claim(store).await?;
    let empty = store
        .drafts_for_threads(&account(), &[])
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(empty.is_empty(), "empty thread_ids returns empty")?;

    // Save drafts across three threads (two in t1, one in t2, one in t3).
    for (draft, msg, thread, token) in [
        ("r2", "m2", "t1", "conformance-draft-0002"),
        ("r1", "m1", "t2", "conformance-draft-0001"),
        ("r3", "m3", "t1", "conformance-draft-0003"),
        ("r4", "m4", "t3", "conformance-draft-0004"),
    ] {
        record(
            store,
            &DraftWrite::Saved {
                draft: listed_in_thread(draft, msg, thread),
                tracking_id: token.into(),
                created: true,
            },
            1,
        )
        .await?;
    }

    // Import m2 so its rfc822_message_id is populated in DraftView.
    let mut import = commit(&snapshot, 0);
    import.messages.push(MessageOp::MarkImported {
        observation: MessageObservation {
            id: MessageId("m2".into()),
            thread_id: ThreadId("t1".into()),
            labels: set(["DRAFT"]),
            checkpoint: HistoryId(1),
        },
        blob: BlobRef("m2.eml".into()),
        size: 10,
        internal_date: Timestamp(100),
        headers: Box::new(HeaderFacts {
            rfc822_message_id: Some("<draft-m2@example.com>".into()),
            ..HeaderFacts::default()
        }),
        facts: None,
    });
    apply(store, &import).await?;

    // Duplicate thread_ids and unknown thread_ids are handled; order is draft_id.
    let found = store
        .drafts_for_threads(
            &account(),
            &[
                ThreadId("t2".into()),
                ThreadId("t1".into()),
                ThreadId("t1".into()),
                ThreadId("t-missing".into()),
            ],
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let ids: Vec<&str> = found.iter().map(|d| d.draft_id.0.as_str()).collect();
    expect(
        ids == ["r1", "r2", "r3"],
        &format!("expected [r1, r2, r3], got {ids:?}"),
    )?;
    expect(
        found[1].rfc822_message_id.as_deref() == Some("<draft-m2@example.com>"),
        &format!("expected rfc822_message_id on r2: {:?}", found[1]),
    )?;
    expect(
        found[0].rfc822_message_id.is_none(),
        "unimported draft message has no rfc822_message_id",
    )?;

    // More than VIEW_CHUNK (500) thread_ids exercises chunking and global id sort.
    let mut many: Vec<ThreadId> = (0..505)
        .map(|i| ThreadId(format!("t-pad-{i:04}")))
        .collect();
    many.push(ThreadId("t3".into()));
    many.push(ThreadId("t2".into()));
    let chunked = store
        .drafts_for_threads(&account(), &many)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let chunked_ids: Vec<&DraftId> = chunked.iter().map(|d| &d.draft_id).collect();
    expect(
        chunked_ids == [&DraftId("r1".into()), &DraftId("r4".into())],
        &format!("chunked lookup order mismatch: {chunked_ids:?}"),
    )?;
    Ok(())
}

async fn record<S: Store>(
    store: &S,
    write: &mailtide::drafts::DraftWrite,
    at: i64,
) -> Result<mailtide::drafts::DraftRecorded, String> {
    store
        .record_draft(&account(), write, Timestamp(at))
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn draft_views<S: Store>(store: &S) -> Result<Vec<mailtide::drafts::DraftView>, String> {
    store
        .drafts(&account(), None, 100)
        .await
        .map_err(|e| format!("{e:?}"))
}

/// The generation a claim of the draft listing reads.
async fn claimed_generation<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    attempt: u64,
    at: i64,
) -> Result<Option<(u64, mailtide::jobs::ClaimedJob)>, String> {
    let jobs = claimed(
        store
            .claim_jobs(
                &account(),
                (snapshot.epoch, snapshot.account_generation),
                10,
                Timestamp(at),
                AttemptId(attempt),
                Priority::Backfill,
            )
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?;
    Ok(jobs.into_iter().find_map(|job| match job.work {
        mailtide::jobs::ClaimedWork::RefreshDrafts { generation, .. } => Some((generation, job)),
        _ => None,
    }))
}

/// Both futures, polled in turn until each is done: two callers in flight
/// at once on one store (separate pool connections where it has them).
async fn both<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let mut a = std::pin::pin!(a);
    let mut b = std::pin::pin!(b);
    let (mut left, mut right) = (None, None);
    std::future::poll_fn(move |cx| {
        if left.is_none()
            && let std::task::Poll::Ready(out) = a.as_mut().poll(cx)
        {
            left = Some(out);
        }
        if right.is_none()
            && let std::task::Poll::Ready(out) = b.as_mut().poll(cx)
        {
            right = Some(out);
        }
        match (left.take(), right.take()) {
            (Some(l), Some(r)) => std::task::Poll::Ready((l, r)),
            (l, r) => {
                left = l;
                right = r;
                std::task::Poll::Pending
            }
        }
    })
    .await
}

/// Two sends of one draft begun at once: exactly one wins.
async fn racing_sends<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::{DraftRecorded, DraftWrite};
    use mailtide::ids::DraftId;
    claim(store).await?;
    for round in 0..8 {
        let id = format!("race{round}");
        let save = DraftWrite::Saved {
            draft: listed(&id, &format!("m-{id}")),
            tracking_id: format!("tracking-race-{round:010}"),
            created: true,
        };
        record(store, &save, 1).await?;
        let begin = DraftWrite::BeginSend {
            draft: DraftId(id),
            retry_at: Timestamp(60_000),
        };
        let (a, b) = both(record(store, &begin, 2), record(store, &begin, 2)).await;
        let outcomes = [a?, b?];
        let winners = outcomes
            .iter()
            .filter(|o| matches!(o, DraftRecorded::Started { .. }))
            .count();
        let refused = outcomes
            .iter()
            .filter(|o| {
                **o == DraftRecorded::InProgress {
                    retry_at: Timestamp(60_000),
                }
            })
            .count();
        expect(
            winners == 1 && refused == 1,
            &format!("round {round}: one winner, one refused: {outcomes:?}"),
        )?;
    }
    Ok(())
}

async fn draft_rows<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::{DraftOp, DraftReconcile, DraftRecorded, DraftStatus, DraftWrite};
    use mailtide::ids::DraftId;
    let snapshot = claim(store).await?;
    let save = |message: &str| DraftWrite::Saved {
        draft: listed("r1", message),
        tracking_id: TRACKING.into(),
        created: true,
    };
    record(store, &save("m1"), 1).await?;
    record(store, &DraftWrite::Refresh { at: Timestamp(2) }, 2).await?;
    let Some((generation, job)) = claimed_generation(store, &snapshot, 1, 3).await? else {
        return Err("the listing was claimed".into());
    };
    // A local write after the claim fences that listing out.
    record(store, &save("m2"), 4).await?;
    let mut stale = commit(&snapshot, 0);
    stale.claim = Some(job.claim());
    stale.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    stale.drafts = vec![DraftOp::Reconcile(DraftReconcile {
        listed: Vec::new(),
        generation,
        claimed_at: Timestamp(3),
        grace: std::time::Duration::from_hours(1),
        every: std::time::Duration::from_mins(15),
        history_synced_at: None,
    })];
    apply(store, &stale).await?;
    let views = draft_views(store).await?;
    expect(views.len() == 1, "the older listing removed nothing")?;
    expect(
        views[0].message_id == MessageId("m2".into())
            && views[0].tracking_id.as_deref() == Some(TRACKING)
            && views[0].state == DraftStatus::Saved
            && views[0].rfc822_message_id.is_none(),
        &format!("the row as last saved: {views:?}"),
    )?;
    // Gmail's copy of the current message names its Message-ID.
    let mut c = commit(&snapshot, 1);
    // Gmail's copy carries the token the bytes were saved with.
    let mut draft_import = import("m2", &["DRAFT"], 5);
    if let MessageOp::MarkImported {
        facts: Some(facts), ..
    } = &mut draft_import
    {
        facts.tracking_id = Some(TRACKING.into());
    }
    c.messages = vec![draft_import];
    apply(store, &c).await?;
    let view = store
        .draft(&account(), &DraftId("r1".into()))
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        view.and_then(|v| v.rfc822_message_id).as_deref() == Some("<m2@example.com>"),
        "the Message-ID is Gmail's, read from the import",
    )?;
    // saved -> sending is a compare-and-set.
    let begin = DraftWrite::BeginSend {
        draft: DraftId("r1".into()),
        retry_at: Timestamp(60_000),
    };
    expect(
        matches!(
            record(store, &begin, 10).await?,
            DraftRecorded::Started { retry: false, .. }
        ),
        "the first send wins",
    )?;
    expect(
        record(store, &begin, 11).await?
            == DraftRecorded::InProgress {
                retry_at: Timestamp(60_000),
            },
        "a second is refused",
    )?;
    draft_rows_settle(store, &snapshot).await
}

/// The second half of [`draft_rows`]: a sending row settled by its sent
/// message's import, the feed in order, and forget.
async fn draft_rows_settle<S: Store>(store: &S, snapshot: &StoreSnapshot) -> Result<(), String> {
    use mailtide::drafts::{DraftWrite, RemovedReason};
    use mailtide::ids::DraftId;
    let save = |message: &str| DraftWrite::Saved {
        draft: listed("r1", message),
        tracking_id: TRACKING.into(),
        created: true,
    };
    // The sent message's import settles it by tracking id.
    let mut c = commit(snapshot, 2);
    c.messages = vec![MessageOp::MarkImported {
        observation: MessageObservation {
            id: MessageId("s1".into()),
            thread_id: ThreadId("t".into()),
            labels: set(["SENT"]),
            checkpoint: HistoryId(6),
        },
        blob: BlobRef("s1.eml".into()),
        size: 10,
        internal_date: Timestamp(0),
        headers: Box::new(HeaderFacts::default()),
        facts: Some(Box::new(mailtide::gmail::MessageFacts {
            tracking_id: Some(TRACKING.into()),
            ..mailtide::gmail::MessageFacts::empty()
        })),
    }];
    apply(store, &c).await?;
    expect(draft_views(store).await?.is_empty(), "the sent draft left")?;
    record(store, &save("m3"), 20).await?;
    record(
        store,
        &DraftWrite::Removed {
            draft: DraftId("r1".into()),
            reason: RemovedReason::Deleted,
        },
        21,
    )
    .await?;
    let entries: Vec<Change> = page(
        store
            .changes(&account(), StateSeq(0).into(), 100)
            .await
            .map_err(|e| format!("{e:?}"))?,
    )?
    .changes
    .into_iter()
    .map(|entry| entry.change)
    .filter(|change| {
        matches!(
            change,
            Change::DraftSaved { .. } | Change::DraftRemoved { .. } | Change::DraftSent { .. }
        )
    })
    .collect();
    let kinds: Vec<&str> = entries
        .iter()
        .map(|change| match change {
            Change::DraftSaved { .. } => "saved",
            Change::DraftRemoved { .. } => "removed",
            Change::DraftSent { .. } => "sent",
            _ => "other",
        })
        .collect();
    expect(
        kinds == ["saved", "saved", "sent", "saved", "removed"],
        &format!("the feed in order: {entries:?}"),
    )?;
    record(store, &save("m4"), 30).await?;
    store
        .forget(&account())
        .await
        .map_err(|e| format!("{e:?}"))?;
    expect(
        draft_views(store).await?.is_empty(),
        "forget removes the draft rows",
    )
}

async fn draft_refresh_job<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::{DraftOp, DraftReconcile, DraftWrite};
    let snapshot = claim(store).await?;
    record(store, &DraftWrite::Refresh { at: Timestamp(5) }, 1).await?;
    // A history commit asks for one later: still one job, at the earlier
    // time (a later ask never postpones a listing; an earlier one brings
    // it forward).
    let mut c = commit(&snapshot, 0);
    c.job_plan.draft_refresh_due_at = Timestamp(9);
    c.messages = vec![observe("m9", &["DRAFT"], 3)];
    apply(store, &c).await?;
    expect(
        claimed_generation(store, &snapshot, 1, 4).await?.is_none(),
        "not due yet",
    )?;
    let Some((generation, job)) = claimed_generation(store, &snapshot, 2, 5).await? else {
        return Err("one listing is claimed".into());
    };
    // A draft trigger while it runs does not replace the claim.
    let mut c = commit(&snapshot, 1);
    c.messages = vec![observe("m8", &["DRAFT"], 4)];
    apply(store, &c).await?;
    let mut done = commit(&snapshot, 2);
    done.claim = Some(job.claim());
    done.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    done.drafts = vec![DraftOp::Reconcile(DraftReconcile {
        listed: vec![listed("r9", "m9")],
        generation,
        claimed_at: Timestamp(5),
        grace: std::time::Duration::from_hours(1),
        every: std::time::Duration::from_mins(15),
        history_synced_at: None,
    })];
    done.account_ops = vec![mailtide::commit::AccountOp::SetDraftsRefreshedAt(
        Timestamp(25_000),
    )];
    expect(
        matches!(apply(store, &done).await?, CommitOutcome::Applied { .. }),
        "the claim held",
    )?;
    expect(
        draft_views(store).await?.is_empty(),
        "a trigger since the claim fences the listing",
    )?;
    let Some((generation, job)) = claimed_generation(store, &snapshot, 3, 20_000).await? else {
        return Err("the listing is asked for again".into());
    };
    let mut done = commit(&snapshot, 3);
    done.claim = Some(job.claim());
    done.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    done.drafts = vec![DraftOp::Reconcile(DraftReconcile {
        listed: vec![listed("r9", "m9"), listed("r8", "m8")],
        generation,
        claimed_at: Timestamp(20_000),
        grace: std::time::Duration::from_hours(1),
        every: std::time::Duration::from_mins(15),
        history_synced_at: None,
    })];
    done.account_ops = vec![mailtide::commit::AccountOp::SetDraftsRefreshedAt(
        Timestamp(20_000),
    )];
    apply(store, &done).await?;
    let views = draft_views(store).await?;
    expect(views.len() == 2, &format!("both drafts listed: {views:?}"))?;
    let snapshot = claim(store).await?;
    expect(
        snapshot.drafts_refreshed_at == Some(Timestamp(20_000)),
        "the applied listing time survives, and the stale one did not advance it",
    )
}

async fn draft_send_end_changed_tracking_id<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::{DraftRecorded, DraftWrite, SendEnd};
    use mailtide::ids::DraftId;
    let snapshot = claim(store).await?;
    let mut c = commit(&snapshot, 0);
    let mut m2 = import("m2", &["DRAFT"], 5);
    if let MessageOp::MarkImported {
        facts: Some(facts), ..
    } = &mut m2
    {
        facts.tracking_id = None;
    }
    let mut m3 = import("m3", &["DRAFT"], 6);
    if let MessageOp::MarkImported {
        facts: Some(facts), ..
    } = &mut m3
    {
        facts.tracking_id = Some("tok-new-0123456789".into());
    }
    c.messages = vec![m2, m3];
    apply(store, &c).await?;

    record(
        store,
        &DraftWrite::Saved {
            draft: listed("r1", "m1"),
            tracking_id: TRACKING.into(),
            created: true,
        },
        10,
    )
    .await?;

    for (msg, expected, at, retry_at) in [
        ("m2", None, 100, 60_000),
        ("m3", Some("tok-new-0123456789"), 200, 120_000),
        ("m4", None, 300, 180_000),
    ] {
        let DraftRecorded::Started { draft: row, .. } = record(
            store,
            &DraftWrite::BeginSend {
                draft: DraftId("r1".into()),
                retry_at: Timestamp(retry_at),
            },
            at,
        )
        .await?
        else {
            return Err(format!("expected begin_send to start for {msg}"));
        };
        let started = row.state.attempt().expect("attempt").started;
        record(
            store,
            &DraftWrite::EndSend {
                draft: DraftId("r1".into()),
                started,
                end: SendEnd::Changed {
                    message: MessageId(msg.into()),
                    thread_id: ThreadId("t1".into()),
                },
            },
            at + 10,
        )
        .await?;
        let view = store
            .draft(&account(), &DraftId("r1".into()))
            .await
            .map_err(|e| format!("{e:?}"))?
            .ok_or_else(|| "missing r1".to_string())?;
        expect(
            view.tracking_id.as_deref() == expected,
            &format!("tracking_id mismatch for {msg}: expected {expected:?}, got {view:?}"),
        )?;
    }
    Ok(())
}

async fn submissions<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::drafts::{DraftRecorded, DraftWrite};
    use mailtide::ids::DraftId;
    use mailtide::submission::{
        SubmissionKey, SubmissionState, SubmissionWrite, SubmissionWritten,
    };
    let debug = |error| format!("{error:?}");
    macro_rules! exact {
        ($actual:expr, $expected:expr $(,)?) => {{
            let (actual, expected) = ($actual, $expected);
            if actual == expected {
                Ok(())
            } else {
                Err(format!("expected {expected:?}, got {actual:?}"))
            }
        }};
    }
    let snapshot = claim(store).await?;
    let account = account();
    let generation = store
        .status(&account)
        .await
        .map_err(debug)?
        .ok_or("tracked account")?
        .generation;
    let now = Timestamp(100);
    let key = SubmissionKey("raw".into());
    let token = "tracking-token-100001";
    let candidate = submission_candidate(&key, token, now);
    let admit = SubmissionWrite::Admit(Box::new(candidate));
    exact!(
        store
            .write_submission(&account, generation + 1, &admit, now)
            .await
            .map_err(debug)?,
        SubmissionWritten::Stale,
    )?;
    let admitted = store
        .write_submission(&account, generation, &admit, now)
        .await
        .map_err(debug)?;
    exact!(
        store
            .write_submission(&account, generation, &admit, now)
            .await
            .map_err(debug)?,
        admitted,
    )?;
    let save = DraftWrite::Saved {
        draft: listed("draft-token", "draft-message"),
        tracking_id: token.into(),
        created: true,
    };
    store
        .record_draft(&account, &save, now)
        .await
        .map_err(debug)?;
    let attempt = claim_raw_submission(store, &snapshot, &key, generation, now).await?;
    let begin = DraftWrite::BeginSend {
        draft: DraftId("draft-token".into()),
        retry_at: Timestamp(500),
    };
    exact!(
        store
            .record_draft(&account, &begin, now)
            .await
            .map_err(debug)?,
        DraftRecorded::TokenConflict,
    )?;
    store
        .write_submission(
            &account,
            generation,
            &SubmissionWrite::Begin(attempt, key.clone()),
            now,
        )
        .await
        .map_err(debug)?;
    import_sent_submission(store, &snapshot, token).await?;
    let row = store
        .submission(&account, &key)
        .await
        .map_err(debug)?
        .ok_or("submission lost")?;
    exact!(row.view.state, SubmissionState::Sent)?;
    exact!(row.view.message_id, Some(MessageId("gmail-sent".into())))?;
    store.forget(&account).await.map_err(debug)?;
    exact!(store.submission(&account, &key).await.map_err(debug)?, None)
}

fn submission_candidate(
    key: &mailtide::submission::SubmissionKey,
    token: &str,
    now: Timestamp,
) -> mailtide::submission::SubmissionRow {
    use mailtide::submission::{Submission, SubmissionRow, SubmissionState};
    SubmissionRow {
        view: Submission {
            key: key.clone(),
            tracking_id: token.into(),
            state: SubmissionState::Pending,
            send_at: now,
            confirmation_deadline: None,
            message_id: None,
            thread_id: None,
            refusal: None,
            retry_at: None,
        },
        fingerprint: "same".into(),
        content_digest: "bytes".into(),
        target_thread: Some(ThreadId("t".into())),
        blob: Some(BlobRef("outbox".into())),
        due_at: Some(now),
        dispatch: None,
        terminal_at: None,
    }
}

async fn import_sent_submission<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    token: &str,
) -> Result<(), String> {
    let mut imported = import("gmail-sent", &["SENT"], 1);
    if let MessageOp::MarkImported {
        facts: Some(facts), ..
    } = &mut imported
    {
        facts.tracking_id = Some(token.into());
    }
    let mut commit = commit(snapshot, 2);
    commit.messages.push(imported);
    let applied = store
        .apply(&commit)
        .await
        .map_err(|error| format!("{error:?}"))?;
    if matches!(applied, CommitOutcome::Applied { .. }) {
        Ok(())
    } else {
        Err(format!("import: {applied:?}"))
    }
}

async fn claim_raw_submission<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    key: &mailtide::submission::SubmissionKey,
    generation: u64,
    now: Timestamp,
) -> Result<AttemptId, String> {
    use mailtide::submission::{SubmissionState, SubmissionWrite, SubmissionWritten};
    let debug = |error| format!("{error:?}");
    let account = &snapshot.account;
    let attempt = AttemptId(44);
    let claimed = store
        .claim_jobs(
            account,
            (snapshot.epoch, generation),
            1,
            now,
            attempt,
            Priority::Foreground,
        )
        .await
        .map_err(debug)?;
    if !matches!(claimed, mailtide::jobs::ClaimOutcome::Claimed { jobs, .. }
        if jobs.len() == 1 && jobs[0].kind() == JobKind::SendSubmissions)
    {
        return Err("raw submission job was not claimed".into());
    }
    store
        .write_submission(account, generation, &SubmissionWrite::Take(attempt), now)
        .await
        .map_err(debug)?;
    let canceled = store
        .write_submission(
            account,
            generation,
            &SubmissionWrite::Cancel(key.clone()),
            now,
        )
        .await
        .map_err(debug)?;
    if canceled != SubmissionWritten::CannotUnsend(SubmissionState::Claimed) {
        return Err(format!("claim lost its cancellation fence: {canceled:?}"));
    }
    Ok(attempt)
}

/// Store parity cases: untracked feed, submission requeue/lifecycle/paging,
/// empty-string keys, reverse token conflict, draft `EndSend`/`Stale`, and
/// byte-wise UTF-8 ordering across mixed-case/punctuated keys.
fn parity_cases<S: Store>() -> Vec<(&'static str, CaseFn<S>)> {
    vec![
        ("untracked changes return canonical empty page", |s| {
            Box::pin(untracked_changes_are_canonical(s))
        }),
        (
            "confirming a submission while finishing SendSubmissions requeues remaining work",
            |s| Box::pin(confirm_and_finish_send_submissions_requeues_queued(s)),
        ),
        (
            "submissions paginate, filter by state, and include empty-string keys",
            |s| Box::pin(submission_pagination_and_empty_keys(s)),
        ),
        (
            "submission Complete, Expire, Prune, and Release transitions hold",
            |s| Box::pin(submission_complete_expire_prune_release(s)),
        ),
        (
            "submission DeferPrune defers expired cleanup without HOL blocking",
            |s| Box::pin(submission_defer_prune_and_guards(s)),
        ),
        (
            "draft send reserves token against raw submission; EndSend and Stale apply",
            |s| Box::pin(reverse_token_conflict_and_draft_end_send_stale(s)),
        ),
        (
            "paged message, draft, and submission reads include empty-string keys",
            |s| Box::pin(empty_string_keys_in_paged_reads(s)),
        ),
        (
            "byte-wise UTF-8 ordering holds for mixed-case and punctuated keys",
            |s| Box::pin(byte_wise_utf8_ordering_keys(s)),
        ),
        (
            "byte-wise UTF-8 ordering holds for messages, drafts, jobs, and audit",
            |s| Box::pin(byte_wise_utf8_ordering_messages_jobs_audit(s)),
        ),
        (
            "multi-page audit sweep and cleanup preserve byte-wise UTF-8 ordering",
            |s| Box::pin(multi_page_audit_byte_wise_ordering(s)),
        ),
    ]
}

async fn untracked_changes_are_canonical<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::revision::ChangePage;
    let unknown = AccountId("untracked@example.com".into());
    for since in [
        FeedCursor::from(StateSeq(0)),
        FeedCursor {
            seq: StateSeq(0),
            entry: Some(0),
        },
        FeedCursor::from(StateSeq(5)),
        FeedCursor {
            seq: StateSeq(5),
            entry: Some(3),
        },
    ] {
        let actual = store
            .changes(&unknown, since, 10)
            .await
            .map_err(|e| format!("{e:?}"))?;
        let expected = ChangeFeed::Page(ChangePage {
            generation: 0,
            head: StateSeq(0),
            changes: Vec::new(),
            next: since,
            has_more: false,
        });
        expect(
            actual == expected,
            &format!("since {since:?}: expected {expected:?}, got {actual:?}"),
        )?;
    }
    Ok(())
}

async fn write_sub<S: Store>(
    store: &S,
    account: &AccountId,
    generation: u64,
    write: &mailtide::submission::SubmissionWrite,
    now: Timestamp,
) -> Result<mailtide::submission::SubmissionWritten, String> {
    store
        .write_submission(account, generation, write, now)
        .await
        .map_err(|e| format!("{e:?}"))
}

async fn claim_send_submissions<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    attempt: AttemptId,
    now: Timestamp,
) -> Result<mailtide::jobs::ClaimedJob, String> {
    let claimed = store
        .claim_jobs(
            &snapshot.account,
            (snapshot.epoch, snapshot.account_generation),
            1,
            now,
            attempt,
            Priority::Foreground,
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mailtide::jobs::ClaimOutcome::Claimed { mut jobs, .. } = claimed else {
        return Err(format!("expected claimed SendSubmissions, got {claimed:?}"));
    };
    if jobs.len() == 1 && jobs[0].kind() == JobKind::SendSubmissions {
        Ok(jobs.remove(0))
    } else {
        Err(format!("expected SendSubmissions, got {jobs:?}"))
    }
}

async fn confirm_and_finish_send_submissions_requeues_queued<S: Store>(
    store: &S,
) -> Result<(), String> {
    let snapshot = claim(store).await?;
    // Case 1: s1.blob = None -> confirming clears s1.due_at to None.
    check_confirm_and_finish_requeues(store, &snapshot, false, 1).await?;
    // Case 2: s1.blob = Some(...) -> confirming pushes s1.due_at to now + 168h (past s2).
    check_confirm_and_finish_requeues(store, &snapshot, true, 2).await
}

async fn check_confirm_and_finish_requeues<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    keep_blob: bool,
    round: u64,
) -> Result<(), String> {
    use mailtide::submission::{
        SubmissionKey, SubmissionState, SubmissionWrite, SubmissionWritten,
    };
    let (account, generation) = (snapshot.account.clone(), snapshot.account_generation);
    let base = i64::try_from(round).unwrap_or(1) * 1_000;
    let k1 = SubmissionKey(format!("s1-r{round}"));
    let k2 = SubmissionKey(format!("s2-r{round}"));
    let tok1 = format!("tok-requeue-{round}-1");
    let tok2 = format!("tok-requeue-{round}-2");

    let mut s1 = submission_candidate(&k1, &tok1, Timestamp(base + 100));
    if !keep_blob {
        s1.blob = None;
    }
    let s2 = submission_candidate(&k2, &tok2, Timestamp(base + 200));
    for row in [s1, s2] {
        write_sub(
            store,
            &account,
            generation,
            &SubmissionWrite::Admit(Box::new(row)),
            Timestamp(base + 100),
        )
        .await?;
    }

    let attempt1 = AttemptId(round * 10 + 1);
    let job = claim_send_submissions(store, snapshot, attempt1, Timestamp(base + 100)).await?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Take(attempt1),
        Timestamp(base + 100),
    )
    .await?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Begin(attempt1, k1.clone()),
        Timestamp(base + 100),
    )
    .await?;

    // Single commit confirms s1 AND finishes the SendSubmissions job.
    let mut imported = import(&format!("gmail-s1-r{round}"), &["SENT"], round);
    if let MessageOp::MarkImported {
        facts: Some(facts), ..
    } = &mut imported
    {
        facts.tracking_id = Some(tok1);
    }
    let mut c = commit(snapshot, round);
    c.claim = Some(job.claim());
    c.jobs = vec![JobOp::Finish {
        claim: job.claim(),
        outcome: JobOutcome::Done,
    }];
    c.messages = vec![imported];
    apply(store, &c).await?;

    let row1 = store
        .submission(&account, &k1)
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("s1 missing")?;
    let due_ok = if keep_blob {
        row1.due_at.is_some_and(|at| at.0 > base + 200)
    } else {
        row1.due_at.is_none()
    };
    expect(
        row1.view.state == SubmissionState::Sent && due_ok,
        &format!("round {round} s1 state/due_at unexpected: {row1:?}"),
    )?;

    // s2 must still be scheduled at Timestamp(base + 200).
    let attempt2 = AttemptId(round * 10 + 2);
    let _ = claim_send_submissions(store, snapshot, attempt2, Timestamp(base + 200)).await?;
    let taken = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Take(attempt2),
        Timestamp(base + 200),
    )
    .await?;
    expect(
        matches!(taken, SubmissionWritten::Row(ref row) if row.view.key == k2),
        &format!("round {round} expected Take to return s2, got {taken:?}"),
    )?;
    finish_requeued_submission(
        store,
        &account,
        generation,
        attempt2,
        k2,
        Timestamp(base + 200),
    )
    .await
}

async fn finish_requeued_submission<S: Store>(
    store: &S,
    account: &AccountId,
    generation: u64,
    attempt: AttemptId,
    key: mailtide::submission::SubmissionKey,
    now: Timestamp,
) -> Result<(), String> {
    use mailtide::submission::{Disposition, SubmissionWrite};
    write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Complete(
            attempt,
            key,
            Disposition::Refused {
                reason: "done".into(),
                retry_at: None,
            },
        ),
        now,
    )
    .await?;
    write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Release(attempt),
        now,
    )
    .await?;
    Ok(())
}

async fn submission_pagination_and_empty_keys<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::submission::{Disposition, SubmissionKey, SubmissionWrite};
    let debug = |e| format!("{e:?}");
    let snapshot = claim(store).await?;
    let (account, generation) = (snapshot.account.clone(), snapshot.account_generation);
    let now = Timestamp(100);

    for (key, tok, at) in [
        ("", "tok-empty", 100),
        ("a", "tok-a", 110),
        ("b", "tok-b", 120),
        ("c", "tok-c", 130),
    ] {
        let row = submission_candidate(&SubmissionKey(key.into()), tok, Timestamp(at));
        write_sub(
            store,
            &account,
            generation,
            &SubmissionWrite::Admit(Box::new(row)),
            now,
        )
        .await?;
    }

    // Cancel "c" and refuse "".
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Cancel(SubmissionKey("c".into())),
        now,
    )
    .await?;
    let attempt = AttemptId(20);
    let _ = claim_send_submissions(store, &snapshot, attempt, now).await?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Take(attempt),
        now,
    )
    .await?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Complete(
            attempt,
            SubmissionKey(String::new()),
            Disposition::Refused {
                reason: "rejected".into(),
                retry_at: None,
            },
        ),
        now,
    )
    .await?;

    let keys = |rows: Vec<mailtide::submission::SubmissionRow>| -> Vec<String> {
        rows.into_iter().map(|r| r.view.key.0).collect()
    };
    let p1 = store
        .submissions(&account, None, &[], 2)
        .await
        .map_err(debug)?;
    expect(keys(p1) == ["", "a"], "page 1 includes empty-string key")?;
    let p2 = store
        .submissions(&account, Some(&SubmissionKey("a".into())), &[], 2)
        .await
        .map_err(debug)?;
    expect(keys(p2) == ["b", "c"], "page 2 returns remaining keys")?;
    let p3 = store
        .submissions(&account, Some(&SubmissionKey("c".into())), &[], 2)
        .await
        .map_err(debug)?;
    expect(p3.is_empty(), "page 3 is empty")?;
    check_submission_state_filters(store, &account).await
}

async fn check_submission_state_filters<S: Store>(
    store: &S,
    account: &AccountId,
) -> Result<(), String> {
    use mailtide::submission::{SubmissionKey, SubmissionState};
    let debug = |e| format!("{e:?}");
    let keys = |rows: Vec<mailtide::submission::SubmissionRow>| -> Vec<String> {
        rows.into_iter().map(|r| r.view.key.0).collect()
    };
    let after_empty = store
        .submissions(account, Some(&SubmissionKey(String::new())), &[], 10)
        .await
        .map_err(debug)?;
    expect(
        keys(after_empty) == ["a", "b", "c"],
        "after Some(\"\") skips empty key",
    )?;
    let pending = store
        .submissions(account, None, &[SubmissionState::Pending], 10)
        .await
        .map_err(debug)?;
    expect(keys(pending) == ["a", "b"], "pending filter")?;
    let terminal = store
        .submissions(
            account,
            None,
            &[SubmissionState::Refused, SubmissionState::Canceled],
            10,
        )
        .await
        .map_err(debug)?;
    expect(
        keys(terminal) == ["", "c"],
        "multi-state filter includes empty key",
    )?;
    // Combined after = Some(...) + non-empty states (exercises SQL $2/$3/$4.. branch).
    let pending_after_a = store
        .submissions(
            account,
            Some(&SubmissionKey("a".into())),
            &[SubmissionState::Pending],
            10,
        )
        .await
        .map_err(debug)?;
    expect(
        keys(pending_after_a) == ["b"],
        "combined after + single state filter",
    )?;
    let terminal_after_empty = store
        .submissions(
            account,
            Some(&SubmissionKey(String::new())),
            &[SubmissionState::Refused, SubmissionState::Canceled],
            10,
        )
        .await
        .map_err(debug)?;
    expect(
        keys(terminal_after_empty) == ["c"],
        "combined after Some(\"\") + multi-state filter",
    )
}

async fn submission_complete_expire_prune_release<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::submission::{
        Disposition, SubmissionKey, SubmissionState, SubmissionWrite, SubmissionWritten,
    };
    let snapshot = claim(store).await?;
    let (account, generation) = (snapshot.account.clone(), snapshot.account_generation);
    let t0 = Timestamp(1_000);
    let (k1, k2) = (SubmissionKey("k1".into()), SubmissionKey("k2".into()));
    for (k, tok, at) in [(&k1, "tok-life-1", 1_000), (&k2, "tok-life-2", 2_000)] {
        let row = submission_candidate(k, tok, Timestamp(at));
        write_sub(
            store,
            &account,
            generation,
            &SubmissionWrite::Admit(Box::new(row)),
            t0,
        )
        .await?;
    }

    let a1 = AttemptId(30);
    let _ = claim_send_submissions(store, &snapshot, a1, t0).await?;
    write_sub(store, &account, generation, &SubmissionWrite::Take(a1), t0).await?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Begin(a1, k1.clone()),
        t0,
    )
    .await?;
    let completed = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Complete(
            a1,
            k1.clone(),
            Disposition::Accepted(MessageId("m-acc".into()), ThreadId("t-acc".into())),
        ),
        t0,
    )
    .await?;
    let SubmissionWritten::Row(row) = completed else {
        return Err(format!("expected Row after Complete, got {completed:?}"));
    };
    expect(
        row.view.state == SubmissionState::Confirming
            && row.view.message_id == Some(MessageId("m-acc".into())),
        &format!("expected Confirming: {row:?}"),
    )?;
    let deadline = row
        .view
        .confirmation_deadline
        .ok_or("missing confirmation_deadline")?;

    // Release schedules the next due submission (k2 at 2_000).
    let released = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Release(a1),
        t0,
    )
    .await?;
    expect(released == SubmissionWritten::Done, "Release returns Done")?;
    let _ = claim_send_submissions(store, &snapshot, AttemptId(31), Timestamp(2_000)).await?;

    // Expire transitions k1 Confirming -> Unknown.
    let expired = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Expire,
        deadline,
    )
    .await?;
    expect(expired == SubmissionWritten::Done, "Expire returns Done")?;
    let row = store
        .submission(&account, &k1)
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("k1 missing")?;
    expect(
        row.view.state == SubmissionState::Unknown,
        "Expire marks Unknown",
    )?;
    let prune_at = row.due_at.ok_or("missing prune due_at")?;

    // Prune drops blob and due_at once retention expires.
    let pruned = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Prune(AttemptId(31), k1),
        prune_at,
    )
    .await?;
    expect(
        matches!(pruned, SubmissionWritten::Row(ref r) if r.blob.is_none() && r.due_at.is_none()),
        &format!("Prune must clear blob and due_at: {pruned:?}"),
    )
}

async fn submission_defer_prune_and_guards<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::submission::{SubmissionKey, SubmissionWrite, SubmissionWritten};
    let debug = |e| format!("{e:?}");
    let snapshot = claim(store).await?;
    let (account, generation) = (snapshot.account.clone(), snapshot.account_generation);
    let t0 = Timestamp(1_000);
    let (k1, k2) = (SubmissionKey("dp-1".into()), SubmissionKey("dp-2".into()));

    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Admit(Box::new(submission_candidate(&k1, "tok-dp-1", t0))),
        t0,
    )
    .await?;
    let canceled = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Cancel(k1.clone()),
        t0,
    )
    .await?;
    let SubmissionWritten::Row(k1_row) = canceled else {
        return Err(format!("expected Row after Cancel: {canceled:?}"));
    };
    let prune_at = k1_row.due_at.ok_or("missing prune due_at")?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Admit(Box::new(submission_candidate(&k2, "tok-dp-2", prune_at))),
        prune_at,
    )
    .await?;
    let feed_before = store
        .changes(&account, FeedCursor::from(StateSeq(0)), 500)
        .await
        .map_err(debug)?;

    let a1 = AttemptId(40);
    let _ = claim_send_submissions(store, &snapshot, a1, prune_at).await?;
    let taken1 = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Take(a1),
        prune_at,
    )
    .await?;
    expect(
        matches!(taken1, SubmissionWritten::Row(ref r) if r.view.key == k1),
        &format!("Take must pick expired k1 first: {taken1:?}"),
    )?;
    let retry_at = prune_at.plus(std::time::Duration::from_mins(5));
    let deferred = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::DeferPrune(a1, k1.clone(), retry_at),
        prune_at,
    )
    .await?;
    let stored_k1 = store
        .submission(&account, &k1)
        .await
        .map_err(debug)?
        .ok_or("k1 missing")?;
    expect(
        matches!(deferred, SubmissionWritten::Row(ref r) if r.due_at == Some(retry_at) && r.blob.is_some())
            && stored_k1.due_at == Some(retry_at)
            && stored_k1.blob.is_some(),
        &format!("DeferPrune must update due_at and keep blob: {deferred:?} / {stored_k1:?}"),
    )?;
    let feed_after = store
        .changes(&account, FeedCursor::from(StateSeq(0)), 500)
        .await
        .map_err(debug)?;
    expect(feed_after == feed_before, "DeferPrune emits no feed entry")?;
    write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Release(a1),
        prune_at,
    )
    .await?;
    check_defer_prune_take_and_guards(store, &snapshot, &k1, &k2, prune_at, retry_at).await?;
    check_defer_prune_resume_and_clamp(
        store,
        &snapshot,
        AttemptId(41),
        &k1,
        &k2,
        prune_at,
        retry_at,
    )
    .await
}

async fn check_defer_prune_take_and_guards<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    k1: &mailtide::submission::SubmissionKey,
    k2: &mailtide::submission::SubmissionKey,
    prune_at: Timestamp,
    retry_at: Timestamp,
) -> Result<(), String> {
    use mailtide::submission::{SubmissionState, SubmissionWrite, SubmissionWritten};
    let (account, generation) = (&snapshot.account, snapshot.account_generation);
    let a2 = AttemptId(41);
    let _ = claim_send_submissions(store, snapshot, a2, prune_at).await?;
    let taken2 = write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Take(a2),
        prune_at,
    )
    .await?;
    expect(
        matches!(taken2, SubmissionWritten::Row(ref r) if &r.view.key == k2 && r.view.state == SubmissionState::Claimed),
        &format!("Take must pick pending k2 after k1 was deferred: {taken2:?}"),
    )?;
    for (label, op, at) in [
        (
            "wrong AttemptId",
            SubmissionWrite::DeferPrune(AttemptId(999), k1.clone(), retry_at),
            retry_at,
        ),
        (
            "non-terminal row",
            SubmissionWrite::DeferPrune(a2, k2.clone(), retry_at),
            prune_at,
        ),
        (
            "due_at > now",
            SubmissionWrite::DeferPrune(a2, k1.clone(), retry_at),
            retry_at.minus(std::time::Duration::from_secs(1)),
        ),
    ] {
        expect(
            write_sub(store, account, generation, &op, at).await? == SubmissionWritten::Stale,
            &format!("DeferPrune ({label}) must be Stale"),
        )?;
    }
    Ok(())
}

async fn check_defer_prune_resume_and_clamp<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    a2: AttemptId,
    k1: &mailtide::submission::SubmissionKey,
    k2: &mailtide::submission::SubmissionKey,
    prune_at: Timestamp,
    retry_at: Timestamp,
) -> Result<(), String> {
    use mailtide::submission::{Disposition, SubmissionWrite, SubmissionWritten};
    let (account, generation) = (&snapshot.account, snapshot.account_generation);
    write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Complete(
            a2,
            k2.clone(),
            Disposition::Refused {
                reason: "done".into(),
                retry_at: None,
            },
        ),
        prune_at,
    )
    .await?;
    write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Release(a2),
        prune_at,
    )
    .await?;

    let a3 = AttemptId(42);
    let _ = claim_send_submissions(store, snapshot, a3, retry_at).await?;
    let taken3 = write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Take(a3),
        retry_at,
    )
    .await?;
    expect(
        matches!(taken3, SubmissionWritten::Row(ref r) if &r.view.key == k1),
        &format!("Take at retry_at must pick deferred k1: {taken3:?}"),
    )?;

    // retry_at < now clamps to now without moving due_at backwards.
    let earlier = retry_at.minus(std::time::Duration::from_secs(60));
    let clamped = write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::DeferPrune(a3, k1.clone(), earlier),
        retry_at,
    )
    .await?;
    expect(
        matches!(clamped, SubmissionWritten::Row(ref r) if r.due_at == Some(retry_at)),
        &format!("DeferPrune with retry_at < now must clamp to now: {clamped:?}"),
    )?;

    // After Prune clears blob, DeferPrune returns Stale.
    write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::Prune(a3, k1.clone()),
        retry_at,
    )
    .await?;
    let after_prune = write_sub(
        store,
        account,
        generation,
        &SubmissionWrite::DeferPrune(
            a3,
            k1.clone(),
            retry_at.plus(std::time::Duration::from_mins(1)),
        ),
        retry_at,
    )
    .await?;
    expect(
        after_prune == SubmissionWritten::Stale,
        "DeferPrune after Prune (blob: None) must be Stale",
    )
}

async fn reverse_token_conflict_and_draft_end_send_stale<S: Store>(
    store: &S,
) -> Result<(), String> {
    use mailtide::drafts::{DraftRecorded, DraftWrite};
    use mailtide::ids::DraftId;
    use mailtide::submission::{SubmissionKey, SubmissionWrite, SubmissionWritten};
    let snapshot = claim(store).await?;
    let (account, generation) = (snapshot.account.clone(), snapshot.account_generation);

    // Draft reserves tracking token first -> raw submission gets DuplicateTrackingId.
    let token = "tracking-reverse-001";
    let draft_id = DraftId("d-rev".into());
    record(
        store,
        &DraftWrite::Saved {
            draft: listed("d-rev", "m-rev"),
            tracking_id: token.into(),
            created: true,
        },
        1,
    )
    .await?;
    let started = record(
        store,
        &DraftWrite::BeginSend {
            draft: draft_id.clone(),
            retry_at: Timestamp(500),
        },
        10,
    )
    .await?;
    expect(
        matches!(started, DraftRecorded::Started { .. }),
        "draft send starts",
    )?;
    let raw = submission_candidate(&SubmissionKey("raw-rev".into()), token, Timestamp(10));
    let conflict = write_sub(
        store,
        &account,
        generation,
        &SubmissionWrite::Admit(Box::new(raw)),
        Timestamp(10),
    )
    .await?;
    expect(
        conflict == SubmissionWritten::DuplicateTrackingId,
        "reverse token conflict",
    )?;
    check_draft_end_send(store, &snapshot, &draft_id).await?;
    check_draft_stale_schedules_refresh(store, &snapshot).await
}

async fn check_draft_end_send<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    draft_id: &mailtide::ids::DraftId,
) -> Result<(), String> {
    use mailtide::drafts::{DraftRecorded, DraftStatus, DraftWrite, SendEnd};
    let debug = |e| format!("{e:?}");
    let account = &snapshot.account;

    // EndSend(Unsent) restores Saved; BeginSend + EndSend(Sent) removes draft & enqueues Verify.
    let unsent = record(
        store,
        &DraftWrite::EndSend {
            draft: draft_id.clone(),
            started: Timestamp(10),
            end: SendEnd::Unsent,
        },
        11,
    )
    .await?;
    expect(unsent == DraftRecorded::Done, "EndSend(Unsent) done")?;
    let view = store
        .draft(account, draft_id)
        .await
        .map_err(debug)?
        .ok_or("d-rev missing")?;
    expect(view.state == DraftStatus::Saved, "Unsent restores Saved")?;

    record(
        store,
        &DraftWrite::BeginSend {
            draft: draft_id.clone(),
            retry_at: Timestamp(600),
        },
        20,
    )
    .await?;
    record(
        store,
        &DraftWrite::EndSend {
            draft: draft_id.clone(),
            started: Timestamp(20),
            end: SendEnd::Sent {
                message: MessageId("sent-by-draft".into()),
                thread_id: ThreadId("t-sent".into()),
            },
        },
        21,
    )
    .await?;
    expect(
        store
            .draft(account, draft_id)
            .await
            .map_err(debug)?
            .is_none(),
        "EndSend(Sent) removes draft row",
    )?;
    let claimed = store
        .claim_jobs(
            account,
            (snapshot.epoch, snapshot.account_generation),
            5,
            Timestamp(21),
            AttemptId(50),
            Priority::Live,
        )
        .await
        .map_err(debug)?;
    expect(
        matches!(claimed, mailtide::jobs::ClaimOutcome::Claimed { ref jobs, .. }
            if jobs.iter().any(|j| j.kind() == JobKind::Verify(MessageId("sent-by-draft".into())))),
        &format!("EndSend(Sent) must enqueue Verify job: {claimed:?}"),
    )
}

async fn check_draft_stale_schedules_refresh<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
) -> Result<(), String> {
    use mailtide::drafts::{DraftStatus, DraftWrite};
    use mailtide::ids::DraftId;
    let stale_id = DraftId("d-stale".into());
    record(
        store,
        &DraftWrite::Saved {
            draft: listed("d-stale", "m-stale"),
            tracking_id: "tracking-stale-001".into(),
            created: true,
        },
        30,
    )
    .await?;
    record(
        store,
        &DraftWrite::Stale {
            draft: stale_id.clone(),
            refresh_at: Timestamp(300),
        },
        31,
    )
    .await?;
    let view = store
        .draft(&snapshot.account, &stale_id)
        .await
        .map_err(|e| format!("{e:?}"))?
        .ok_or("d-stale missing")?;
    expect(view.state == DraftStatus::Stale, "Stale marks draft Stale")?;
    expect(
        claimed_generation(store, snapshot, 51, 299)
            .await?
            .is_none(),
        "RefreshDrafts not due before refresh_at",
    )?;
    expect(
        claimed_generation(store, snapshot, 52, 300)
            .await?
            .is_some(),
        "RefreshDrafts due at refresh_at",
    )
}

async fn empty_string_keys_in_paged_reads<S: Store>(store: &S) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let snapshot = claim(store).await?;
    let account = snapshot.account.clone();

    let mut c = commit(&snapshot, 1);
    c.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(1),
    });
    c.sync = Some(mailtide::state::SyncState::Live);
    c.messages = vec![
        observe("", &["INBOX"], 1),
        observe("a", &["INBOX"], 1),
        observe("b", &["INBOX"], 1),
    ];
    apply(store, &c).await?;

    let all_ids = store.message_ids(&account, None, 10).await.map_err(debug)?;
    expect(
        all_ids
            == [
                MessageId(String::new()),
                MessageId("a".into()),
                MessageId("b".into()),
            ],
        &format!("message_ids(None) must include empty id: {all_ids:?}"),
    )?;
    let after_empty = store
        .message_ids(&account, Some(&MessageId(String::new())), 10)
        .await
        .map_err(debug)?;
    expect(
        after_empty == [MessageId("a".into()), MessageId("b".into())],
        &format!("message_ids(Some(\"\")) skips empty id: {after_empty:?}"),
    )?;

    let inbox = LabelId("INBOX".into());
    let labelled = store
        .message_ids_labelled(&account, &inbox, None, 10)
        .await
        .map_err(debug)?;
    expect(
        labelled
            == [
                MessageId(String::new()),
                MessageId("a".into()),
                MessageId("b".into()),
            ],
        &format!("message_ids_labelled(None) must include empty id: {labelled:?}"),
    )?;
    let labelled_after = store
        .message_ids_labelled(&account, &inbox, Some(&MessageId(String::new())), 10)
        .await
        .map_err(debug)?;
    expect(
        labelled_after == [MessageId("a".into()), MessageId("b".into())],
        &format!("message_ids_labelled(Some(\"\")) skips empty id: {labelled_after:?}"),
    )?;
    check_empty_string_drafts_and_audit(store, &snapshot).await
}

async fn check_empty_string_drafts_and_audit<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
) -> Result<(), String> {
    use mailtide::drafts::DraftWrite;
    use mailtide::ids::DraftId;
    let debug = |e| format!("{e:?}");
    let account = snapshot.account.clone();

    for (id, msg, tok) in [("", "dm0", "tok-d0"), ("d1", "dm1", "tok-d1")] {
        record(
            store,
            &DraftWrite::Saved {
                draft: listed(id, msg),
                tracking_id: tok.into(),
                created: true,
            },
            1,
        )
        .await?;
    }
    let all_drafts: Vec<String> = store
        .drafts(&account, None, 10)
        .await
        .map_err(debug)?
        .into_iter()
        .map(|d| d.draft_id.0)
        .collect();
    expect(
        all_drafts == ["", "d1"],
        &format!("drafts(None) must include empty id: {all_drafts:?}"),
    )?;
    let after_empty_draft: Vec<String> = store
        .drafts(&account, Some(&DraftId(String::new())), 10)
        .await
        .map_err(debug)?
        .into_iter()
        .map(|d| d.draft_id.0)
        .collect();
    expect(
        after_empty_draft == ["d1"],
        &format!("drafts(Some(\"\")) skips empty id: {after_empty_draft:?}"),
    )?;

    // audit::sweep(None) must include MessageId("") when it is unlisted.
    let interval = std::time::Duration::from_hours(24);
    store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: None,
            step: AuditStep::Page {
                ids: vec![MessageId("a".into()), MessageId("b".into())],
                next: None,
            },
            now: Timestamp(10),
            interval,
        })
        .await
        .map_err(debug)?;
    let sweep_out = store
        .advance_audit(&AuditRequest {
            account,
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Sweep(None)),
            step: AuditStep::Continue,
            now: Timestamp(11),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            sweep_out,
            AuditOutcome::Applied {
                report: AuditReport {
                    found_unlisted: 1,
                    ..
                },
                ..
            }
        ),
        &format!("audit sweep(None) must catch unlisted empty-string message id: {sweep_out:?}"),
    )
}

async fn byte_wise_utf8_ordering_keys<S: Store>(store: &S) -> Result<(), String> {
    use mailtide::submission::{SubmissionKey, SubmissionWrite, SubmissionWritten};
    let debug = |e| format!("{e:?}");

    // Accounts: '-' (0x2D) < 'a' (0x61), whereas en_US.UTF8 sorts "aa" before "a-b".
    let plain_acc = AccountId("aa@example.com".into());
    let dashed_acc = AccountId("a-b@example.com".into());
    store.track(&plain_acc, 1).await.map_err(debug)?;
    store.track(&dashed_acc, 2).await.map_err(debug)?;
    let accounts = store.accounts().await.map_err(debug)?;
    expect(
        accounts == [dashed_acc.clone(), plain_acc.clone()],
        &format!("accounts byte order: {accounts:?}"),
    )?;

    // Consumers: 'S' (0x53) < 'i' (0x69), whereas en_US.UTF8 sorts "indexer" before "Search.v2".
    let pos = FeedPosition {
        generation: 1,
        at: StateSeq(0).into(),
    };
    let c_idx = ConsumerName::parse("indexer").map_err(|e| format!("{e:?}"))?;
    let c_search = ConsumerName::parse("Search.v2").map_err(|e| format!("{e:?}"))?;
    store
        .ack(&plain_acc, &c_idx, pos, Timestamp(1))
        .await
        .map_err(debug)?;
    store
        .ack(&plain_acc, &c_search, pos, Timestamp(2))
        .await
        .map_err(debug)?;
    let names: Vec<String> = store
        .consumers(&plain_acc)
        .await
        .map_err(debug)?
        .cursors
        .into_iter()
        .map(|c| c.name.as_str().to_owned())
        .collect();
    expect(
        names == ["Search.v2", "indexer"],
        &format!("consumers byte order: {names:?}"),
    )?;

    // Submissions: ["Sub2", "sub-b", "sub1", "suba"] in C byte order vs
    // ["sub1", "Sub2", "suba", "sub-b"] in en_US.UTF-8; Take tie-breaks by key.
    let snap = store
        .claim(&plain_acc, ENGINE_VERSION)
        .await
        .map_err(debug)?;
    let due = Timestamp(50);
    for (key, tok) in [
        ("suba", "tok-ord-4"),
        ("sub1", "tok-ord-3"),
        ("sub-b", "tok-ord-2"),
        ("Sub2", "tok-ord-1"),
    ] {
        let row = submission_candidate(&SubmissionKey(key.into()), tok, due);
        write_sub(
            store,
            &plain_acc,
            1,
            &SubmissionWrite::Admit(Box::new(row)),
            due,
        )
        .await?;
    }
    let sub_keys = |rows: Vec<mailtide::submission::SubmissionRow>| -> Vec<String> {
        rows.into_iter().map(|r| r.view.key.0).collect()
    };
    let all_subs = store
        .submissions(&plain_acc, None, &[], 10)
        .await
        .map_err(debug)?;
    expect(
        sub_keys(all_subs) == ["Sub2", "sub-b", "sub1", "suba"],
        "submissions byte order",
    )?;
    let after_sub_b = store
        .submissions(&plain_acc, Some(&SubmissionKey("sub-b".into())), &[], 10)
        .await
        .map_err(debug)?;
    expect(
        sub_keys(after_sub_b) == ["sub1", "suba"],
        "submissions keyset after sub-b",
    )?;
    let attempt = AttemptId(60);
    let _ = claim_send_submissions(store, &snap, attempt, due).await?;
    let taken = write_sub(store, &plain_acc, 1, &SubmissionWrite::Take(attempt), due).await?;
    expect(
        matches!(taken, SubmissionWritten::Row(ref row) if row.view.key.0 == "Sub2"),
        &format!("Take tie-break must pick Sub2 first: {taken:?}"),
    )
}

async fn byte_wise_utf8_ordering_messages_jobs_audit<S: Store>(store: &S) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let snapshot = claim(store).await?;
    let account = snapshot.account.clone();

    // ["M2", "m-b", "m1", "ma"] in C byte order vs ["m1", "M2", "ma", "m-b"] in en_US.UTF-8.
    let mut c = commit(&snapshot, 1);
    c.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(1),
    });
    c.sync = Some(mailtide::state::SyncState::Live);
    c.messages = vec![
        observe("ma", &["INBOX"], 1),
        observe("m1", &["INBOX"], 1),
        observe("m-b", &["INBOX"], 1),
        observe("M2", &["INBOX"], 1),
    ];
    let applied = apply(store, &c).await?;
    expect(
        matches!(applied, CommitOutcome::Applied { .. }),
        &format!("setup commit failed: {applied:?}"),
    )?;

    let expected_ids = [
        MessageId("M2".into()),
        MessageId("m-b".into()),
        MessageId("m1".into()),
        MessageId("ma".into()),
    ];
    let ids = store.message_ids(&account, None, 10).await.map_err(debug)?;
    expect(
        ids == expected_ids,
        &format!("message_ids byte order: {ids:?}"),
    )?;
    let after_mb = store
        .message_ids(&account, Some(&MessageId("m-b".into())), 10)
        .await
        .map_err(debug)?;
    expect(
        after_mb == expected_ids[2..],
        &format!("message_ids keyset after m-b: {after_mb:?}"),
    )?;

    let inbox = LabelId("INBOX".into());
    expect(
        store
            .message_ids_labelled(&account, &inbox, None, 10)
            .await
            .map_err(debug)?
            == expected_ids,
        "message_ids_labelled byte order",
    )?;
    expect(
        store
            .message_ids_labelled(&account, &inbox, Some(&MessageId("m-b".into())), 10)
            .await
            .map_err(debug)?
            == expected_ids[2..],
        "message_ids_labelled keyset after m-b",
    )?;

    // claim_jobs tie-breaks equal priority/due_at/kind by byte-wise message id.
    let claimed = store
        .claim_jobs(
            &account,
            (snapshot.epoch, snapshot.account_generation),
            4,
            Timestamp(0),
            AttemptId(70),
            Priority::Backfill,
        )
        .await
        .map_err(debug)?;
    let mailtide::jobs::ClaimOutcome::Claimed { jobs, .. } = claimed else {
        return Err(format!("expected claimed imports, got {claimed:?}"));
    };
    let job_kinds: Vec<JobKind> = jobs.iter().map(mailtide::jobs::ClaimedJob::kind).collect();
    expect(
        job_kinds
            == expected_ids
                .iter()
                .cloned()
                .map(JobKind::Import)
                .collect::<Vec<_>>(),
        &format!("claim_jobs byte-wise tie-break: {job_kinds:?}"),
    )?;

    check_byte_wise_drafts_and_audit(store, &snapshot).await
}

async fn check_byte_wise_drafts_and_audit<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
) -> Result<(), String> {
    use mailtide::drafts::DraftWrite;
    use mailtide::ids::DraftId;
    let debug = |e| format!("{e:?}");
    let account = snapshot.account.clone();

    // ["Draft2", "draft-b", "draft1", "drafta"] in C vs ["draft1", "Draft2", "drafta", "draft-b"] in en_US.UTF-8.
    for (id, msg, tok) in [
        ("drafta", "dm-a", "tok-da"),
        ("draft1", "dm-1", "tok-d1"),
        ("draft-b", "dm-b", "tok-db"),
        ("Draft2", "dm-2", "tok-d2"),
    ] {
        record(
            store,
            &DraftWrite::Saved {
                draft: listed(id, msg),
                tracking_id: tok.into(),
                created: true,
            },
            1,
        )
        .await?;
    }
    let draft_ids: Vec<String> = store
        .drafts(&account, None, 10)
        .await
        .map_err(debug)?
        .into_iter()
        .map(|d| d.draft_id.0)
        .collect();
    expect(
        draft_ids == ["Draft2", "draft-b", "draft1", "drafta"],
        "drafts byte order",
    )?;
    let drafts_after: Vec<String> = store
        .drafts(&account, Some(&DraftId("draft-b".into())), 10)
        .await
        .map_err(debug)?
        .into_iter()
        .map(|d| d.draft_id.0)
        .collect();
    expect(
        drafts_after == ["draft1", "drafta"],
        "drafts keyset after draft-b",
    )?;
    check_byte_wise_audit(store, snapshot).await
}

async fn check_byte_wise_audit<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let account = snapshot.account.clone();
    let interval = std::time::Duration::from_hours(24);
    let page_out = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: None,
            step: AuditStep::Page {
                ids: vec![MessageId("M2".into())],
                next: None,
            },
            now: Timestamp(100),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(page_out, AuditOutcome::Applied { .. }),
        "audit page",
    )?;
    let sweep_out = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Sweep(None)),
            step: AuditStep::Continue,
            now: Timestamp(101),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            sweep_out,
            AuditOutcome::Applied {
                report: AuditReport {
                    found_unlisted: 3,
                    ..
                },
                ..
            }
        ),
        &format!("audit sweep must find m-b, m1, ma unlisted: {sweep_out:?}"),
    )?;
    let clean_out = store
        .advance_audit(&AuditRequest {
            account,
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Cleanup {
                after: None,
                complete: true,
            }),
            step: AuditStep::Continue,
            now: Timestamp(102),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            clean_out,
            AuditOutcome::Applied {
                completed_at: Some(Timestamp(102)),
                ..
            }
        ),
        &format!("audit cleanup must complete: {clean_out:?}"),
    )
}

/// Multi-page (`> AUDIT_PAGE_SIZE = 500`) audit sweep and cleanup with
/// mixed-case and hyphenated IDs that invert across the 500-row page boundary
/// between `en_US.UTF-8` and `C` byte order.
async fn multi_page_audit_byte_wise_ordering<S: Store>(store: &S) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let snapshot = claim(store).await?;
    let account = snapshot.account.clone();

    // 520 messages: in C byte order -> M000..M299 (300), m-000..m-099 (100),
    // m000..m119 (120). The 500th row in C order is "m099"; in en_US.UTF-8,
    // "M...", "m-...", and "m..." interleave completely across the boundary.
    let mut all_ids = Vec::with_capacity(520);
    for i in 0..300_u32 {
        all_ids.push(format!("M{i:03}"));
    }
    for i in 0..100_u32 {
        all_ids.push(format!("m-{i:03}"));
    }
    for i in 0..120_u32 {
        all_ids.push(format!("m{i:03}"));
    }
    let mut c = commit(&snapshot, 1);
    c.cursor = Some(CursorMove {
        expected: None,
        to: HistoryId(1),
    });
    c.sync = Some(mailtide::state::SyncState::Live);
    c.messages = all_ids
        .iter()
        .map(|id| observe(id, &["INBOX"], 1))
        .collect();
    let applied = apply(store, &c).await?;
    expect(
        matches!(applied, CommitOutcome::Applied { .. }),
        &format!("seed 520 messages: {applied:?}"),
    )?;

    // Omit 5 messages on C page 1 (M290..M294, which fall on page 2 in en_US.UTF-8)
    // and 3 messages on C page 2 (m105..m107, which fall on page 1 in en_US.UTF-8).
    let unlisted = [
        "M290", "M291", "M292", "M293", "M294", "m105", "m106", "m107",
    ];
    let listed_ids: Vec<MessageId> = all_ids
        .iter()
        .filter(|id| !unlisted.contains(&id.as_str()))
        .map(|id| MessageId(id.clone()))
        .collect();
    let interval = std::time::Duration::from_hours(24);
    let token = PageToken("p2".into());
    let (first_half, second_half) = listed_ids.split_at(260);
    for (expected, ids, next, now) in [
        (
            None,
            first_half.to_vec(),
            Some(token.clone()),
            Timestamp(10),
        ),
        (
            Some(AuditProgress::Listing(token.clone())),
            second_half.to_vec(),
            None,
            Timestamp(11),
        ),
    ] {
        let out = store
            .advance_audit(&AuditRequest {
                account: account.clone(),
                epoch: snapshot.epoch,
                account_generation: snapshot.account_generation,
                expected,
                step: AuditStep::Page { ids, next },
                now,
                interval,
            })
            .await
            .map_err(debug)?;
        expect(matches!(out, AuditOutcome::Applied { .. }), "listing page")?;
    }
    check_multi_page_sweep_and_cleanup(store, &snapshot, &token).await
}

async fn check_multi_page_sweep_and_cleanup<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    reused_token: &PageToken,
) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let account = snapshot.account.clone();
    let interval = std::time::Duration::from_hours(24);

    // Sweep page 1 (500 rows in C order: M000..M299, m-000..m-099, m000..m099).
    let sweep1 = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Sweep(None)),
            step: AuditStep::Continue,
            now: Timestamp(12),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            sweep1,
            AuditOutcome::Applied {
                report: AuditReport {
                    found_unlisted: 5,
                    ..
                },
                ..
            }
        ),
        &format!("sweep page 1 must find 5 unlisted (M290..M294): {sweep1:?}"),
    )?;

    // Sweep page 2 starts at exact C-order 500th key "m099" and finds m105..m107 (3 unlisted).
    let sweep2 = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Sweep(Some(MessageId("m099".into())))),
            step: AuditStep::Continue,
            now: Timestamp(13),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            sweep2,
            AuditOutcome::Applied {
                report: AuditReport {
                    found_unlisted: 3,
                    ..
                },
                ..
            }
        ),
        &format!("sweep page 2 after m099 must find 3 unlisted: {sweep2:?}"),
    )?;
    check_multi_page_cleanup(store, snapshot, reused_token).await
}

async fn check_multi_page_cleanup<S: Store>(
    store: &S,
    snapshot: &StoreSnapshot,
    reused_token: &PageToken,
) -> Result<(), String> {
    let debug = |e| format!("{e:?}");
    let account = snapshot.account.clone();
    let interval = std::time::Duration::from_hours(24);

    // Cleanup page 1 deletes 500 of 513 mailtide_audit_seen rows in C order:
    // 295 "m:M..." + 100 "m:m-..." + 105 "m:m000..m:m104" -> cursor "m:m104".
    let clean1 = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Cleanup {
                after: None,
                complete: true,
            }),
            step: AuditStep::Continue,
            now: Timestamp(14),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            clean1,
            AuditOutcome::Applied {
                completed_at: None,
                ..
            }
        ),
        &format!("cleanup page 1 should continue: {clean1:?}"),
    )?;

    // Cleanup page 2 deletes remaining 13 rows ("m:m108".."m:m119" + "t:p2").
    let clean2 = store
        .advance_audit(&AuditRequest {
            account: account.clone(),
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: Some(AuditProgress::Cleanup {
                after: Some("m:m104".into()),
                complete: true,
            }),
            step: AuditStep::Continue,
            now: Timestamp(15),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            clean2,
            AuditOutcome::Applied {
                completed_at: Some(Timestamp(15)),
                ..
            }
        ),
        &format!("cleanup page 2 after m:m104 must complete: {clean2:?}"),
    )?;

    // A fresh audit reusing token "p2" succeeds (proving "t:p2" was cleaned up).
    let fresh = store
        .advance_audit(&AuditRequest {
            account,
            epoch: snapshot.epoch,
            account_generation: snapshot.account_generation,
            expected: None,
            step: AuditStep::Page {
                ids: vec![MessageId("M000".into())],
                next: Some(reused_token.clone()),
            },
            now: Timestamp(16),
            interval,
        })
        .await
        .map_err(debug)?;
    expect(
        matches!(
            fresh,
            AuditOutcome::Applied {
                report: AuditReport {
                    abandoned: None,
                    ..
                },
                ..
            }
        ),
        &format!("reused token after cleanup must not abandon: {fresh:?}"),
    )
}
