use super::*;
use crate::audit::{AuditOutcome, AuditProgress, AuditRequest, AuditSchedule, AuditStep};
use crate::commit::{CursorMove, DeletionEvidence, LabelOp, MessageOp};
use crate::drafts::{DraftOp, DraftPage, DraftReconcile};
use crate::gmail::{HistoryPage, MessageObservation};
use crate::ids::{AccountId, Epoch};
use crate::jobs::{ClaimedWork, JobKind, JobOp, JobOutcome};
use crate::outbox::ActionRequest;
use crate::reconcile::{ReconcileProgress, ReconcileReason};
use crate::retry::{Blocking, Failure, Retryable, RetryableFailure};
use crate::state::SyncPhase;

fn engine_with(cursor: Option<u64>, sync: SyncState) -> Engine {
    let snapshot = StoreSnapshot {
        account: AccountId("alice@example.com".into()),
        epoch: Epoch(1),
        engine_version: ENGINE_VERSION,
        cursor: cursor.map(HistoryId),
        sync,
        watch_expiration: None,
        last_activity: None,
        cooldown: None,
        rng_seed: 7,
        labels_refreshed_at: None,
        audited_at: None,
        audit_progress: None,
        audit_schedule: AuditSchedule::default(),
        account_generation: 1,
        label_ids: LabelSet::new(),
        drafts_refreshed_at: None,
    };
    Engine::new(
        snapshot.validate().expect("valid snapshot"),
        EngineConfig::default(),
    )
}

/// The drafts listing enqueued by a starting or woken engine, if any.
fn draft_enqueues(commands: &[Command]) -> usize {
    commands
        .iter()
        .filter(|c| match &c.kind {
            CommandKind::Commit(commit) => commit
                .jobs
                .iter()
                .any(|op| matches!(op, JobOp::Enqueue(job) if job.kind == JobKind::RefreshDrafts)),
            _ => false,
        })
        .count()
}

fn drafts_timer(commands: &[Command]) -> Option<Timestamp> {
    commands.iter().find_map(|c| match c.kind {
        CommandKind::Schedule {
            timer: TimerKind::Drafts,
            at,
        } => Some(at),
        _ => None,
    })
}

#[test]
fn the_draft_index_is_refreshed_at_most_every_fifteen_minutes_while_live() {
    let every = EngineConfig::default().draft_refresh_every;
    let now = Timestamp(10_000_000);
    // Never listed: at once.
    let mut engine = live(100);
    assert_eq!(draft_enqueues(&engine.start(now)), 1);
    // Listed a minute ago (persisted, so a restart neither repeats nor
    // skips it): a timer for 14 minutes on, nothing before.
    let listed = now.minus(Duration::from_mins(1));
    let mut engine = live(100);
    engine.state.drafts_refreshed_at = Some(listed);
    let started = engine.start(now);
    assert_eq!(draft_enqueues(&started), 0);
    assert_eq!(drafts_timer(&started), Some(listed.plus(every)));
    let early = engine.handle(Event {
        now: listed.plus(every).minus(Duration::from_secs(1)),
        kind: EventKind::TimerFired {
            timer: TimerKind::Drafts,
        },
    });
    assert_eq!(draft_enqueues(&early), 0);
    let due = listed.plus(every);
    let fired = engine.handle(Event {
        now: due,
        kind: EventKind::TimerFired {
            timer: TimerKind::Drafts,
        },
    });
    assert_eq!(draft_enqueues(&fired), 1);
    // The listing itself: 5 units a page, its time recorded, the next
    // one an interval later.
    let job = ClaimedJob {
        work: ClaimedWork::RefreshDrafts {
            generation: 3,
            claimed_at: due,
        },
        priority: Priority::Live,
        failed_attempts: 0,
        attempt: AttemptId(9),
    };
    let claim = engine.claim_jobs(due);
    let claim = claim
        .iter()
        .find(|c| matches!(c.kind, CommandKind::ClaimJobs { .. }))
        .expect("a claim")
        .id;
    let commands = engine.handle(Event {
        now: due,
        kind: EventKind::JobsClaimed {
            command: claim,
            jobs: vec![job],
            next_due: None,
        },
    });
    let list = commands
        .iter()
        .find_map(|c| match &c.kind {
            CommandKind::Gmail(call) => Some((c.id, call.clone())),
            _ => None,
        })
        .expect("drafts.list");
    assert_eq!(
        list.1.request,
        GmailRequest::ListDrafts { page_token: None }
    );
    assert_eq!(list.1.cost, quota::QuotaUnits(5));
    let page = DraftPage {
        drafts: Vec::new(),
        next_page_token: None,
    };
    let done = engine.handle(Event {
        now: due,
        kind: EventKind::DraftsListed {
            command: list.0,
            page,
        },
    });
    let commit = first_commit(done.clone()).expect("the listing's commit");
    assert!(
        commit
            .account_ops
            .contains(&AccountOp::SetDraftsRefreshedAt(due))
    );
    assert!(matches!(
        commit.drafts.as_slice(),
        [DraftOp::Reconcile(DraftReconcile { generation: 3, .. })]
    ));
    assert_eq!(drafts_timer(&done), None, "not scheduled pre-commit");
    assert_eq!(
        engine.state.drafts_refreshed_at,
        Some(listed),
        "not advanced pre-commit"
    );
    let applied = engine.handle(Event {
        now: due,
        kind: EventKind::CommitApplied { commit: commit.id },
    });
    assert_eq!(drafts_timer(&applied), Some(due.plus(every)));
    assert_eq!(engine.state.drafts_refreshed_at, Some(due));
    no_periodic_listing_unless_live(now);
}

/// A refused listing (403 for a scope the token lacks, 400, 404) drops
/// the job and waits for the next periodic listing: drafts never block
/// the account, whatever the refusal's class.
#[test]
fn a_refused_draft_listing_never_blocks_the_account() {
    let every = EngineConfig::default().draft_refresh_every;
    let refusals = [
        Failure::Blocking(BlockingFailure {
            class: Blocking::Account(crate::retry::AccountProblem::ApiAccessDenied),
            detail: "403".into(),
        }),
        Failure::Blocking(BlockingFailure {
            class: Blocking::Permanent,
            detail: "400".into(),
        }),
        Failure::NotFound,
    ];
    for failure in refusals {
        let now = Timestamp(10_000_000);
        let mut engine = live(100);
        assert_eq!(draft_enqueues(&engine.start(now)), 1);
        let claim = engine.claim_jobs(now);
        let claim = claim
            .iter()
            .find(|c| matches!(c.kind, CommandKind::ClaimJobs { .. }))
            .expect("a claim")
            .id;
        let commands = engine.handle(Event {
            now,
            kind: EventKind::JobsClaimed {
                command: claim,
                jobs: vec![ClaimedJob {
                    work: ClaimedWork::RefreshDrafts {
                        generation: 0,
                        claimed_at: now,
                    },
                    priority: Priority::Live,
                    failed_attempts: 0,
                    attempt: AttemptId(9),
                }],
                next_due: None,
            },
        });
        let list = commands
            .iter()
            .find(|c| matches!(c.kind, CommandKind::Gmail(_)))
            .expect("drafts.list")
            .id;
        let refused = engine.handle(Event {
            now,
            kind: EventKind::RequestFailed {
                command: list,
                failure: failure.clone(),
            },
        });
        assert_eq!(engine.state.sync, SyncState::Live, "{failure:?}");
        let commit = first_commit(refused.clone()).expect("the job's finish");
        assert!(
            commit.jobs.iter().any(|op| matches!(
                op,
                JobOp::Finish {
                    outcome: JobOutcome::Done,
                    ..
                }
            )),
            "{failure:?}"
        );
        assert_eq!(drafts_timer(&refused), Some(now.plus(every)), "{failure:?}");
    }
}

/// Not while bootstrapping or reconciling: they end with a listing of
/// their own. A blocked engine has stopped.
fn no_periodic_listing_unless_live(now: Timestamp) {
    for sync in [
        SyncState::Bootstrapping(ReconcileProgress::begin(ReconcileReason::Bootstrap)),
        SyncState::Reconciling(ReconcileProgress::begin(ReconcileReason::HistoryExpired)),
    ] {
        let cursor = match sync {
            SyncState::Bootstrapping(_) => None,
            _ => Some(100),
        };
        let mut engine = engine_with(cursor, sync);
        let started = engine.start(now);
        assert_eq!(draft_enqueues(&started), 0);
        assert_eq!(drafts_timer(&started), None);
    }
    let blocked = SyncState::Blocked {
        reason: BlockingFailure {
            class: Blocking::Permanent,
            detail: String::new(),
        },
        resume: Box::new(SyncState::Live),
    };
    let mut engine = engine_with(Some(100), blocked);
    assert_eq!(draft_enqueues(&engine.start(now)), 0);
}

/// After the gate defers a backfill job, claims skip backfill until it
/// reopens (instead of deferring and committing each queued job again),
/// but still take live work.
#[test]
fn a_backfill_deferral_raises_the_claim_floor_until_the_gate_reopens() {
    let mut engine = live(100);
    let claim = engine.claim_jobs(Timestamp(0));
    let claim = claim.first().expect("a claim").id;
    let job = ClaimedJob {
        work: ClaimedWork::Import(MessageId("old".into())),
        priority: Priority::Backfill,
        failed_attempts: 0,
        attempt: AttemptId(1),
    };
    let commands = engine.handle(event(EventKind::JobsClaimed {
        command: claim,
        jobs: vec![job],
        next_due: None,
    }));
    let import = commands
        .iter()
        .find(|c| matches!(&c.kind, CommandKind::Gmail(_)))
        .expect("an import")
        .id;
    let _ = engine.handle(event(EventKind::RequestDeferred {
        command: import,
        until: Timestamp(5_000),
    }));
    let floor = |commands: &[Command]| {
        commands.iter().find_map(|c| match c.kind {
            CommandKind::ClaimJobs { floor, .. } => Some(floor),
            _ => None,
        })
    };
    engine.claiming = false;
    let held = engine.claim_jobs(Timestamp(1_000));
    assert_eq!(floor(&held), Some(Priority::Live));
    assert!(
        held.iter().any(|c| matches!(
            c.kind,
            CommandKind::Schedule {
                timer: TimerKind::Jobs,
                at: Timestamp(5_000)
            }
        )),
        "a wake for when backfill reopens"
    );
    engine.claiming = false;
    assert_eq!(
        floor(&engine.claim_jobs(Timestamp(5_000))),
        Some(Priority::Backfill)
    );
}

/// Answer the engine's job claim among `commands` from `mirror`, as a
/// store would.
fn claim_from(mirror: &mut crate::mirror::AccountMirror, commands: &[Command]) -> Event {
    let (id, epoch, limit, now, attempt, floor) = commands
        .iter()
        .find_map(|c| match c.kind {
            CommandKind::ClaimJobs {
                epoch,
                limit,
                now,
                attempt,
                floor,
                ..
            } => Some((c.id, epoch, limit, now, attempt, floor)),
            _ => None,
        })
        .expect("a claim");
    let jobs = mirror
        .claim_jobs_from(epoch, limit, now, attempt, floor)
        .expect("the engine's epoch");
    event(EventKind::JobsClaimed {
        command: id,
        jobs,
        next_due: mirror.next_due(),
    })
}

/// The engine and a store, driven as a host would: commits applied in
/// order, claims answered from the store, Gmail requests kept for the
/// test to answer.
struct Driven {
    engine: Engine,
    mirror: crate::mirror::AccountMirror,
    requests: Vec<(CommandId, GmailRequest)>,
}

impl Driven {
    /// Message `m` (in the inbox), labels `defined`, `actions` admitted.
    fn new(defined: &[&str], actions: Vec<crate::outbox::Action>) -> Self {
        use crate::gmail::{Label, LabelKind};
        let mut mirror =
            crate::mirror::AccountMirror::new(AccountId("alice@example.com".into()), 1);
        mirror.claim(ENGINE_VERSION).expect("claim");
        for id in defined {
            let kind = if id.starts_with("Label_") {
                LabelKind::User
            } else {
                LabelKind::System
            };
            mirror.record_label(&LabelOp::Upsert(Label::plain(
                LabelId((*id).into()),
                *id,
                kind,
            )));
        }
        let id = MessageId("m".into());
        mirror.messages.insert(
            id.clone(),
            crate::mirror::MessageRecord {
                id: id.clone(),
                thread_id: crate::ids::ThreadId("t".into()),
                labels: crate::labels::set(["INBOX"]),
                checkpoint: Some(HistoryId(50)),
                unverified: None,
                content: crate::mirror::Content::Pending,
            },
        );
        for action in actions {
            mirror.admit_action(
                &crate::outbox::ActionRequest::Messages {
                    ids: vec![id.clone()],
                    action,
                },
                Timestamp(0),
            );
        }
        let mut driven = Self {
            engine: live(100),
            mirror,
            requests: Vec::new(),
        };
        let claim = driven.engine.claim_jobs(Timestamp(0));
        driven.settle(claim);
        driven
    }

    /// Carry out `commands` and whatever they lead to, but Gmail's.
    fn settle(&mut self, commands: Vec<Command>) {
        let mut queue: std::collections::VecDeque<Command> = commands.into();
        while let Some(command) = queue.pop_front() {
            let answer = match &command.kind {
                CommandKind::Commit(commit) => Some(event(match self.mirror.apply(commit) {
                    crate::commit::CommitOutcome::Applied { .. } => {
                        EventKind::CommitApplied { commit: commit.id }
                    }
                    crate::commit::CommitOutcome::Rejected(reason) => EventKind::CommitRejected {
                        commit: commit.id,
                        reason,
                    },
                })),
                CommandKind::ClaimJobs { .. } => {
                    Some(claim_from(&mut self.mirror, std::slice::from_ref(&command)))
                }
                CommandKind::Gmail(call) => {
                    self.requests.push((command.id, call.request.clone()));
                    None
                }
                CommandKind::Schedule { .. }
                | CommandKind::DeleteBlob { .. }
                | CommandKind::ReportStatus(_)
                | CommandKind::AdvanceAudit(_)
                | CommandKind::RunSubmissions { .. } => None,
            };
            if let Some(answer) = answer {
                queue.extend(self.engine.handle(answer));
            }
        }
    }

    /// The modify asked for: its command, adds and removes.
    fn modify(&mut self) -> (CommandId, Vec<LabelId>, Vec<LabelId>) {
        let at = self
            .requests
            .iter()
            .position(|(_, r)| matches!(r, GmailRequest::Modify(_)))
            .expect("a modify");
        match self.requests.remove(at) {
            (id, GmailRequest::Modify(group)) => (id, group.add, group.remove),
            _ => unreachable!("a modify"),
        }
    }

    fn has(&self, request: &GmailRequest) -> bool {
        self.requests.iter().any(|(_, r)| r == request)
    }

    /// Gmail refuses the modify asked for for good (a 400).
    fn refuse(&mut self) -> (Vec<LabelId>, Vec<LabelId>) {
        let (command, add, remove) = self.modify();
        let answer = self.engine.handle(event(EventKind::RequestFailed {
            command,
            failure: Failure::Blocking(BlockingFailure {
                class: Blocking::Permanent,
                detail: "400 invalidArgument labelId not found".into(),
            }),
        }));
        self.settle(answer);
        (add, remove)
    }

    /// Gmail applies the modify asked for.
    fn deliver(&mut self) -> (Vec<LabelId>, Vec<LabelId>) {
        let (command, add, remove) = self.modify();
        let answer = self
            .engine
            .handle(event(EventKind::LabelsModified { command }));
        self.settle(answer);
        (add, remove)
    }

    /// Gmail answers the listing asked for with `listed`.
    fn list(&mut self, listed: &[&str]) {
        self.answer_labels(listed.iter().copied().chain(["UNREAD"]));
        while let Some(at) = self
            .requests
            .iter()
            .position(|(_, request)| matches!(request, GmailRequest::GetLabel { .. }))
        {
            let (command, _) = self.requests.remove(at);
            let answer = self.engine.handle(event(EventKind::RequestFailed {
                command,
                failure: Failure::NotFound,
            }));
            self.settle(answer);
        }
    }

    fn answer_labels<'a>(&mut self, listed: impl IntoIterator<Item = &'a str>) {
        use crate::gmail::{Label, LabelKind};
        let at = self
            .requests
            .iter()
            .position(|(_, r)| *r == GmailRequest::ListLabels)
            .expect("a listing");
        let (command, _) = self.requests.remove(at);
        let labels = listed
            .into_iter()
            .map(|id| {
                let kind = if id.starts_with("Label_") {
                    LabelKind::User
                } else {
                    LabelKind::System
                };
                Label::plain(LabelId(id.into()), id, kind)
            })
            .collect();
        let answer = self.engine.handle(event(EventKind::LabelsListed {
            command,
            labels,
            generation: self.mirror.record.label_generation,
            stored_user_labels: self.mirror.user_labels_oldest_first(),
        }));
        self.settle(answer);
    }

    /// A commit to apply to the store as another engine's.
    fn mirror_commit(&self) -> Commit {
        Commit {
            id: CommitId {
                epoch: self.mirror.record.epoch,
                seq: 9_999,
            },
            account: self.mirror.account.clone(),
            epoch: self.mirror.record.epoch,
            account_generation: self.mirror.record.generation,
            engine_version: ENGINE_VERSION,
            cursor: None,
            claim: None,
            sync: None,
            messages: Vec::new(),
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: JobPlan {
                priority: Priority::Live,
                import_due_at: Timestamp(0),
                draft_import_due_at: Timestamp(0),
                verify_due_at: Timestamp(0),
                cleanup_due_at: Timestamp(0),
                deliver_due_at: Timestamp(0),
                confirm_due_at: Timestamp(0),
                draft_refresh_due_at: Timestamp(0),
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        }
    }

    /// Each intent's label, and whether it is blocked.
    fn intents(&self) -> Vec<(&str, bool)> {
        self.mirror
            .intents
            .values()
            .map(|intent| {
                (
                    intent.label.0.as_str(),
                    matches!(intent.state, crate::outbox::IntentState::Blocked(_)),
                )
            })
            .collect()
    }
}

fn ids(ids: &[&str]) -> Vec<LabelId> {
    ids.iter().map(|id| LabelId((*id).into())).collect()
}

fn add_labels(labels: &[&str]) -> crate::outbox::Action {
    crate::outbox::Action::ChangeLabels(
        crate::outbox::LabelDelta::new(ids(labels), Vec::new()).expect("valid"),
    )
}

/// Gmail refuses a whole modify with 400 `labelId not found` when one
/// add names a deleted label (`label-edit-modify-deleted-label`): the
/// first refusal blocks nothing; the delivery waits for a label listing,
/// which drops the intent on the deleted label, then goes again with
/// the rest, a valid user label included.
#[test]
fn a_delivery_refused_for_a_user_label_waits_for_a_listing_and_goes_again() {
    use crate::outbox::StarState;
    for star in [false, true] {
        let mut actions = vec![add_labels(&["Label_dead", "Label_ok"])];
        if star {
            actions.push(crate::outbox::Action::SetStar(StarState::Starred));
        }
        let mut driven = Driven::new(&["INBOX", "STARRED", "Label_dead", "Label_ok"], actions);
        let (add, _) = driven.refuse();
        assert_eq!(add.len(), if star { 3 } else { 2 });
        assert!(driven.intents().iter().all(|(_, blocked)| !blocked));
        assert!(driven.has(&GmailRequest::ListLabels), "listed at once");
        assert!(
            !driven
                .requests
                .iter()
                .any(|(_, r)| matches!(r, GmailRequest::Modify(_))),
            "nothing goes before the listing"
        );
        driven.list(&["INBOX", "STARRED", "Label_ok"]);
        let (add, _) = driven.deliver();
        let expected: &[&str] = if star {
            &["Label_ok", "STARRED"]
        } else {
            &["Label_ok"]
        };
        assert_eq!(add, ids(expected));
        assert!(driven.intents().iter().all(|(_, blocked)| !blocked));
    }
}

/// Refused again after the listing, the adds that may be gone are
/// blocked and the rest goes alone; refused once more, it blocks. No
/// loop: each refusal sends less.
#[test]
fn a_second_refusal_blocks_only_the_user_label_adds() {
    use crate::outbox::StarState;
    let mut driven = Driven::new(
        &["INBOX", "STARRED", "Label_ok"],
        vec![
            add_labels(&["Label_ok"]),
            crate::outbox::Action::SetStar(StarState::Starred),
        ],
    );
    driven.refuse();
    driven.list(&["INBOX", "STARRED", "Label_ok"]);
    let (add, _) = driven.refuse();
    assert_eq!(add, ids(&["Label_ok", "STARRED"]));
    assert!(!driven.has(&GmailRequest::ListLabels), "nothing is parked");
    assert_eq!(driven.intents(), [("Label_ok", true), ("STARRED", false)]);
    let (add, _) = driven.refuse();
    assert_eq!(add, ids(&["STARRED"]));
    assert_eq!(driven.intents(), [("Label_ok", true), ("STARRED", true)]);
    assert!(
        !driven
            .requests
            .iter()
            .any(|(_, r)| matches!(r, GmailRequest::Modify(_))),
        "nothing more is sent"
    );
}

#[test]
fn a_new_intent_can_wait_after_the_previous_adds_were_removed_or_blocked() {
    for remove in [false, true] {
        let mut driven = Driven::new(
            &["INBOX", "Label_dead", "Label_other"],
            vec![add_labels(&["Label_dead"])],
        );
        driven.refuse();
        if remove {
            driven.list(&["INBOX", "Label_other"]);
        } else {
            driven.list(&["INBOX", "Label_dead", "Label_other"]);
            driven.refuse();
        }
        assert!(
            !driven
                .requests
                .iter()
                .any(|(_, r)| matches!(r, GmailRequest::Modify(_)))
        );
        assert!(driven.engine.relisted.is_empty());
        let answer = driven.engine.handle(event(EventKind::ActionRequested {
            action: ActionRequest::Messages {
                ids: vec![MessageId("m".into())],
                action: add_labels(&["Label_other"]),
            },
        }));
        driven.settle(answer);
        driven.refuse();
        assert!(driven.has(&GmailRequest::ListLabels));
    }
}

#[test]
fn an_incomplete_listing_releases_a_held_delivery_unchanged() {
    let mut driven = Driven::new(&["INBOX", "Label_ok"], vec![add_labels(&["Label_ok"])]);
    driven.refuse();
    driven.answer_labels(["INBOX"]);
    assert_eq!(driven.engine.status().label_listing_failures, 1);
    assert_eq!(driven.refuse().0, ids(&["Label_ok"]));
    assert_eq!(driven.intents(), [("Label_ok", true)]);
}

/// A delivery held for a listing goes again with what the store holds
/// then: a change admitted meanwhile, and nothing for a message deleted
/// meanwhile.
#[test]
fn a_held_delivery_follows_what_changed_meanwhile() {
    let mut driven = Driven::new(
        &["INBOX", "Label_dead", "Label_ok"],
        vec![add_labels(&["Label_dead", "Label_ok"])],
    );
    driven.refuse();
    // The user takes Label_ok back off while the delivery waits.
    driven.mirror.admit_action(
        &crate::outbox::ActionRequest::Messages {
            ids: vec![MessageId("m".into())],
            action: crate::outbox::Action::ChangeLabels(
                crate::outbox::LabelDelta::new(Vec::new(), ids(&["Label_ok"])).expect("valid"),
            ),
        },
        Timestamp(0),
    );
    driven.list(&["INBOX", "Label_ok"]);
    let (add, remove) = driven.deliver();
    assert_eq!((add, remove), (Vec::new(), ids(&["Label_ok"])));
    assert!(driven.intents().iter().all(|(_, blocked)| !blocked));

    let mut deleted = Driven::new(&["INBOX", "Label_dead"], vec![add_labels(&["Label_dead"])]);
    deleted.refuse();
    let mut tombstone = deleted.mirror_commit();
    tombstone.messages = vec![MessageOp::Tombstone {
        id: MessageId("m".into()),
        evidence: DeletionEvidence::History { at: HistoryId(60) },
    }];
    assert!(matches!(
        deleted.mirror.apply(&tombstone),
        crate::commit::CommitOutcome::Applied { .. }
    ));
    deleted.list(&["INBOX"]);
    assert!(deleted.engine.stopped().is_none());
    assert!(deleted.mirror.intents.is_empty());
    assert!(
        !deleted
            .requests
            .iter()
            .any(|(_, r)| matches!(r, GmailRequest::Modify(_)))
    );
}

/// A user opens a message while the gate holds Backfill back: the
/// store write raises its import behind the engine's back, and the
/// engine's next claim sends it in the Foreground class.
#[test]
fn a_prioritised_import_is_requested_in_the_foreground_class() {
    let mut mirror = crate::mirror::AccountMirror::new(AccountId("alice@example.com".into()), 1);
    mirror.claim(ENGINE_VERSION).expect("claim");
    let mut engine = live(100);
    let discover = |mirror: &crate::mirror::AccountMirror, seq: u64, id: &str| Commit {
        id: CommitId {
            epoch: mirror.record.epoch,
            seq,
        },
        account: mirror.account.clone(),
        epoch: mirror.record.epoch,
        account_generation: mirror.record.generation,
        engine_version: ENGINE_VERSION,
        cursor: None,
        claim: None,
        sync: None,
        messages: vec![MessageOp::Observe(MessageObservation {
            id: MessageId(id.into()),
            thread_id: crate::ids::ThreadId(format!("t-{id}")),
            labels: LabelSet::new(),
            checkpoint: HistoryId(50),
        })],
        labels: Vec::new(),
        account_ops: Vec::new(),
        job_plan: JobPlan {
            priority: Priority::Backfill,
            import_due_at: Timestamp(0),
            draft_import_due_at: Timestamp(0),
            verify_due_at: Timestamp(0),
            cleanup_due_at: Timestamp(0),
            deliver_due_at: Timestamp(0),
            confirm_due_at: Timestamp(0),
            draft_refresh_due_at: Timestamp(0),
        },
        jobs: Vec::new(),
        intents: Vec::new(),
        drafts: Vec::new(),
    };
    mirror.apply(&discover(&mirror, 1_000, "old"));

    // The backlog's import is deferred by the gate: Backfill is held back.
    let claim = engine.claim_jobs(Timestamp(0));
    let commands = engine.handle(claim_from(&mut mirror, &claim));
    let import = commands
        .iter()
        .find(|c| matches!(&c.kind, CommandKind::Gmail(_)))
        .expect("an import")
        .id;
    let deferred = engine.handle(event(EventKind::RequestDeferred {
        command: import,
        until: Timestamp(60_000),
    }));
    mirror.apply(&first_commit(deferred).expect("the deferral's commit"));

    // A message is discovered, and the user opens it.
    mirror.apply(&discover(&mirror, 1_001, "opened"));
    let report = mirror.prioritise(&[MessageId("opened".into())], Timestamp(1_000));
    assert_eq!(report.queued, vec![MessageId("opened".into())]);

    let claim = engine.claim_jobs(Timestamp(1_000));
    assert!(
        claim.iter().any(|c| matches!(
            c.kind,
            CommandKind::ClaimJobs {
                floor: Priority::Live,
                ..
            }
        )),
        "Backfill is still held back: {claim:?}"
    );
    let commands = engine.handle(claim_from(&mut mirror, &claim));
    let calls: Vec<&GmailCall> = commands
        .iter()
        .filter_map(|c| match &c.kind {
            CommandKind::Gmail(call) => Some(call),
            _ => None,
        })
        .collect();
    assert_eq!(calls.len(), 1, "{commands:?}");
    assert_eq!(
        calls[0].request,
        GmailRequest::ImportMessage {
            id: MessageId("opened".into())
        }
    );
    assert_eq!(calls[0].priority, Priority::Foreground);
    assert_eq!(calls[0].cost, quota::QuotaUnits(60));
}

#[test]
fn with_watches_off_no_renewal_is_scheduled_or_sent() {
    let snapshot = StoreSnapshot {
        account: AccountId("alice@example.com".into()),
        epoch: Epoch(1),
        engine_version: ENGINE_VERSION,
        cursor: Some(HistoryId(100)),
        sync: SyncState::Live,
        watch_expiration: None,
        last_activity: None,
        cooldown: None,
        rng_seed: 7,
        labels_refreshed_at: None,
        audited_at: None,
        audit_progress: None,
        audit_schedule: AuditSchedule::default(),
        account_generation: 1,
        label_ids: LabelSet::new(),
        drafts_refreshed_at: None,
    };
    let config = EngineConfig {
        watch: WatchPolicy::Off,
        ..EngineConfig::default()
    };
    let mut engine = Engine::new(snapshot.validate().expect("valid"), config);
    let started = engine.start(Timestamp(1_000));
    assert!(!started.iter().any(|c| matches!(
        c.kind,
        CommandKind::Schedule {
            timer: TimerKind::WatchRenewal,
            ..
        }
    )));
    let fired = engine.handle(event(EventKind::TimerFired {
        timer: TimerKind::WatchRenewal,
    }));
    assert!(!gmail_requests(&fired).contains(&&GmailRequest::Watch));
    let mut renewing = live(100);
    let started = renewing.start(Timestamp(1_000));
    assert!(started.iter().any(|c| matches!(
        c.kind,
        CommandKind::Schedule {
            timer: TimerKind::WatchRenewal,
            ..
        }
    )));
}

fn live(cursor: u64) -> Engine {
    engine_with(Some(cursor), SyncState::Live)
}

fn event(kind: EventKind) -> Event {
    Event {
        now: Timestamp(1_000),
        kind,
    }
}

fn gmail_requests(commands: &[Command]) -> Vec<&GmailRequest> {
    commands
        .iter()
        .filter_map(|c| match &c.kind {
            CommandKind::Gmail(call) => Some(&call.request),
            CommandKind::Commit(_)
            | CommandKind::Schedule { .. }
            | CommandKind::ClaimJobs { .. }
            | CommandKind::DeleteBlob { .. }
            | CommandKind::ReportStatus(_)
            | CommandKind::AdvanceAudit(_)
            | CommandKind::RunSubmissions { .. } => None,
        })
        .collect()
}

fn first_commit(commands: Vec<Command>) -> Option<Commit> {
    commands.into_iter().find_map(|c| match c.kind {
        CommandKind::Commit(commit) => Some(*commit),
        CommandKind::Gmail(_)
        | CommandKind::Schedule { .. }
        | CommandKind::ClaimJobs { .. }
        | CommandKind::DeleteBlob { .. }
        | CommandKind::ReportStatus(_)
        | CommandKind::AdvanceAudit(_)
        | CommandKind::RunSubmissions { .. } => None,
    })
}

fn push(engine: &mut Engine, history_id: u64) -> Vec<Command> {
    engine.handle(event(EventKind::PushReceived {
        history_id: HistoryId(history_id),
    }))
}

#[test]
fn newer_push_fetches_history_from_the_cursor() {
    let commands = push(&mut live(100), 105);
    assert_eq!(
        gmail_requests(&commands),
        vec![&GmailRequest::ListHistory {
            start: HistoryId(100),
            page_token: None
        }]
    );
}

#[test]
fn stale_push_does_nothing() {
    assert_eq!(push(&mut live(100), 90), Vec::new());
}

#[test]
fn a_push_during_a_pass_does_not_start_a_second_pass() {
    let mut engine = live(100);
    assert_eq!(gmail_requests(&push(&mut engine, 105)).len(), 1);
    assert!(gmail_requests(&push(&mut engine, 110)).is_empty());
}

#[test]
fn a_permanent_refusal_of_a_sync_request_blocks_instead_of_looping() {
    let mut engine = engine_with(
        None,
        SyncState::Bootstrapping(ReconcileProgress::begin(ReconcileReason::Bootstrap)),
    );
    let start = engine.start(Timestamp(0));
    let labels = start
        .iter()
        .find(|c| matches!(&c.kind, CommandKind::Gmail(call) if call.request == GmailRequest::ListLabels))
        .expect("labels are listed first")
        .id;
    let refusal = BlockingFailure {
        class: Blocking::Permanent,
        detail: "400".into(),
    };
    let commands = engine.handle(event(EventKind::RequestFailed {
        command: labels,
        failure: Failure::Blocking(refusal.clone()),
    }));
    assert!(gmail_requests(&commands).is_empty(), "no retry loop");
    assert_eq!(engine.stopped(), Some(&Stopped::Blocked(refusal)));
}

#[test]
fn a_result_for_another_message_leaves_the_job_waiting() {
    let mut engine = live(100);
    let job = ClaimedJob {
        work: ClaimedWork::Import(MessageId("a".into())),
        priority: Priority::Live,
        failed_attempts: 0,
        attempt: AttemptId(1),
    };
    let claim = engine.claim_jobs(Timestamp(0));
    let claim = claim.first().expect("a claim").id;
    let commands = engine.handle(event(EventKind::JobsClaimed {
        command: claim,
        jobs: vec![job],
        next_due: None,
    }));
    let import = commands
        .iter()
        .find(|c| matches!(&c.kind, CommandKind::Gmail(_)))
        .expect("the import is fetched")
        .id;
    let wrong = engine.handle(event(EventKind::MessageNotFound {
        command: import,
        message_id: MessageId("b".into()),
    }));
    assert!(
        first_commit(wrong).is_none(),
        "b's 404 must not finish a's import"
    );
    let right = engine.handle(event(EventKind::MessageNotFound {
        command: import,
        message_id: MessageId("a".into()),
    }));
    assert!(first_commit(right).is_some(), "a's own answer still lands");
}

#[test]
fn a_refused_claim_stops_the_engine() {
    let mut engine = live(100);
    let claim = engine.claim_jobs(Timestamp(0));
    let claim = claim.first().expect("a claim").id;
    let commands = engine.handle(event(EventKind::JobsClaimRejected {
        command: claim,
        reason: Rejection::StaleEpoch,
    }));
    assert!(gmail_requests(&commands).is_empty());
    assert_eq!(
        engine.stopped(),
        Some(&Stopped::Superseded(Rejection::StaleEpoch))
    );
}

#[test]
fn start_without_cursor_bootstraps() {
    let mut engine = engine_with(
        None,
        SyncState::Bootstrapping(ReconcileProgress::begin(ReconcileReason::Bootstrap)),
    );
    let commands = engine.start(Timestamp(0));
    assert_eq!(gmail_requests(&commands), vec![&GmailRequest::ListLabels]);
    assert_eq!(engine.status().phase, SyncPhase::Bootstrapping);
}

#[test]
fn history_page_commits_ops_and_cursor_then_adopts_on_apply() {
    let mut engine = live(100);
    let command = push(&mut engine, 105)[0].id;
    let page = HistoryPage {
        records: vec![crate::gmail::HistoryRecord::MessageDeleted {
            id: HistoryId(103),
            message_id: MessageId("m".into()),
        }],
        history_id: HistoryId(105),
        next_page_token: None,
    };
    let commit = first_commit(engine.handle(event(EventKind::HistoryFetched { command, page })))
        .expect("page commit");
    assert_eq!(
        commit.cursor,
        Some(CursorMove {
            expected: Some(HistoryId(100)),
            to: HistoryId(105)
        })
    );
    assert_eq!(
        engine.status().cursor,
        Some(HistoryId(100)),
        "not adopted before apply"
    );
    let _ = engine.handle(event(EventKind::CommitApplied { commit: commit.id }));
    assert_eq!(engine.status().cursor, Some(HistoryId(105)));
}

#[test]
fn results_from_another_epoch_are_ignored() {
    let mut engine = live(100);
    let mut command = push(&mut engine, 105)[0].id;
    command.epoch = Epoch(0);
    let page = HistoryPage {
        records: Vec::new(),
        history_id: HistoryId(105),
        next_page_token: None,
    };
    assert_eq!(
        engine.handle(event(EventKind::HistoryFetched { command, page })),
        Vec::new()
    );
}

#[test]
fn a_stale_epoch_rejection_stops_the_engine() {
    let mut engine = live(100);
    let command = push(&mut engine, 105)[0].id;
    let page = HistoryPage {
        records: Vec::new(),
        history_id: HistoryId(105),
        next_page_token: None,
    };
    let commit = first_commit(engine.handle(event(EventKind::HistoryFetched { command, page })))
        .expect("the last page moves the cursor");
    let _ = engine.handle(event(EventKind::CommitRejected {
        commit: commit.id,
        reason: Rejection::StaleEpoch,
    }));
    assert_eq!(
        engine.stopped(),
        Some(&Stopped::Superseded(Rejection::StaleEpoch))
    );
    assert!(push(&mut engine, 200).is_empty());
}

#[test]
fn expired_history_starts_reconciliation() {
    let mut engine = live(100);
    let command = push(&mut engine, 105)[0].id;
    let commit = first_commit(engine.handle(event(EventKind::HistoryExpired { command })))
        .expect("lifecycle commit");
    assert!(matches!(commit.sync, Some(SyncState::Reconciling(_))));
    assert_eq!(engine.status().phase, SyncPhase::Reconciling);
}

/// A refresh listing in flight when reconciliation lists the labels is
/// dropped: answered after the reconciliation's own, it would apply an
/// older listing over a newer one.
#[test]
fn a_reconciliation_listing_supersedes_a_refresh_in_flight() {
    use crate::gmail::{Label, LabelKind};
    let mut engine = live(100);
    let started = engine.start(Timestamp(1_000));
    let listing = |commands: &[Command]| {
        commands
            .iter()
            .find(|c| {
                matches!(&c.kind, CommandKind::Gmail(call) if call.request == GmailRequest::ListLabels)
            })
            .map(|c| c.id)
    };
    let refresh = listing(&started).expect("a refresh on start");
    let command = started
        .iter()
        .find(|c| {
            matches!(&c.kind, CommandKind::Gmail(call) if matches!(call.request, GmailRequest::ListHistory { .. }))
        })
        .expect("a history pass on start")
        .id;
    let commit = first_commit(engine.handle(event(EventKind::HistoryExpired { command })))
        .expect("lifecycle commit");
    let reconciling = engine.handle(event(EventKind::CommitApplied { commit: commit.id }));
    let reconcile = listing(&reconciling).expect("reconciliation lists the labels");
    let defined = |names: &[&str]| -> Vec<Label> {
        names
            .iter()
            .map(|id| Label::plain(LabelId((*id).into()), *id, LabelKind::System))
            .collect()
    };
    let late = engine.handle(event(EventKind::LabelsListed {
        command: refresh,
        labels: defined(&["INBOX", "UNREAD", "OLD"]),
        generation: 0,
        stored_user_labels: Vec::new(),
    }));
    assert!(first_commit(late).is_none(), "the older listing is ignored");
    let applied = first_commit(engine.handle(event(EventKind::LabelsListed {
        command: reconcile,
        labels: defined(&["INBOX", "UNREAD"]),
        generation: 0,
        stored_user_labels: Vec::new(),
    })))
    .expect("the reconciliation's listing applies");
    assert!(matches!(
        applied.labels.as_slice(),
        [LabelOp::ReplaceAll { labels, .. }] if *labels == defined(&["INBOX", "UNREAD"])
    ));
}

#[test]
fn audit_rate_limits_publish_shared_cooldowns() {
    for class in [Retryable::ProjectRateLimited, Retryable::AccountRateLimited] {
        let mut engine = live(100);
        let now = Timestamp(10_000);
        let request = engine.on_timer(TimerKind::Audit, now).remove(0);
        let commands = engine.on_failed(
            request.id,
            &Failure::Retryable(RetryableFailure {
                class,
                retry_after: Some(Duration::from_secs(300)),
                detail: "quota".into(),
            }),
            now,
        );
        let target = if class == Retryable::ProjectRateLimited {
            crate::retry::QuotaTarget::Project
        } else {
            crate::retry::QuotaTarget::Account(engine.state.account.clone())
        };
        assert!(commands.iter().any(|command| matches!(&command.kind,
            CommandKind::Commit(commit) if commit.account_ops.iter().any(|op|
                matches!(op, AccountOp::SetCooldown(cooldown) if
                    cooldown.target == target && cooldown.until == now.plus(Duration::from_secs(300)))))));
    }
}

#[test]
fn a_late_baseline_hold_runs_its_follow_up_and_frees_four_slots() {
    let mut driven = Driven::new(&["INBOX", "Label_ok"], Vec::new());
    driven.engine.state.sync =
        SyncState::Reconciling(ReconcileProgress::begin(ReconcileReason::HistoryExpired));
    driven
        .mirror
        .record
        .sync
        .clone_from(&driven.engine.state.sync);
    driven.mirror.record.cursor = Some(HistoryId(100));
    let listing = driven
        .engine
        .list_labels(Priority::Backfill, Waiting::Labels, Timestamp(0));
    driven.settle(vec![listing]);
    let row = driven.mirror.messages[&MessageId("m".into())].clone();
    for i in 0..JOB_CONCURRENCY {
        let id = MessageId(format!("held-{i}"));
        driven.mirror.messages.insert(
            id.clone(),
            crate::mirror::MessageRecord {
                id: id.clone(),
                ..row.clone()
            },
        );
        driven.mirror.admit_action(
            &ActionRequest::Messages {
                ids: vec![id],
                action: add_labels(&["Label_ok"]),
            },
            Timestamp(0),
        );
    }
    let claim = driven.engine.claim_jobs(Timestamp(0));
    driven.settle(claim);
    for _ in 0..JOB_CONCURRENCY {
        driven.refuse();
    }
    let import = MessageId("queued-import".into());
    driven.mirror.jobs.insert(
        JobKind::Import(import.clone()),
        crate::jobs::Job {
            kind: JobKind::Import(import.clone()),
            priority: Priority::Backfill,
            failed_attempts: 0,
            state: crate::jobs::JobState::Ready {
                due_at: Timestamp(0),
            },
        },
    );
    driven.answer_labels(["INBOX", "UNREAD", "Label_ok"]);
    assert!(!driven.has(&GmailRequest::ListLabels));
    let profile = driven
        .requests
        .iter()
        .find(|(_, request)| *request == GmailRequest::GetProfile)
        .unwrap()
        .0;
    let commands = driven.engine.handle(event(EventKind::ProfileFetched {
        command: profile,
        history_id: HistoryId(100),
    }));
    driven.settle(commands);
    assert!(
        driven.has(&GmailRequest::ListLabels),
        "the queued follow-up is sent at baseline capture"
    );
    driven.answer_labels(["INBOX", "UNREAD", "Label_ok"]);
    for _ in 0..JOB_CONCURRENCY {
        driven.deliver();
    }
    assert!(driven.engine.parked.is_empty());
    assert!(driven.has(&GmailRequest::ImportMessage { id: import }));
}

#[test]
fn audit_due_time_survives_restart_and_uses_backfill_quota() {
    let mut engine = live(100);
    let completed = Timestamp(10_000);
    engine.state.audited_at = Some(completed);
    let due = completed.plus(engine.config.audit_interval);
    let snapshot = engine.state.clone().validate().expect("live");
    for now in [completed, due.minus(Duration::from_millis(1))] {
        let mut restarted = Engine::new(snapshot.clone(), engine.config.clone());
        let out = restarted.start(now);
        assert!(out.iter().any(|command| command.kind
            == CommandKind::Schedule {
                timer: TimerKind::Audit,
                at: due,
            }));
        assert!(
            !out.iter()
                .any(|command| matches!(&command.kind, CommandKind::Gmail(call)
            if matches!(call.request, GmailRequest::AuditMessages { .. })))
        );
    }
    let mut restarted = Engine::new(snapshot, engine.config);
    let out = restarted.on_timer(TimerKind::Audit, due);
    assert!(
        matches!(out.as_slice(), [Command { kind: CommandKind::Gmail(call), .. }]
        if call.request == GmailRequest::AuditMessages { page_token: None }
            && call.priority == Priority::Backfill && call.cost == quota::QuotaUnits(5))
    );
}

#[test]
fn an_audit_does_one_step_per_claim_and_reports_store_counts() {
    let mut engine = live(100);
    let now = Timestamp(10_000);
    let page_token = PageToken("continued".into());
    engine.state.audit_progress = Some(AuditProgress::Listing(page_token.clone()));
    let request = engine.on_timer(TimerKind::Audit, now).remove(0);
    assert!(matches!(request.kind, CommandKind::Gmail(call)
        if call.request == GmailRequest::AuditMessages { page_token: Some(page_token) }));
    let checked = engine
        .on_audit_page(request.id, vec![MessageId("missing".into())], None, now)
        .remove(0);
    assert!(
        matches!(&checked.kind, CommandKind::AdvanceAudit(AuditRequest {
        step: AuditStep::Page { ids, next: None }, ..
    }) if ids == &[MessageId("missing".into())])
    );
    let report = AuditReport {
        found_missing: 1,
        found_unlisted: 0,
        abandoned: None,
    };
    let jobs = engine.on_audit_advanced(
        checked.id,
        AuditOutcome::Applied {
            completed_at: None,
            report,
            retry_at: None,
        },
        now,
    );
    assert!(matches!(
        jobs.as_slice(),
        [Command {
            kind: CommandKind::Schedule {
                timer: TimerKind::Jobs,
                ..
            },
            ..
        }]
    ));
    assert_eq!(engine.status().audit, report);
    assert_eq!(engine.status().cursor, Some(HistoryId(100)));
    assert_eq!(engine.audit_next_run(), Some(now));
    assert!(engine.on_timer(TimerKind::Audit, now).is_empty());

    let mut restarted = live(100);
    restarted.state.audit_progress = Some(AuditProgress::Sweep(None));
    let request = restarted.on_timer(TimerKind::Audit, now).remove(0);
    assert!(matches!(
        request.kind,
        CommandKind::AdvanceAudit(AuditRequest {
            step: AuditStep::Continue,
            ..
        })
    ));
    let report = AuditReport {
        found_missing: 0,
        found_unlisted: 1,
        abandoned: None,
    };
    restarted.on_audit_advanced(
        request.id,
        AuditOutcome::Applied {
            completed_at: None,
            report,
            retry_at: None,
        },
        now,
    );
    assert_eq!(restarted.status().audit, report);
}

#[test]
fn an_oversized_audit_page_is_never_applied() {
    let mut engine = live(100);
    let now = Timestamp(0);
    let request = engine.on_timer(TimerKind::Audit, now).remove(0);
    let ids = vec![MessageId("invalid oversized page".into()); crate::audit::AUDIT_PAGE_SIZE + 1];
    let commands = engine.on_audit_page(request.id, ids, None, now);
    assert!(matches!(
        commands.as_slice(),
        [Command {
            kind: CommandKind::AdvanceAudit(AuditRequest {
                step: AuditStep::Abandon(AuditAbandonment::MalformedPage),
                ..
            }),
            ..
        }]
    ));
}

#[test]
fn an_audit_waits_for_the_live_history_pass() {
    let mut engine = live(100);
    let now = Timestamp(0);
    let history = engine.request_pass().remove(0);
    assert!(engine.on_timer(TimerKind::Audit, now).is_empty());
    let done = engine.on_history(
        history.id,
        &HistoryPage {
            history_id: HistoryId(100),
            records: Vec::new(),
            next_page_token: None,
        },
        now,
    );
    assert!(done.iter().any(|cmd| matches!(
        cmd.kind,
        CommandKind::Schedule {
            timer: TimerKind::Jobs,
            ..
        }
    )));
    let claim = engine.on_timer(TimerKind::Jobs, now).remove(0);
    let commands = engine.on_claimed(claim.id, Vec::new(), None, now);
    assert!(
        commands
            .iter()
            .any(|cmd| matches!(&cmd.kind, CommandKind::Gmail(call)
        if matches!(call.request, GmailRequest::AuditMessages { .. })))
    );
}

#[test]
fn an_account_problem_blocks_with_its_reason() {
    let mut engine = live(100);
    let command = push(&mut engine, 105)[0].id;
    let reason = BlockingFailure {
        class: Blocking::Account(crate::retry::AccountProblem::DelegationRevoked),
        detail: "unauthorized_client".into(),
    };
    let commands = engine.handle(event(EventKind::RequestFailed {
        command,
        failure: Failure::Blocking(reason.clone()),
    }));
    let commit = first_commit(commands).expect("blocking is committed");
    // The store wraps whatever state it holds when the block applies.
    assert_eq!(commit.sync, None);
    assert_eq!(commit.account_ops, vec![AccountOp::Block(reason.clone())]);
    assert_eq!(engine.stopped(), Some(&Stopped::Blocked(reason)));
}

#[test]
fn a_rejection_of_another_engines_commit_is_ignored() {
    let mut engine = live(100);
    let foreign = CommitId {
        epoch: Epoch(0),
        seq: 7,
    };
    let commands = engine.handle(event(EventKind::CommitRejected {
        commit: foreign,
        reason: Rejection::StaleEpoch,
    }));
    assert!(commands.is_empty());
    assert_eq!(engine.stopped(), None);
}

fn start_label_proofs(engine: &mut Engine, now: Timestamp) -> (CommandId, LabelId) {
    use crate::gmail::{Label, LabelKind};
    let started = engine.start(now);
    let list_cmd = started
        .iter()
        .find_map(|c| match &c.kind {
            CommandKind::Gmail(call) if call.request == GmailRequest::ListLabels => Some(c.id),
            _ => None,
        })
        .expect("initial label refresh");
    let labels = [
        "INBOX", "UNREAD", "SENT", "TRASH", "SPAM", "DRAFT", "STARRED",
    ]
    .into_iter()
    .map(|id| Label::plain(LabelId(id.into()), id, LabelKind::System))
    .collect();
    let proofs = engine.handle(Event {
        now,
        kind: EventKind::LabelsListed {
            command: list_cmd,
            labels,
            generation: 0,
            stored_user_labels: vec![LabelId("Label_1".into()), LabelId("Label_2".into())],
        },
    });
    proofs
        .iter()
        .find_map(|c| match &c.kind {
            CommandKind::Gmail(call) => match &call.request {
                GmailRequest::GetLabel { id } => Some((c.id, id.clone())),
                _ => None,
            },
            _ => None,
        })
        .expect("first proof")
}

fn get_label_cmd(commands: &[Command], expected: &str) -> Option<CommandId> {
    commands.iter().find_map(|c| match &c.kind {
        CommandKind::Gmail(call)
            if call.request
                == GmailRequest::GetLabel {
                    id: LabelId(expected.into()),
                } =>
        {
            Some(c.id)
        }
        _ => None,
    })
}

#[test]
fn label_proof_deferral_waits_and_retries_same_label() {
    let mut engine = live(100);
    let t0 = Timestamp(10_000);
    let (proof1_cmd, proof1_id) = start_label_proofs(&mut engine, t0);
    assert_eq!(proof1_id, LabelId("Label_1".into()));

    let until = Timestamp(25_000);
    let deferred = engine.handle(Event {
        now: t0,
        kind: EventKind::RequestDeferred {
            command: proof1_cmd,
            until,
        },
    });
    assert!(
        !deferred
            .iter()
            .any(|c| matches!(c.kind, CommandKind::Gmail(_))),
        "must not immediately fire another GetLabel on deferral"
    );
    assert!(deferred.iter().any(|c| {
        c.kind
            == CommandKind::Schedule {
                timer: TimerKind::Labels,
                at: until,
            }
    }));
    let retried = engine.handle(Event {
        now: until,
        kind: EventKind::TimerFired {
            timer: TimerKind::Labels,
        },
    });
    assert!(get_label_cmd(&retried, "Label_1").is_some());
}

#[test]
fn label_proof_cooldown_waits_and_account_block_stops_proofs() {
    let mut engine = live(100);
    let t0 = Timestamp(10_000);
    let (proof1_cmd, _) = start_label_proofs(&mut engine, t0);

    let cooled = engine.handle(Event {
        now: t0,
        kind: EventKind::RequestFailed {
            command: proof1_cmd,
            failure: Failure::Retryable(RetryableFailure {
                class: Retryable::AccountRateLimited,
                retry_after: Some(Duration::from_secs(30)),
                detail: "429".into(),
            }),
        },
    });
    assert!(
        !cooled
            .iter()
            .any(|c| matches!(c.kind, CommandKind::Gmail(_))),
        "must not fire next GetLabel during cooldown"
    );
    let cooldown_end = cooled
        .iter()
        .find_map(|c| match c.kind {
            CommandKind::Schedule {
                timer: TimerKind::CooldownOver,
                at,
            } => Some(at),
            _ => None,
        })
        .expect("cooldown timer");
    let resumed = engine.handle(Event {
        now: cooldown_end,
        kind: EventKind::TimerFired {
            timer: TimerKind::CooldownOver,
        },
    });
    let proof1_after_cd = get_label_cmd(&resumed, "Label_1").expect("Label_1 retried");

    let reason = BlockingFailure {
        class: Blocking::Account(crate::retry::AccountProblem::DelegationRevoked),
        detail: "revoked".into(),
    };
    let blocked = engine.handle(Event {
        now: cooldown_end,
        kind: EventKind::RequestFailed {
            command: proof1_after_cd,
            failure: Failure::Blocking(reason.clone()),
        },
    });
    assert!(
        !blocked
            .iter()
            .any(|c| matches!(c.kind, CommandKind::Gmail(_))),
        "must not fire remaining proofs after account block"
    );
    assert_eq!(engine.stopped(), Some(&Stopped::Blocked(reason)));
}

fn pending_submission(now: Timestamp) -> crate::submission::SubmissionRow {
    crate::submission::SubmissionRow {
        view: crate::submission::Submission {
            key: crate::submission::SubmissionKey("k1".into()),
            tracking_id: "tok-0123456789ab".into(),
            state: crate::submission::SubmissionState::Pending,
            send_at: now,
            confirmation_deadline: None,
            message_id: None,
            thread_id: None,
            refusal: None,
            retry_at: None,
        },
        fingerprint: "fp1".into(),
        content_digest: "digest1".into(),
        target_thread: None,
        blob: Some(crate::ids::BlobRef("staged.eml".into())),
        due_at: Some(now),
        dispatch: None,
        terminal_at: None,
    }
}

fn find_cooldown_commit(
    commands: &[Command],
    target: &QuotaTarget,
    until: Timestamp,
) -> Option<Commit> {
    commands.iter().find_map(|c| match &c.kind {
        CommandKind::Commit(commit)
            if commit.account_ops.iter().any(|op| {
                matches!(op, AccountOp::SetCooldown(cd) if &cd.target == target && cd.until == until)
            }) =>
        {
            Some((**commit).clone())
        }
        _ => None,
    })
}

#[test]
fn send_submissions_permanent_or_missing_failure_releases_job_slot() {
    for failure in [
        Failure::Blocking(BlockingFailure {
            class: Blocking::Permanent,
            detail: "400".into(),
        }),
        Failure::NotFound,
    ] {
        let mut engine = live(100);
        let now = Timestamp(10_000);
        let claim = engine.claim_jobs(now).remove(0).id;
        let claimed = engine.handle(Event {
            now,
            kind: EventKind::JobsClaimed {
                command: claim,
                jobs: vec![ClaimedJob {
                    work: ClaimedWork::SendSubmissions,
                    priority: Priority::Foreground,
                    failed_attempts: 0,
                    attempt: AttemptId(1),
                }],
                next_due: None,
            },
        });
        let run_cmd = claimed
            .iter()
            .find(|c| matches!(c.kind, CommandKind::RunSubmissions { .. }))
            .expect("RunSubmissions")
            .id;
        assert_eq!(engine.running_jobs, 1);

        let failed = engine.handle(Event {
            now,
            kind: EventKind::RequestFailed {
                command: run_cmd,
                failure,
            },
        });
        let commit = first_commit(failed.clone()).expect("finish commit for SendSubmissions");
        let [
            JobOp::Finish {
                outcome: JobOutcome::Retry { due_at },
                ..
            },
        ] = commit.jobs.as_slice()
        else {
            panic!(
                "expected Retry outcome for SendSubmissions: {:?}",
                commit.jobs
            );
        };
        let due_at = *due_at;
        assert!(due_at > now, "retry should back off past now");
        assert!(failed.iter().any(|c| matches!(
            c.kind,
            CommandKind::Schedule { timer: TimerKind::Jobs, at } if at == due_at
        )));

        let mut mirror = crate::mirror::AccountMirror::new(
            engine.state.account.clone(),
            engine.state.account_generation,
        );
        mirror.record.epoch = engine.state.epoch;
        let _ = mirror.write_submission(
            engine.state.account_generation,
            &crate::submission::SubmissionWrite::Admit(Box::new(pending_submission(now))),
            now,
        );
        let _ = mirror
            .claim_jobs(engine.state.epoch, 1, now, AttemptId(1))
            .expect("claim");
        assert!(matches!(
            mirror.apply(&commit),
            crate::commit::CommitOutcome::Applied { .. }
        ));
        assert_eq!(
            mirror.jobs.get(&JobKind::SendSubmissions).map(|j| &j.state),
            Some(&crate::jobs::JobState::Ready { due_at }),
            "SendSubmissions must stay scheduled for remaining queued submissions"
        );

        let _ = engine.handle(Event {
            now,
            kind: EventKind::CommitApplied { commit: commit.id },
        });
        assert_eq!(engine.running_jobs, 0, "job slot must not leak");
    }
}

#[test]
fn concurrent_project_cooldown_is_not_suppressed_by_longer_account_cooldown() {
    let mut engine = live(100);
    let now = Timestamp(10_000);
    let claim = engine.claim_jobs(now).remove(0).id;
    let claimed = engine.handle(Event {
        now,
        kind: EventKind::JobsClaimed {
            command: claim,
            jobs: vec![
                ClaimedJob {
                    work: ClaimedWork::Import(MessageId("m1".into())),
                    priority: Priority::Live,
                    failed_attempts: 0,
                    attempt: AttemptId(1),
                },
                ClaimedJob {
                    work: ClaimedWork::Import(MessageId("m2".into())),
                    priority: Priority::Live,
                    failed_attempts: 0,
                    attempt: AttemptId(2),
                },
            ],
            next_due: None,
        },
    });
    let gmail_cmds: Vec<CommandId> = claimed
        .iter()
        .filter(|c| matches!(c.kind, CommandKind::Gmail(_)))
        .map(|c| c.id)
        .collect();
    let (first_cmd, second_cmd) = (gmail_cmds[0], gmail_cmds[1]);

    let first = engine.on_failed(
        first_cmd,
        &Failure::Retryable(RetryableFailure {
            class: Retryable::AccountRateLimited,
            retry_after: Some(Duration::from_secs(300)),
            detail: "userRateLimitExceeded".into(),
        }),
        now,
    );
    let account_until = now.plus(Duration::from_secs(300));
    let account_commit = find_cooldown_commit(
        &first,
        &QuotaTarget::Account(engine.state.account.clone()),
        account_until,
    )
    .expect("account cooldown commit");

    let second = engine.on_failed(
        second_cmd,
        &Failure::Retryable(RetryableFailure {
            class: Retryable::ProjectRateLimited,
            retry_after: Some(Duration::from_secs(60)),
            detail: "rateLimitExceeded".into(),
        }),
        now,
    );
    let project_until = now.plus(Duration::from_secs(60));
    let project_commit = find_cooldown_commit(&second, &QuotaTarget::Project, project_until)
        .expect("project cooldown must not be suppressed by a longer account cooldown");
    assert_eq!(
        engine.state.cooldown.as_ref().map(|c| c.until),
        Some(account_until)
    );

    let mut mirror = crate::mirror::AccountMirror::new(
        engine.state.account.clone(),
        engine.state.account_generation,
    );
    mirror.record.epoch = engine.state.epoch;
    let _ = mirror.apply(&account_commit);
    let _ = mirror.apply(&project_commit);
    assert_eq!(
        mirror.record.cooldown.as_ref().map(|c| c.until),
        Some(account_until)
    );
}

#[test]
fn reconciling_abandons_active_audit_to_cleanup() {
    // Entering Reconciling abandons Listing/Sweep to Cleanup { after: None, complete: false }.
    let mut engine = live(100);
    let now = Timestamp(10_000);
    engine.state.audit_progress = Some(AuditProgress::Listing(PageToken("tok".into())));
    let _ = engine.begin_reconcile(ReconcileReason::HistoryExpired, now);
    assert_eq!(
        engine.state.audit_progress,
        Some(AuditProgress::Cleanup {
            after: None,
            complete: false
        })
    );

    // Finishing reconcile back to Live also catches any active Sweep carried
    // over from a snapshot.
    let mut progress = ReconcileProgress::begin(ReconcileReason::HistoryExpired);
    progress = progress.with_baseline(HistoryId(150), Vec::new());
    let mut engine = live(100);
    engine.state.sync = SyncState::Reconciling(progress.clone());
    engine.state.audit_progress = Some(AuditProgress::Sweep(Some(MessageId("m5".into()))));
    let done = engine.finish_reconcile(&progress, now);
    let commit = first_commit(done).expect("finish reconcile commit");
    let _ = engine.handle(Event {
        now,
        kind: EventKind::CommitApplied { commit: commit.id },
    });
    assert_eq!(
        engine.state.audit_progress,
        Some(AuditProgress::Cleanup {
            after: None,
            complete: false
        })
    );
}

#[test]
fn audit_rejected_with_stale_version_preserves_rejection_reason() {
    let mut engine = live(100);
    let now = Timestamp(10_000);
    engine.state.audit_progress = Some(AuditProgress::Sweep(None));
    let cmd = engine.on_timer(TimerKind::Audit, now).remove(0);
    let _ = engine.on_audit_advanced(cmd.id, AuditOutcome::Rejected(Rejection::StaleVersion), now);
    assert_eq!(
        engine.stopped(),
        Some(&Stopped::Superseded(Rejection::StaleVersion))
    );
}

#[test]
fn attempt_masks_sequence_to_lower_32_bits() {
    let mut engine = live(100);
    engine.state.epoch = Epoch(5);
    engine.next_attempt = 0x1_0000_0007;
    assert_eq!(engine.attempt(), AttemptId((5 << 32) | 7));
}
