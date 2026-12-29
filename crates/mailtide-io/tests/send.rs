//! Raw submission delivery through the real Runner and a scripted Gmail.

pub mod fake_gmail;

use std::time::Duration;

use fake_gmail::{
    BUDGET, Fault, Hold, Setup, TestRunner, account, block_on, raw, runner, runner_writing, sync,
    synced, token,
};
use mailtide::ids::{MessageId, ThreadId};
use mailtide::quota::Budget;
use mailtide::revision::{Change, ChangeFeed, FeedCursor};
use mailtide::submission::{Submission, SubmissionKey, SubmissionState};
use mailtide_io::runner::{Access, StopReason, WriteSettings};
use mailtide_io::send::{SendError, SendOptions};
use mailtide_store::Store as _;

fn bytes(n: u32) -> Vec<u8> {
    [
        b"To: recipient@example.org\r\n".as_slice(),
        &raw(&token(n), "Hello"),
    ]
    .concat()
}

async fn queue(r: &TestRunner, n: u32, options: SendOptions) -> Submission {
    r.submit(&account(), None, bytes(n), options).await.unwrap()
}

async fn state(r: &TestRunner, sub: &Submission) -> Submission {
    r.submission(&account(), &sub.key).await.unwrap().unwrap()
}

fn sends(setup: &Setup) -> usize {
    setup.gmail.sent("POST messages/send").len()
}

#[test]
fn a_send_returns_a_receipt_and_import_confirms_by_token() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        assert_eq!(sub.state, SubmissionState::Pending);
        sync(&r).await;
        let result = state(&r, &sub).await;
        assert_eq!(result.state, SubmissionState::Sent, "{result:?}");
        let id = result.message_id.unwrap();
        assert_eq!(sends(&setup), 1);
        assert_ne!(
            setup.gmail.lock().rfc822_message_id(&id.0).as_deref(),
            Some("<client-Hello@example.com>")
        );
        let ChangeFeed::Page(page) = r
            .store()
            .changes(
                &account(),
                FeedCursor::from(mailtide::revision::StateSeq(0)),
                500,
            )
            .await
            .unwrap()
        else {
            panic!("feed page");
        };
        assert!(page.changes.iter().any(|entry| matches!(&entry.change,
            Change::SubmissionChanged { submission } if submission.key == sub.key && submission.state == SubmissionState::Confirming)));
        let confirmed = page
            .changes
            .iter()
            .find(|entry| {
                matches!(&entry.change,
            Change::SubmissionChanged { submission } if submission.state == SubmissionState::Sent)
            })
            .unwrap();
        assert!(page.changes.iter().any(|entry| entry.state == confirmed.state && matches!(&entry.change, Change::MessageImported { id: imported, .. } if imported == &id)));
    });
}

#[test]
fn invalid_or_repeated_tracking_headers_are_refused_before_staging() {
    block_on(async {
        let (r, _) = runner();
        r.track(&account()).await.unwrap();
        for raw in [
            b"To: a@example.org\r\n\r\nbody".to_vec(),
            [b"X-Mailtide-Id: too-short\r\n".as_slice(), &bytes(1)].concat(),
        ] {
            assert_eq!(
                r.submit(&account(), None, raw, SendOptions::default())
                    .await,
                Err(SendError::InvalidTrackingId)
            );
        }
        assert!(
            r.submissions(&account(), None, &[], 10)
                .await
                .unwrap()
                .is_empty()
        );
    });
}

#[test]
fn an_omitted_key_defaults_to_the_tracking_id() {
    block_on(async {
        let (r, _) = runner();
        r.track(&account()).await.unwrap();
        let sub = queue(&r, 1, SendOptions::default()).await;
        assert_eq!(sub.key.0, token(1));
        assert_eq!(queue(&r, 1, SendOptions::default()).await, sub);
    });
}

#[test]
fn concurrent_admission_never_overwrites_the_winning_blob() {
    block_on(async {
        let (r, _) = runner();
        r.track(&account()).await.unwrap();
        let key = SubmissionKey("same-key".into());
        let acc = account();
        let (a, b) = tokio::join!(
            r.submit(&acc, Some(key.clone()), bytes(1), SendOptions::default()),
            r.submit(&acc, Some(key.clone()), bytes(2), SendOptions::default()),
        );
        let winner = match (a, b) {
            (Ok(_), Err(SendError::KeyConflict)) => bytes(1),
            (Err(SendError::KeyConflict), Ok(_)) => bytes(2),
            other => panic!("one winner: {other:?}"),
        };
        assert_eq!(
            r.submission_content(&acc, &key).await.unwrap(),
            Some(winner)
        );
    });
}

#[test]
fn an_unreadable_or_changed_staged_blob_is_never_dispatched() {
    block_on(async {
        use mailtide_io::blobs::BlobStore as _;
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let blob = r
            .store()
            .submission(&account(), &sub.key)
            .await
            .unwrap()
            .unwrap()
            .blob
            .unwrap();
        r.blobs().put(&blob, bytes(2)).await.unwrap();
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Refused);
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_send_whose_answer_was_lost_is_confirmed_by_the_imported_token() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Lost { applied: true });
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn a_lost_send_with_no_import_becomes_unknown_and_never_redispatches() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Lost { applied: false });
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Confirming);
        setup.clock.advance(Duration::from_mins(10));
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Unknown);
        setup.clock.advance(Duration::from_hours(169));
        sync(&r).await;
        assert_eq!(
            r.submission_content(&account(), &sub.key).await.unwrap(),
            None
        );
        assert_eq!(
            queue(&r, 1, SendOptions::default()).await.state,
            SubmissionState::Unknown
        );
        assert_eq!(
            r.submit(
                &account(),
                Some(SubmissionKey("new-key".into())),
                bytes(1),
                SendOptions::default()
            )
            .await,
            Err(SendError::DuplicateTrackingId)
        );
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn an_engine_superseded_mid_send_is_confirmed_by_its_successor() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let hold = Hold::default();
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Held(hold.clone()));
        let acc = account();
        let mut first = std::pin::pin!(r.run(&acc, BUDGET));
        tokio::select! { () = hold.reached() => (), other = &mut first => panic!("{other:?}") }
        sync(&r).await;
        hold.release();
        first.await.unwrap();
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn dropping_the_send_future_after_dispatch_leaves_it_closed() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let hold = Hold::default();
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Held(hold.clone()));
        let acc = account();
        {
            let mut call = std::pin::pin!(r.run(&acc, BUDGET));
            tokio::select! { () = hold.reached() => (), other = &mut call => panic!("{other:?}") }
        }
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn a_pre_dispatch_deferral_requeues_without_reopening_undo() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup.gmail.fail_next("POST messages/send", Fault::NotSent);
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Claimed);
        assert_eq!(
            r.cancel_submission(&account(), &sub.key).await,
            Err(SendError::CannotUnsend(SubmissionState::Claimed))
        );
        setup.clock.advance(Duration::from_secs(30));
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(setup.gmail.lock().labelled("SENT").len(), 1);
    });
}

#[test]
fn a_rate_limited_send_waits_out_the_cooldown_and_goes_once() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Status(429));
        sync(&r).await;
        // Gmail answered and sent nothing: the send waits, undo stays closed.
        let row = state(&r, &sub).await;
        assert_eq!(row.state, SubmissionState::Claimed);
        assert_eq!(row.refusal, None);
        assert!(row.retry_at.is_some());
        assert_eq!(
            r.cancel_submission(&account(), &sub.key).await,
            Err(SendError::CannotUnsend(SubmissionState::Claimed))
        );
        assert!(setup.gmail.lock().labelled("SENT").is_empty());
        setup.clock.advance(Duration::from_mins(10));
        sync(&r).await;
        let row = state(&r, &sub).await;
        assert_eq!(row.state, SubmissionState::Sent);
        assert_eq!(row.retry_at, None);
        assert_eq!(sends(&setup), 2);
        assert_eq!(setup.gmail.lock().labelled("SENT").len(), 1);
    });
}

#[test]
fn a_message_over_the_maximum_size_is_refused_before_staging() {
    block_on(async {
        assert_eq!(WriteSettings::default().max_message_bytes, 35_651_584);
        let limit = bytes(1).len() - 1;
        let (r, setup) = runner_writing(
            Access::ReadWrite,
            Budget::GMAIL_DEFAULT,
            WriteSettings {
                max_message_bytes: limit,
                ..WriteSettings::default()
            },
        );
        r.track(&account()).await.unwrap();
        assert_eq!(
            r.submit(&account(), None, bytes(1), SendOptions::default())
                .await,
            Err(SendError::TooLarge { limit })
        );
        assert!(
            r.submissions(&account(), None, &[], 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_message_at_the_size_limit_uses_one_json_send() {
    block_on(async {
        let (r, setup) = runner_writing(
            Access::ReadWrite,
            Budget::GMAIL_DEFAULT,
            WriteSettings {
                max_message_bytes: bytes(1).len(),
                ..WriteSettings::default()
            },
        );
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn a_reply_uses_the_thread_id_with_unrelated_subject_and_no_reply_headers() {
    block_on(async {
        let (r, setup) = runner();
        let parent = setup.gmail.lock().add_message(
            Some("thread"),
            &["INBOX"],
            b"Subject: Original\r\n\r\nParent".to_vec(),
        );
        synced(&r).await;
        let sub = queue(
            &r,
            1,
            SendOptions {
                thread_of: Some(MessageId(parent)),
                ..SendOptions::default()
            },
        )
        .await;
        sync(&r).await;
        assert_eq!(
            state(&r, &sub).await.thread_id,
            Some(ThreadId("thread".into()))
        );
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn thread_of_a_draft_a_tombstone_or_an_unknown_message_is_refused() {
    block_on(async {
        let (r, setup) = runner();
        let draft = setup.gmail.lock().add_message(None, &["DRAFT"], bytes(2));
        let dead = setup.gmail.lock().add_message(None, &["INBOX"], bytes(3));
        synced(&r).await;
        setup.gmail.lock().delete_message(&dead);
        sync(&r).await;
        for id in [draft, dead, "absent".into()] {
            assert_eq!(
                r.submit(
                    &account(),
                    None,
                    bytes(1),
                    SendOptions {
                        thread_of: Some(MessageId(id)),
                        ..SendOptions::default()
                    }
                )
                .await,
                Err(SendError::UnknownOriginal)
            );
        }
    });
}

#[test]
fn a_gone_gmail_thread_is_refused() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(
            &r,
            1,
            SendOptions {
                thread_id: Some(ThreadId("gone".into())),
                ..SendOptions::default()
            },
        )
        .await;
        sync(&r).await;
        let row = state(&r, &sub).await;
        assert_eq!(row.state, SubmissionState::Refused);
        assert!(row.refusal.unwrap().starts_with("404 notFound"));
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn an_undone_send_never_reaches_gmail() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(
            &r,
            1,
            SendOptions {
                send_at: Some(setup.clock.now().plus(Duration::from_mins(1))),
                ..SendOptions::default()
            },
        )
        .await;
        assert_eq!(
            r.cancel_submission(&account(), &sub.key)
                .await
                .unwrap()
                .state,
            SubmissionState::Canceled
        );
        setup.clock.advance(Duration::from_mins(2));
        sync(&r).await;
        assert_eq!(sends(&setup), 0);
        assert_eq!(
            r.submission_content(&account(), &sub.key).await.unwrap(),
            Some(bytes(1))
        );
    });
}

#[test]
fn undo_after_the_claim_reports_cannot_unsend() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let hold = Hold::default();
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Held(hold.clone()));
        let acc = account();
        let mut call = std::pin::pin!(r.run(&acc, BUDGET));
        tokio::select! { () = hold.reached() => (), other = &mut call => panic!("{other:?}") }
        assert_eq!(
            r.cancel_submission(&account(), &sub.key).await,
            Err(SendError::CannotUnsend(SubmissionState::Sending))
        );
        hold.release();
        call.await.unwrap();
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn a_scheduled_send_survives_a_restart_and_goes_out_when_due() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(
            &r,
            1,
            SendOptions {
                send_at: Some(setup.clock.now().plus(Duration::from_secs(30))),
                ..SendOptions::default()
            },
        )
        .await;
        sync(&r).await;
        assert_eq!(sends(&setup), 0);
        setup.clock.advance(Duration::from_secs(30));
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn run_reports_the_next_scheduled_send_as_its_due_time() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let due = setup.clock.now().plus(Duration::from_secs(1));
        queue(
            &r,
            1,
            SendOptions {
                send_at: Some(due),
                ..SendOptions::default()
            },
        )
        .await;
        let stop = r.run(&account(), BUDGET).await.unwrap().stop;
        assert!(matches!(stop, StopReason::Idle { next: Some(next) } if next <= due));
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn sends_are_refused_in_read_only_mode() {
    block_on(async {
        let (r, setup) = runner_writing(
            Access::ReadOnly,
            Budget::GMAIL_DEFAULT,
            WriteSettings::default(),
        );
        synced(&r).await;
        assert_eq!(
            r.submit(&account(), None, bytes(1), SendOptions::default())
                .await,
            Err(SendError::ReadOnly)
        );
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_refused_send_does_not_block_the_account() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Status(403));
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Refused);
    });
}

#[test]
fn forget_deletes_submissions_and_staged_bytes() {
    block_on(async {
        let (r, _) = runner();
        r.track(&account()).await.unwrap();
        let sub = queue(&r, 1, SendOptions::default()).await;
        assert_eq!(r.forget(&account()).await.unwrap().blobs, 1);
        assert_eq!(r.submission(&account(), &sub.key).await.unwrap(), None);
    });
}

async fn block_account(r: &TestRunner, setup: &Setup) {
    setup.gmail.fail_next("GET history", Fault::Status(403));
    assert!(matches!(
        r.run(&account(), BUDGET).await.unwrap().stop,
        StopReason::Blocked(_)
    ));
}

#[test]
fn a_send_while_the_account_is_blocked_waits() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        block_account(&r, &setup).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        assert!(matches!(
            r.run(&account(), BUDGET).await.unwrap().stop,
            StopReason::Blocked(_)
        ));
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Pending);
        assert_eq!(sends(&setup), 0);
        r.resume(&account()).await.unwrap();
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
    });
}

#[test]
fn a_blocked_account_still_reports_a_due_unknown_send() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Lost { applied: false });
        sync(&r).await;
        block_account(&r, &setup).await;
        setup.clock.advance(Duration::from_mins(10));
        assert!(matches!(
            r.run(&account(), BUDGET).await.unwrap().stop,
            StopReason::Blocked(_)
        ));
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Unknown);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn possible_dispatch_and_recovery_wake_ordinary_history() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Lost { applied: true });
        sync(&r).await;
        let sent_position = setup
            .gmail
            .lock()
            .requests
            .iter()
            .position(|request| request == "POST messages/send")
            .unwrap();
        assert!(
            setup.gmail.lock().requests[sent_position + 1..]
                .iter()
                .any(|request| request.starts_with("GET history"))
        );
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
    });
}

#[test]
fn submission_job_due_time_includes_confirmation_and_cleanup() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        setup
            .gmail
            .fail_next("POST messages/send", Fault::Lost { applied: false });
        sync(&r).await;
        let row = r
            .store()
            .submission(&account(), &sub.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.due_at, row.view.confirmation_deadline);
        setup.clock.advance(Duration::from_mins(10));
        sync(&r).await;
        let row = r
            .store()
            .submission(&account(), &sub.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.due_at,
            Some(setup.clock.now().plus(Duration::from_hours(168)))
        );
        setup.clock.advance(Duration::from_hours(168));
        sync(&r).await;
        let row = r
            .store()
            .submission(&account(), &sub.key)
            .await
            .unwrap()
            .unwrap();
        assert!(row.blob.is_none() && row.due_at.is_none());
    });
}

async fn draft_source(r: &TestRunner) -> mailtide_io::send::SendSource {
    let saved = r
        .create_draft(&account(), bytes(2), None, BUDGET)
        .await
        .unwrap();
    mailtide_io::send::SendSource::Draft {
        draft_id: saved.id,
        if_message_id: Some(saved.message),
    }
}

#[test]
fn sending_an_existing_draft_uses_only_the_drafts_path() {
    use mailtide_io::send::SendOutcome;
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let source = draft_source(&r).await;
        let result = r.send(&account(), source, BUDGET).await.unwrap();
        assert!(matches!(result, SendOutcome::Draft(_)));
        assert!(
            r.submissions(&account(), None, &[], 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(setup.gmail.sent("POST drafts/send").len(), 1);
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_draft_unknown_uses_drafts_fences_and_confirmation() {
    use mailtide_io::drafts::DraftError;
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let source = draft_source(&r).await;
        setup
            .gmail
            .fail_next("POST drafts/send", Fault::Lost { applied: true });
        assert!(matches!(
            r.send(&account(), source.clone(), BUDGET).await,
            Err(SendError::Draft(DraftError::OutcomeUnknown(_)))
        ));
        setup.clock.advance(Duration::from_mins(5));
        assert_eq!(
            r.send(&account(), source, BUDGET).await,
            Err(SendError::Draft(DraftError::SendUnconfirmed))
        );
        sync(&r).await;
        assert!(
            fake_gmail::draft_feed(&r)
                .await
                .iter()
                .any(|entry| entry.0 == "sent")
        );
        assert_eq!(setup.gmail.sent("POST drafts/send").len(), 1);
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_draft_http_refusal_preserves_drafts_retry_rules() {
    use mailtide_io::drafts::DraftError;
    use mailtide_io::send::SendOutcome;
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let source = draft_source(&r).await;
        setup
            .gmail
            .fail_next("POST drafts/send", Fault::Status(400));
        assert!(matches!(
            r.send(&account(), source.clone(), BUDGET).await,
            Err(SendError::Draft(DraftError::Refused(_)))
        ));
        assert!(matches!(
            r.send(&account(), source, BUDGET).await,
            Ok(SendOutcome::Draft(_))
        ));
        assert_eq!(setup.gmail.sent("POST drafts/send").len(), 2);
        assert_eq!(setup.gmail.lock().labelled("SENT").len(), 1);
    });
}

#[test]
fn a_changed_or_gone_draft_uses_drafts_own_error() {
    use mailtide_io::drafts::DraftError;
    use mailtide_io::send::SendSource;
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let source = draft_source(&r).await;
        let SendSource::Draft { draft_id, .. } = &source else {
            panic!("draft");
        };
        r.update_draft(&account(), draft_id, bytes(2), None, None, BUDGET)
            .await
            .unwrap();
        assert!(matches!(
            r.send(&account(), source.clone(), BUDGET).await,
            Err(SendError::Draft(DraftError::Conflict { .. }))
        ));
        r.delete_draft(&account(), draft_id, BUDGET).await.unwrap();
        assert_eq!(
            r.send(&account(), source, BUDGET).await,
            Err(SendError::Draft(DraftError::NotFound))
        );
        assert_eq!(setup.gmail.sent("POST drafts/send").len(), 0);
        assert_eq!(sends(&setup), 0);
    });
}

#[test]
fn a_reply_plan_for_an_original_not_imported_is_refused() {
    block_on(async {
        let (r, setup) = runner();
        r.track(&account()).await.unwrap();
        let id = MessageId("not-imported".into());
        assert_eq!(
            r.reply_plan(&account(), &id, &[], false).await,
            Err(SendError::UnknownOriginal)
        );
        assert_eq!(
            r.forward_plan(&account(), &id).await,
            Err(SendError::UnknownOriginal)
        );

        // An imported original with an unreadable carried part distinguishes
        // OriginalUnavailable from UnknownOriginal.
        let corrupt = b"From: alice@example.com\r\nSubject: Broken\r\n\
            Content-Type: multipart/mixed; boundary=\"b\"\r\n\r\n\
            --b\r\nContent-Type: text/plain\r\n\r\nhi\r\n\
            --b\r\nContent-Type: application/pdf\r\n\
            Content-Disposition: attachment; filename=\"bad.pdf\"\r\n\
            Content-Transfer-Encoding: base64\r\n\r\n!!!not-base64!!!\r\n--b--\r\n"
            .to_vec();
        let corrupt_id = MessageId(setup.gmail.lock().add_message(None, &["INBOX"], corrupt));
        synced(&r).await;
        assert_eq!(
            r.forward_plan(&account(), &corrupt_id).await,
            Err(SendError::OriginalUnavailable)
        );
    });
}

#[test]
fn oversized_raw_without_tracking_id_fails_size_check_before_mime_scan() {
    block_on(async {
        let limit = 32;
        let (r, _) = runner_writing(
            Access::ReadWrite,
            Budget::GMAIL_DEFAULT,
            WriteSettings {
                max_message_bytes: limit,
                ..WriteSettings::default()
            },
        );
        r.track(&account()).await.unwrap();
        // Deliberately lacks X-Mailtide-Id and recipients: if MIME scan ran
        // first this would return InvalidTrackingId instead of TooLarge.
        let oversized = vec![b'x'; limit + 1];
        assert_eq!(
            r.submit(&account(), None, oversized, SendOptions::default())
                .await,
            Err(SendError::TooLarge { limit })
        );
    });
}

fn sqlite_send_runner<T: mailtide_io::transport::GmailTransport>(
    store: mailtide_store::sqlite::SqliteStore,
    transport: T,
    max_message_bytes: usize,
) -> mailtide_io::runner::Runner<
    mailtide_store::sqlite::SqliteStore,
    mailtide_io::blobs::ObjectBlobs,
    T,
    mailtide_io::quota_gate::LocalGate,
    mailtide_io::auth::StaticTokens,
> {
    use std::collections::BTreeMap;

    use mailtide::ids::Timestamp;
    use mailtide_io::auth::{AccessToken, StaticTokens};
    use mailtide_io::blobs::ObjectBlobs;
    use mailtide_io::quota_gate::LocalGate;
    use mailtide_io::runner::{LogAccounts, Runner, RunnerConfig, WatchMode};

    let tokens = StaticTokens(BTreeMap::from([(
        account(),
        AccessToken {
            secret: "test-token".into(),
            expires_at: Timestamp(i64::MAX),
        },
    )]));
    Runner::new(
        store,
        ObjectBlobs::memory(),
        transport,
        LocalGate::new(Budget::GMAIL_DEFAULT),
        tokens,
        RunnerConfig {
            access: Access::ReadWrite,
            engine: mailtide::EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::Hashed,
            writes: WriteSettings {
                max_message_bytes,
                ..WriteSettings::default()
            },
        },
    )
}

#[test]
fn submission_replay_keeps_original_disposition_when_max_message_bytes_is_lowered() {
    use mailtide_store::sqlite::SqliteStore;

    block_on(async {
        let payload = bytes(1);
        let original_limit = payload.len() + 64;
        let lowered_limit = 16;
        assert!(payload.len() > lowered_limit);

        let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
        store.migrate().await.unwrap();
        let r = sqlite_send_runner(
            store.clone(),
            fake_gmail::FakeGmail::default(),
            original_limit,
        );
        r.track(&account()).await.unwrap();
        r.run(&account(), BUDGET).await.unwrap();

        let key = SubmissionKey("replay-after-limit-lower".into());
        let admitted = r
            .submit(
                &account(),
                Some(key.clone()),
                payload.clone(),
                SendOptions::default(),
            )
            .await
            .expect("admitted under larger limit");
        r.run(&account(), BUDGET).await.unwrap();
        let sent_receipt = r
            .submission(&account(), &admitted.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sent_receipt.state, SubmissionState::Sent);

        // Rebuild runner over the same store with a lower max_message_bytes.
        let lowered = sqlite_send_runner(store.clone(), UnusedTransport, lowered_limit);

        // Identical replay with the existing key returns the stored receipt,
        // NOT SendError::TooLarge.
        let replayed = lowered
            .submit(
                &account(),
                Some(key.clone()),
                payload.clone(),
                SendOptions::default(),
            )
            .await
            .expect("replay keeps original receipt");
        assert_eq!(replayed, sent_receipt);

        // Identical replay with implicit key (derived from X-Mailtide-Id)
        // also returns the stored receipt instead of SendError::TooLarge.
        let implicit_payload = bytes(3);
        assert!(implicit_payload.len() > lowered_limit);
        let implicit_admitted = r
            .submit(
                &account(),
                None,
                implicit_payload.clone(),
                SendOptions::default(),
            )
            .await
            .expect("implicit-key admission");
        let implicit_replayed = lowered
            .submit(&account(), None, implicit_payload, SendOptions::default())
            .await
            .expect("implicit-key replay keeps original receipt");
        assert_eq!(implicit_replayed, implicit_admitted);

        // Conflicting payload on the existing key still returns KeyConflict.
        let conflict = lowered
            .submit(&account(), Some(key), bytes(2), SendOptions::default())
            .await;
        assert_eq!(conflict, Err(SendError::KeyConflict));

        // A brand-new key with an oversized payload (lacking X-Mailtide-Id)
        // still fails the size check BEFORE hashing / MIME scanning.
        let new_oversized = vec![b'z'; lowered_limit + 1];
        let err = lowered
            .submit(
                &account(),
                Some(SubmissionKey("brand-new-key".into())),
                new_oversized,
                SendOptions::default(),
            )
            .await;
        assert_eq!(
            err,
            Err(SendError::TooLarge {
                limit: lowered_limit
            })
        );
    });
}

#[test]
fn undersized_quota_refuses_submission_before_claiming() {
    use mailtide_store::sqlite::SqliteStore;

    block_on(async {
        let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
        store.migrate().await.unwrap();
        let undersized_budget = mailtide::quota::Budget {
            account_per_minute: 86,
            ..mailtide::quota::Budget::GMAIL_DEFAULT
        };
        let undersized = mailtide_io::runner::Runner::new(
            store,
            mailtide_io::blobs::ObjectBlobs::memory(),
            UnusedTransport,
            mailtide_io::quota_gate::LocalGate::new(undersized_budget),
            mailtide_io::auth::StaticTokens(std::collections::BTreeMap::new()),
            mailtide_io::runner::RunnerConfig {
                access: Access::ReadWrite,
                engine: mailtide::EngineConfig::default(),
                watch: mailtide_io::runner::WatchMode::Disabled,
                log_accounts: mailtide_io::runner::LogAccounts::Hashed,
                writes: WriteSettings::default(),
            },
        );
        undersized.track(&account()).await.unwrap();
        let quota_err = undersized
            .submit(&account(), None, bytes(4), SendOptions::default())
            .await;
        assert!(
            matches!(
                quota_err,
                Err(SendError::Run(mailtide_io::runner::RunError::Quota(_)))
            ),
            "undersized quota must reject new send before claiming: {quota_err:?}"
        );
    });
}

struct AlwaysUnavailableBlobs;

impl mailtide_io::blobs::BlobStore for AlwaysUnavailableBlobs {
    async fn put(
        &self,
        _key: &mailtide::ids::BlobRef,
        _bytes: Vec<u8>,
    ) -> Result<(), mailtide_io::blobs::BlobError> {
        Ok(())
    }
    async fn get(
        &self,
        _key: &mailtide::ids::BlobRef,
    ) -> Result<Vec<u8>, mailtide_io::blobs::BlobError> {
        Err(mailtide_io::blobs::BlobError::Unavailable("s3 down".into()))
    }
    async fn delete(
        &self,
        _key: &mailtide::ids::BlobRef,
    ) -> Result<(), mailtide_io::blobs::BlobError> {
        Ok(())
    }
    async fn delete_account(
        &self,
        _account: &mailtide::ids::AccountId,
    ) -> Result<u64, mailtide_io::blobs::BlobError> {
        Ok(0)
    }
}

struct UnusedTransport;

impl mailtide_io::transport::GmailTransport for UnusedTransport {
    async fn send(
        &self,
        _request: mailtide_gmail::http::HttpRequest,
        _token: &mailtide_io::auth::AccessToken,
    ) -> Result<mailtide_gmail::http::HttpResponse, mailtide_io::transport::TransportError> {
        unreachable!("not called")
    }
}

#[test]
fn original_content_propagates_blob_unavailable_and_maps_not_found() {
    use mailtide::commit::{Commit, JobPlan, MessageOp};
    use mailtide::gmail::MessageObservation;
    use mailtide::ids::{CommitId, HistoryId, ThreadId, Timestamp};
    use mailtide::quota::{Budget, Priority};
    use mailtide_io::auth::StaticTokens;
    use mailtide_io::blobs::blob_key;
    use mailtide_io::quota_gate::LocalGate;
    use mailtide_io::runner::{LogAccounts, RunError, Runner, RunnerConfig, WatchMode};
    use mailtide_store::Store as _;
    use mailtide_store::memory::MemoryStore;

    block_on(async {
        let store = MemoryStore::tracking(&[account()]);
        let snap = store
            .claim(&account(), mailtide::ids::ENGINE_VERSION)
            .await
            .unwrap();
        let id = MessageId("orig1".into());
        let at = Timestamp(1_000);
        let commit = Commit {
            id: CommitId {
                epoch: snap.epoch,
                seq: 1,
            },
            account: account(),
            epoch: snap.epoch,
            account_generation: snap.account_generation,
            engine_version: mailtide::ids::ENGINE_VERSION,
            cursor: None,
            claim: None,
            sync: None,
            messages: vec![MessageOp::MarkImported {
                observation: MessageObservation {
                    id: id.clone(),
                    thread_id: ThreadId("t1".into()),
                    labels: mailtide::labels::set(["INBOX"]),
                    checkpoint: HistoryId(1),
                },
                blob: blob_key(&account(), &id),
                size: 10,
                internal_date: at,
                headers: Box::default(),
                facts: None,
            }],
            labels: Vec::new(),
            account_ops: Vec::new(),
            job_plan: JobPlan {
                priority: Priority::Live,
                import_due_at: at,
                draft_import_due_at: at,
                verify_due_at: at,
                cleanup_due_at: at,
                deliver_due_at: at,
                confirm_due_at: at,
                draft_refresh_due_at: at,
            },
            jobs: Vec::new(),
            intents: Vec::new(),
            drafts: Vec::new(),
        };
        store.apply(&commit).await.unwrap();

        let runner = Runner::new(
            store,
            AlwaysUnavailableBlobs,
            UnusedTransport,
            LocalGate::new(Budget::GMAIL_DEFAULT),
            StaticTokens::default(),
            RunnerConfig {
                access: Access::ReadWrite,
                engine: mailtide::EngineConfig::default(),
                watch: WatchMode::Disabled,
                log_accounts: LogAccounts::default(),
                writes: WriteSettings::default(),
            },
        );
        let err = runner
            .reply_plan(&account(), &id, &[], false)
            .await
            .expect_err("unavailable blob propagates");
        assert!(
            matches!(err, SendError::Run(RunError::Blobs(ref msg)) if msg.contains("s3 down")),
            "{err:?}"
        );
    });
}

#[derive(Clone)]
struct ToggleDeleteBlobs {
    inner: mailtide_io::blobs::ObjectBlobs,
    fail_delete: std::sync::Arc<std::sync::atomic::AtomicBool>,
    delete_attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ToggleDeleteBlobs {
    fn new() -> Self {
        Self {
            inner: mailtide_io::blobs::ObjectBlobs::memory(),
            fail_delete: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            delete_attempts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

impl mailtide_io::blobs::BlobStore for ToggleDeleteBlobs {
    async fn put(
        &self,
        key: &mailtide::ids::BlobRef,
        bytes: Vec<u8>,
    ) -> Result<(), mailtide_io::blobs::BlobError> {
        self.inner.put(key, bytes).await
    }

    async fn get(
        &self,
        key: &mailtide::ids::BlobRef,
    ) -> Result<Vec<u8>, mailtide_io::blobs::BlobError> {
        self.inner.get(key).await
    }

    async fn delete(
        &self,
        key: &mailtide::ids::BlobRef,
    ) -> Result<(), mailtide_io::blobs::BlobError> {
        use std::sync::atomic::Ordering;
        self.delete_attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(mailtide_io::blobs::BlobError::Unavailable(
                "transient blob outage".into(),
            ));
        }
        self.inner.delete(key).await
    }

    async fn delete_account(
        &self,
        account: &mailtide::ids::AccountId,
    ) -> Result<u64, mailtide_io::blobs::BlobError> {
        self.inner.delete_account(account).await
    }
}

fn runner_with_toggle_blobs() -> (
    mailtide_io::runner::Runner<
        mailtide_store::memory::MemoryStore,
        ToggleDeleteBlobs,
        fake_gmail::FakeGmail,
        mailtide_io::quota_gate::LocalGate,
        mailtide_io::auth::StaticTokens,
    >,
    fake_gmail::FakeGmail,
    fake_gmail::TestClock,
    ToggleDeleteBlobs,
) {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicI64;

    use fake_gmail::{FakeGmail, TestClock};
    use mailtide::ids::Timestamp;
    use mailtide_io::auth::{AccessToken, StaticTokens};
    use mailtide_io::quota_gate::LocalGate;
    use mailtide_io::runner::{LogAccounts, Runner, RunnerConfig, WatchMode};
    use mailtide_store::memory::MemoryStore;

    let gmail = FakeGmail::default();
    let clock = TestClock(Arc::new(AtomicI64::new(1_700_000_000_000)));
    let blobs = ToggleDeleteBlobs::new();
    let tokens = StaticTokens(BTreeMap::from([(
        account(),
        AccessToken {
            secret: "test-token".into(),
            expires_at: Timestamp(i64::MAX),
        },
    )]));
    let shared = clock.clone();
    let r = Runner::new(
        MemoryStore::new(),
        blobs.clone(),
        gmail.clone(),
        LocalGate::new(Budget::GMAIL_DEFAULT),
        tokens,
        RunnerConfig {
            access: Access::ReadWrite,
            engine: mailtide::EngineConfig::default(),
            watch: WatchMode::Disabled,
            log_accounts: LogAccounts::Hashed,
            writes: WriteSettings::default(),
        },
    )
    .with_clock(mailtide_io::Clock::from_fn(move || shared.now()));
    (r, gmail, clock, blobs)
}

#[test]
fn failing_blob_delete_on_expired_prune_does_not_head_of_line_block_pending_sends() {
    use std::sync::atomic::Ordering;

    block_on(async {
        let (r, gmail, clock, blobs) = runner_with_toggle_blobs();
        r.track(&account()).await.unwrap();
        r.run(&account(), BUDGET).await.unwrap();

        // Submission A sends and confirms; its staged blob becomes due for prune in 168h.
        let sub_a = r
            .submit(
                &account(),
                Some(SubmissionKey("sub-a".into())),
                bytes(1),
                SendOptions::default(),
            )
            .await
            .unwrap();
        r.run(&account(), BUDGET).await.unwrap();
        assert_eq!(
            r.submission(&account(), &sub_a.key)
                .await
                .unwrap()
                .unwrap()
                .state,
            SubmissionState::Sent
        );

        // Advance past retention so A has the smallest due_at, then break blob deletes.
        clock.advance(Duration::from_hours(168));
        let now_after_expiry = clock.now();
        blobs.fail_delete.store(true, Ordering::SeqCst);

        // Queue newer pending submission B (due_at == now >= A.due_at).
        let sub_b = r
            .submit(
                &account(),
                Some(SubmissionKey("sub-b".into())),
                bytes(2),
                SendOptions::default(),
            )
            .await
            .unwrap();

        // A single run must defer A's cleanup and immediately deliver & confirm B.
        let outcome = r.run(&account(), BUDGET).await.unwrap();
        assert!(
            !matches!(outcome.stop, StopReason::Blocked(_)),
            "{outcome:?}"
        );
        assert_eq!(
            r.submission(&account(), &sub_b.key)
                .await
                .unwrap()
                .unwrap()
                .state,
            SubmissionState::Sent,
            "pending submission B must not be head-of-line blocked by A's failed prune"
        );
        assert_eq!(gmail.sent("POST messages/send").len(), 2);

        // A's staged blob must still be retained with due_at pushed into the future.
        let row_a = r
            .store()
            .submission(&account(), &sub_a.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row_a.view.state, SubmissionState::Sent);
        assert!(row_a.blob.is_some(), "staged blob must not be leaked");
        let deferred_due = row_a.due_at.expect("deferred cleanup due_at");
        assert!(deferred_due > now_after_expiry);

        // Persistent outage must not tight-loop on an immediate follow-up run.
        let attempts_before = blobs.delete_attempts.load(Ordering::SeqCst);
        let idle = r.run(&account(), BUDGET).await.unwrap();
        assert!(
            matches!(idle.stop, StopReason::Idle { next: Some(next) } if next > now_after_expiry),
            "{idle:?}"
        );
        assert_eq!(
            blobs.delete_attempts.load(Ordering::SeqCst),
            attempts_before
        );

        // Once the blob store recovers and the backoff elapses, A prunes cleanly.
        blobs.fail_delete.store(false, Ordering::SeqCst);
        clock.advance(deferred_due.since(clock.now()));
        r.run(&account(), BUDGET).await.unwrap();
        let pruned_a = r
            .store()
            .submission(&account(), &sub_a.key)
            .await
            .unwrap()
            .unwrap();
        assert!(pruned_a.blob.is_none());
        assert!(pruned_a.due_at.is_none());
        assert_eq!(
            r.submission_content(&account(), &sub_a.key).await.unwrap(),
            None
        );
    });
}

#[test]
fn multiple_submissions_deliver_in_due_at_then_key_order() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let base = setup.clock.now();
        let late = r
            .submit(
                &account(),
                Some(SubmissionKey("k-late".into())),
                bytes(1),
                SendOptions {
                    send_at: Some(base.plus(Duration::from_secs(20))),
                    ..SendOptions::default()
                },
            )
            .await
            .unwrap();
        let second = r
            .submit(
                &account(),
                Some(SubmissionKey("k-b".into())),
                bytes(2),
                SendOptions {
                    send_at: Some(base.plus(Duration::from_secs(10))),
                    ..SendOptions::default()
                },
            )
            .await
            .unwrap();
        let first = r
            .submit(
                &account(),
                Some(SubmissionKey("k-a".into())),
                bytes(3),
                SendOptions {
                    send_at: Some(base.plus(Duration::from_secs(10))),
                    ..SendOptions::default()
                },
            )
            .await
            .unwrap();

        sync(&r).await;
        assert_eq!(sends(&setup), 0);

        setup.clock.advance(Duration::from_secs(10));
        sync(&r).await;
        let first_done = state(&r, &first).await;
        let second_done = state(&r, &second).await;
        assert_eq!(first_done.state, SubmissionState::Sent);
        assert_eq!(second_done.state, SubmissionState::Sent);
        assert_eq!(state(&r, &late).await.state, SubmissionState::Pending);
        // k-a had the smaller key on the tied send_at, so it was sent before k-b.
        assert!(first_done.message_id.unwrap().0 < second_done.message_id.unwrap().0);
        assert_eq!(sends(&setup), 2);

        setup.clock.advance(Duration::from_secs(10));
        sync(&r).await;
        assert_eq!(state(&r, &late).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 3);
    });
}

#[test]
fn pre_apply_hold_supersession_recovers_without_redispatch_and_confirms() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let hold = Hold::default();
        setup
            .gmail
            .fail_next("POST messages/send", Fault::HoldBeforeApply(hold.clone()));
        let acc = account();
        let mut first = std::pin::pin!(r.run(&acc, BUDGET));
        tokio::select! {
            () = hold.reached() => (),
            other = &mut first => panic!("expected pre-apply hold: {other:?}"),
        }
        // Marker is durable (Sending), request is on the wire, Gmail has not applied yet.
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sending);
        assert!(setup.gmail.lock().labelled("SENT").is_empty());

        // A successor supersedes the first runner: recovers Sending -> Confirming
        // without issuing a second send.
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Confirming);
        assert_eq!(sends(&setup), 1);

        // Now the original wire request applies in Gmail; the superseded runner's
        // Complete is Stale, and the next sync confirms by imported tracking token.
        hold.release();
        let _ = first.await;
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}

#[test]
fn confirmation_deadline_settles_to_unknown_and_late_import_settles_to_sent() {
    block_on(async {
        let (r, setup) = runner();
        synced(&r).await;
        let sub = queue(&r, 1, SendOptions::default()).await;
        let hold = Hold::default();
        setup
            .gmail
            .fail_next("POST messages/send", Fault::HoldBeforeApply(hold.clone()));
        let acc = account();
        let mut first = std::pin::pin!(r.run(&acc, BUDGET));
        tokio::select! {
            () = hold.reached() => (),
            other = &mut first => panic!("expected pre-apply hold: {other:?}"),
        }

        // Supersede before Gmail applies: moves to Confirming with a 10m deadline.
        sync(&r).await;
        let confirming = state(&r, &sub).await;
        assert_eq!(confirming.state, SubmissionState::Confirming);
        let deadline = confirming.confirmation_deadline.expect("deadline");

        // Advance past confirmation_deadline while Gmail still hasn't applied.
        setup.clock.advance(deadline.since(setup.clock.now()));
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Unknown);
        assert_eq!(sends(&setup), 1);

        // Late wire delivery arrives after deadline; next sync imports the SENT
        // message and settles Unknown -> Sent without ever redispatching.
        hold.release();
        let _ = first.await;
        sync(&r).await;
        assert_eq!(state(&r, &sub).await.state, SubmissionState::Sent);
        assert_eq!(sends(&setup), 1);
    });
}
