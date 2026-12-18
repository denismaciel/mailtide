//! Deterministic generic synthetic corpus generator and `.eml` folder importer.

use std::collections::BTreeMap;
use std::path::Path;

use mailtide_mime::{Address, Attachment, ComposeOptions, MessageId, OutgoingMessage, Purpose};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::state::{AccountState, DerivedMeta, derive_metadata, now_ms};

/// Parameters for generating a deterministic synthetic mailbox corpus.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedSpec {
    /// Number of threads to generate.
    #[serde(default = "default_threads")]
    pub threads: usize,
    /// Deterministic PRNG seed.
    #[serde(default = "default_seed")]
    pub seed: u64,
    /// Maximum messages per thread (actual depth varies 1..=max).
    #[serde(default = "default_max_depth")]
    pub max_messages_per_thread: usize,
    /// Fraction of messages containing HTML + plain multipart (0.0..=1.0).
    #[serde(default = "default_html_ratio")]
    pub html_ratio: f32,
    /// Fraction of threads containing attachments (0.0..=1.0).
    #[serde(default = "default_attachment_ratio")]
    pub attachment_ratio: f32,
    /// Fraction of threads marked `UNREAD` (0.0..=1.0).
    #[serde(default = "default_unread_ratio")]
    pub unread_ratio: f32,
    /// Fraction of threads marked `STARRED` (0.0..=1.0).
    #[serde(default = "default_starred_ratio")]
    pub starred_ratio: f32,
    /// Number of drafts to generate (mix of standalone, reply, rich HTML, and BCC).
    #[serde(default = "default_drafts")]
    pub draft_count: usize,
    /// User labels to create and distribute across threads.
    #[serde(default = "default_labels")]
    pub labels: Vec<String>,
    /// Spread timestamps backwards over this many days.
    #[serde(default = "default_span_days")]
    pub span_days: u32,
    /// If true, clear the account before seeding.
    #[serde(default)]
    pub clear_first: bool,
}

fn default_threads() -> usize {
    40
}
fn default_seed() -> u64 {
    42
}
fn default_max_depth() -> usize {
    6
}
fn default_html_ratio() -> f32 {
    0.55
}
fn default_attachment_ratio() -> f32 {
    0.25
}
fn default_unread_ratio() -> f32 {
    0.25
}
fn default_starred_ratio() -> f32 {
    0.15
}
fn default_drafts() -> usize {
    4
}
fn default_span_days() -> u32 {
    45
}
fn default_labels() -> Vec<String> {
    vec![
        "Projects/Alpha".to_owned(),
        "Projects/Beta".to_owned(),
        "Finance/Invoices".to_owned(),
        "Team/Updates".to_owned(),
        "Follow-up".to_owned(),
    ]
}

impl Default for SeedSpec {
    fn default() -> Self {
        Self {
            threads: default_threads(),
            seed: default_seed(),
            max_messages_per_thread: default_max_depth(),
            html_ratio: default_html_ratio(),
            attachment_ratio: default_attachment_ratio(),
            unread_ratio: default_unread_ratio(),
            starred_ratio: default_starred_ratio(),
            draft_count: default_drafts(),
            labels: default_labels(),
            span_days: default_span_days(),
            clear_first: false,
        }
    }
}

/// Summary returned after seeding an account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedResult {
    /// Threads created.
    pub threads_created: usize,
    /// Messages created.
    pub messages_created: usize,
    /// Drafts created.
    pub drafts_created: usize,
    /// Labels ensured.
    pub labels_created: usize,
    /// Final `historyId`.
    pub history_id: u64,
}

/// Simple deterministic xorshift64* PRNG (no extra crate needed).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn usize(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            return 0;
        }
        let bound_u64 = u64::try_from(bound).unwrap_or(u64::MAX);
        usize::try_from(self.next_u64() % bound_u64).unwrap_or(0)
    }

    fn chance(&mut self, ratio: f32) -> bool {
        let clamped = ratio.clamp(0.0, 1.0);
        let bucket = u16::try_from(self.next_u64() % 10_000).unwrap_or(0);
        let draw = f32::from(bucket) / 10_000.0;
        draw < clamped
    }
}

fn random_offset_ms(raw_rand: u64, span_ms: i64) -> i64 {
    let Ok(span) = u64::try_from(span_ms) else {
        return 0;
    };
    if span == 0 {
        return 0;
    }
    i64::try_from(raw_rand % span).unwrap_or(0)
}

const CONTACTS: &[(&str, &str)] = &[
    ("Elena Morales", "elena@northwind.example"),
    ("Marcus Chen", "marcus.chen@acme-labs.example"),
    ("Priya Nair", "priya@solstice.example"),
    ("Jonas Lindqvist", "jonas@fjord-tech.example"),
    ("Hannah Brooks", "hannah@brightleaf.example"),
    ("Devon Patel", "devon@cobalt-works.example"),
    ("Claire Dubois", "claire@atelier-west.example"),
    ("Samir Haddad", "samir@cedar-ops.example"),
    ("Tessa Gallagher", "tessa@harborline.example"),
    ("Kenji Takahashi", "kenji@kumo-systems.example"),
    ("Billing Notices", "billing@cloud-vendor.example"),
    ("Weekly Digest", "digest@engineering-news.example"),
];

const SUBJECTS: &[&str] = &[
    "Q4 roadmap milestone review",
    "Updated invoice #4821 for October services",
    "Architecture notes for the sync pipeline",
    "Schedule check-in for next Tuesday",
    "Design critique: navigation & keyboard shortcuts",
    "Action needed: confirm shipping details",
    "Follow-up on performance benchmarks",
    "Draft contract redlines attached",
    "Quarterly budget reconciliation",
    "Release checklist and rollout window",
    "Customer feedback summary from beta cohort",
    "Onboarding guide updates for new team members",
];

const PARAGRAPHS: &[&str] = &[
    "Thanks for sending over the latest numbers. I reviewed the summary and left a few notes inline so we can finalize before Friday.",
    "Could you double-check section 3? The timeline looks realistic, though we may want an extra buffer day around the migration step.",
    "Attached is the revised document with the adjustments we discussed yesterday. Let me know if anything else needs attention.",
    "Quick heads up: we noticed a small spike in latency during peak hours and pushed a configuration tweak that brought p95 back down.",
    "Looks great on my end! Once everyone signs off, we can move forward with the rollout plan.",
    "Adding a couple of teammates on CC so they have visibility into the updated deliverables and milestones.",
];

const LABEL_COLORS: &[(&str, &str)] = &[
    ("#ffffff", "#4a86e8"),
    ("#ffffff", "#16a766"),
    ("#000000", "#fad165"),
    ("#ffffff", "#fb4c2f"),
    ("#ffffff", "#a479e2"),
];

/// Minimal valid 1x1 PNG image for inline CID / image attachments.
const TINY_PNG: &[u8] = &[
    0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
    0xDE, 0x00, 0x00, 0x00, 0x0C, 0x49, 0x44, 0x41, 0x54, 0x08, 0xD7, 0x63, 0xF8, 0xCF, 0xC0, 0x00,
    0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xDD, 0x8D, 0xB0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4E,
    0x44, 0xAE, 0x42, 0x60, 0x82,
];

/// Minimal valid PDF document for realistic PDF attachment previews/downloads.
fn sample_pdf(title: &str) -> Vec<u8> {
    format!(
        "%PDF-1.4\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n\
         2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n\
         3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R >> endobj\n\
         4 0 obj << /Length 44 >> stream\nBT /F1 12 Tf 72 720 Td ({title}) Tj ET\nendstream endobj\n\
         trailer << /Root 1 0 R >>\n%%EOF\n"
    )
    .into_bytes()
}

struct PreparedSeedMessage {
    labels: Vec<String>,
    label_idx: Option<usize>,
    raw: Vec<u8>,
    derived: DerivedMeta,
}

struct PreparedSeedThread {
    messages: Vec<PreparedSeedMessage>,
}

struct PreparedSeedDraft {
    raw: Vec<u8>,
    thread_index: Option<usize>,
}

/// CPU-heavy synthetic corpus generated off-lock before applying to an [`AccountState`].
pub(crate) struct PreparedSeed {
    clear_first: bool,
    labels: Vec<String>,
    threads: Vec<PreparedSeedThread>,
    drafts: Vec<PreparedSeedDraft>,
}

struct ThreadSummary {
    thread_index: usize,
    sender_email: String,
    subject: String,
    rfc822_message_id: String,
}

#[allow(clippy::too_many_arguments)]
fn build_thread_messages(
    account_email: &str,
    spec: &SeedSpec,
    rng: &mut Rng,
    t_idx: usize,
    base_now: i64,
    span_ms: i64,
    max_depth: usize,
    recent_threads: &mut Vec<ThreadSummary>,
) -> PreparedSeedThread {
    let (sender_name, sender_email) = CONTACTS[rng.usize(CONTACTS.len())];
    let base_subject = SUBJECTS[t_idx % SUBJECTS.len()];
    let subject = if t_idx >= SUBJECTS.len() {
        format!("{base_subject} ({})", t_idx + 1)
    } else {
        base_subject.to_owned()
    };
    let depth = 1 + rng.usize(max_depth);
    let thread_start = base_now - random_offset_ms(rng.next_u64(), span_ms);
    let is_unread = rng.chance(spec.unread_ratio);
    let is_starred = rng.chance(spec.starred_ratio);
    let is_archived = rng.chance(0.18);
    let is_trash = !is_archived && rng.chance(0.03);
    let is_spam = !is_archived && !is_trash && rng.chance(0.02);
    let thread_label_idx = if !spec.labels.is_empty() && rng.chance(0.45) {
        Some(rng.usize(spec.labels.len()))
    } else {
        None
    };
    let thread_has_att = rng.chance(spec.attachment_ratio);

    let mut refs: Vec<MessageId> = Vec::new();
    let mut prev_body = String::new();
    let mut messages = Vec::with_capacity(depth);

    for m_idx in 0..depth {
        let msg_offset = i64::try_from(m_idx).unwrap_or(0).saturating_mul(3_600_000);
        let msg_time = thread_start.saturating_add(msg_offset).min(base_now - 1000);
        let from_self = m_idx % 2 == 1;
        let raw = compose_seed_message(
            account_email,
            sender_name,
            sender_email,
            &subject,
            spec,
            rng,
            t_idx,
            m_idx,
            msg_time,
            from_self,
            thread_has_att,
            &mut refs,
            &mut prev_body,
        );

        let mut labels = Vec::new();
        if from_self {
            labels.push("SENT".to_owned());
        } else if is_trash {
            labels.push("TRASH".to_owned());
        } else if is_spam {
            labels.push("SPAM".to_owned());
        } else if !is_archived {
            labels.push("INBOX".to_owned());
        }
        if is_unread && m_idx + 1 == depth && !from_self {
            labels.push("UNREAD".to_owned());
        }
        if is_starred && m_idx + 1 == depth {
            labels.push("STARRED".to_owned());
        }

        let derived = derive_metadata(&raw, Some(msg_time));
        if m_idx + 1 == depth && recent_threads.len() < 16 {
            recent_threads.push(ThreadSummary {
                thread_index: t_idx,
                sender_email: sender_email.to_owned(),
                subject: subject.clone(),
                rfc822_message_id: derived.rfc822_message_id.clone(),
            });
        }
        messages.push(PreparedSeedMessage {
            labels,
            label_idx: thread_label_idx,
            raw,
            derived,
        });
    }

    PreparedSeedThread { messages }
}

#[allow(clippy::too_many_arguments)]
fn compose_seed_message(
    account_email: &str,
    sender_name: &str,
    sender_email: &str,
    subject: &str,
    spec: &SeedSpec,
    rng: &mut Rng,
    t_idx: usize,
    m_idx: usize,
    msg_time: i64,
    from_self: bool,
    thread_has_att: bool,
    refs: &mut Vec<MessageId>,
    prev_body: &mut String,
) -> Vec<u8> {
    let from_addr = if from_self {
        Address {
            name: Some("Account Owner".to_owned()),
            email: account_email.to_owned(),
        }
    } else {
        Address {
            name: Some(sender_name.to_owned()),
            email: sender_email.to_owned(),
        }
    };
    let to_addr = if from_self {
        Address {
            name: Some(sender_name.to_owned()),
            email: sender_email.to_owned(),
        }
    } else {
        Address {
            name: None,
            email: account_email.to_owned(),
        }
    };

    let mut outgoing = OutgoingMessage::new(from_addr, msg_time.div_euclid(1000));
    outgoing.to.push(to_addr);
    if rng.chance(0.2) {
        let (cc_name, cc_email) = CONTACTS[rng.usize(CONTACTS.len())];
        if cc_email != sender_email && cc_email != account_email {
            outgoing.cc.push(Address {
                name: Some(cc_name.to_owned()),
                email: cc_email.to_owned(),
            });
        }
    }
    outgoing.subject = Some(if m_idx == 0 {
        subject.to_owned()
    } else {
        format!("Re: {subject}")
    });
    let msg_rfc_id = format!("<seed-{}-{t_idx}-{m_idx}@mail.example>", spec.seed);
    if let Ok(parsed_id) = MessageId::parse(&msg_rfc_id) {
        outgoing.message_id = Some(parsed_id.clone());
        if let Some(last) = refs.last() {
            outgoing.in_reply_to = Some(last.clone());
            outgoing.references.clone_from(refs);
        }
        refs.push(parsed_id);
    }

    let p1 = PARAGRAPHS[rng.usize(PARAGRAPHS.len())];
    let p2 = PARAGRAPHS[rng.usize(PARAGRAPHS.len())];
    let body_text = if prev_body.is_empty() {
        format!("Hi,\n\n{p1}\n\n{p2}\n\nBest,\n{sender_name}")
    } else {
        format!(
            "Thanks,\n\n{p1}\n\n> {}",
            prev_body.lines().take(3).collect::<Vec<_>>().join("\n> ")
        )
    };
    p1.clone_into(prev_body);
    outgoing.text = Some(body_text.clone());

    attach_seed_media(
        &mut outgoing,
        spec,
        rng,
        p1,
        p2,
        t_idx,
        m_idx,
        thread_has_att,
    );

    mailtide_mime::compose(
        &outgoing,
        &ComposeOptions {
            purpose: Purpose::Draft,
            max_bytes: None,
        },
    )
    .map_or_else(
        |_| {
            format!("From: {sender_email}\r\nSubject: {subject}\r\n\r\n{body_text}\r\n")
                .into_bytes()
        },
        |c| c.raw,
    )
}

#[allow(clippy::too_many_arguments)]
fn attach_seed_media(
    outgoing: &mut OutgoingMessage,
    spec: &SeedSpec,
    rng: &mut Rng,
    p1: &str,
    p2: &str,
    t_idx: usize,
    m_idx: usize,
    thread_has_att: bool,
) {
    if rng.chance(spec.html_ratio) {
        let include_cid = thread_has_att && m_idx == 0 && rng.chance(0.35);
        let img_tag = if include_cid {
            outgoing.inline.push(Attachment {
                filename: Some("logo.png".to_owned()),
                content_type: "image/png".to_owned(),
                content_id: Some("inline-logo@example".to_owned()),
                bytes: TINY_PNG.to_vec(),
            });
            r#"<p><img src="cid:inline-logo@example" alt="logo" width="16" height="16"/></p>"#
        } else {
            ""
        };
        outgoing.html = Some(format!(
            "<div style=\"font-family:sans-serif\"><p>{p1}</p><p>{p2}</p>{img_tag}</div>"
        ));
    }

    if thread_has_att && m_idx == 0 {
        if t_idx.is_multiple_of(2) {
            outgoing.attachments.push(Attachment {
                filename: Some(format!("document-{}.pdf", t_idx + 1)),
                content_type: "application/pdf".to_owned(),
                content_id: None,
                bytes: sample_pdf(&format!("Document {}", t_idx + 1)),
            });
        } else {
            outgoing.attachments.push(Attachment {
                filename: Some(format!("report-{}.csv", t_idx + 1)),
                content_type: "text/csv".to_owned(),
                content_id: None,
                bytes: format!(
                    "item,amount,status\nalpha,{},ok\nbeta,{},pending\n",
                    (t_idx + 1) * 100,
                    (t_idx + 1) * 45
                )
                .into_bytes(),
            });
        }
    }
}

fn build_seed_drafts(
    account_email: &str,
    draft_count: usize,
    recent_threads: &[ThreadSummary],
) -> Vec<PreparedSeedDraft> {
    let mut drafts = Vec::with_capacity(draft_count);
    for d_idx in 0..draft_count {
        let mut outgoing = OutgoingMessage::new(
            Address {
                name: Some("Account Owner".to_owned()),
                email: account_email.to_owned(),
            },
            now_ms().div_euclid(1000),
        );
        let thread_index = if let Some(recent) = recent_threads.get(d_idx) {
            outgoing.to.push(Address {
                name: None,
                email: recent.sender_email.clone(),
            });
            outgoing.subject = Some(format!("Re: {}", recent.subject));
            if let Ok(parsed) = MessageId::parse(&recent.rfc822_message_id) {
                outgoing.in_reply_to = Some(parsed.clone());
                outgoing.references.push(parsed);
            }
            Some(recent.thread_index)
        } else {
            let (_, recipient) = CONTACTS[d_idx % CONTACTS.len()];
            outgoing.to.push(Address {
                name: None,
                email: recipient.to_owned(),
            });
            outgoing.subject = Some(format!("Draft note #{}", d_idx + 1));
            None
        };
        if d_idx % 3 == 1 {
            outgoing.text = Some("Draft reply with formatting.".to_owned());
            outgoing.html = Some(
                "<p><strong>Draft reply</strong> with <em>rich formatting</em>.</p>".to_owned(),
            );
        } else if d_idx % 3 == 2 {
            outgoing.bcc.push(Address {
                name: None,
                email: "archive@example.org".to_owned(),
            });
            outgoing.text = Some("Draft reply with BCC recipient.".to_owned());
        } else {
            outgoing.text = Some("Work-in-progress reply draft.".to_owned());
        }
        if let Ok(composed) = mailtide_mime::compose(
            &outgoing,
            &ComposeOptions {
                purpose: Purpose::Draft,
                max_bytes: None,
            },
        ) {
            drafts.push(PreparedSeedDraft {
                raw: composed.raw,
                thread_index,
            });
        }
    }
    drafts
}

/// Generate all MIME bytes and metadata off-lock (suitable for `tokio::task::spawn_blocking`).
pub(crate) fn prepare_seed(account_email: &str, spec: &SeedSpec) -> PreparedSeed {
    let mut rng = Rng::new(spec.seed);
    let base_now = now_ms();
    let span_ms = i64::from(spec.span_days.max(1)) * 86_400_000;
    let max_depth = spec.max_messages_per_thread.max(1);
    let mut recent_threads = Vec::new();
    let mut threads = Vec::with_capacity(spec.threads);

    for t_idx in 0..spec.threads {
        threads.push(build_thread_messages(
            account_email,
            spec,
            &mut rng,
            t_idx,
            base_now,
            span_ms,
            max_depth,
            &mut recent_threads,
        ));
    }

    let drafts = build_seed_drafts(account_email, spec.draft_count, &recent_threads);

    PreparedSeed {
        clear_first: spec.clear_first,
        labels: spec.labels.clone(),
        threads,
        drafts,
    }
}

/// Apply a pre-generated [`PreparedSeed`] into `account` quickly under the state lock.
pub(crate) fn apply_prepared_seed(
    account: &mut AccountState,
    prepared: PreparedSeed,
) -> SeedResult {
    if prepared.clear_first {
        let email = account.email.clone();
        *account = AccountState::new(email);
    }

    let mut user_label_ids = Vec::with_capacity(prepared.labels.len());
    for (idx, name) in prepared.labels.iter().enumerate() {
        let (fg, bg) = LABEL_COLORS[idx % LABEL_COLORS.len()];
        let lid = account.ensure_label(
            name,
            Some(json!({ "textColor": fg, "backgroundColor": bg })),
        );
        user_label_ids.push(lid);
    }

    let threads_created = prepared.threads.len();
    let mut messages_created = 0_usize;
    let mut thread_ids: Vec<Option<String>> = vec![None; threads_created];

    for (t_idx, thread) in prepared.threads.into_iter().enumerate() {
        let mut thread_id: Option<String> = None;
        for mut msg in thread.messages {
            if let Some(lid) = msg.label_idx.and_then(|i| user_label_ids.get(i)) {
                msg.labels.push(lid.clone());
            }
            let (stored, _) = account.add_prepared_message(
                None,
                thread_id.clone(),
                msg.labels,
                msg.raw,
                msg.derived,
            );
            if thread_id.is_none() {
                thread_id = Some(stored.thread_id);
            }
            messages_created += 1;
        }
        thread_ids[t_idx] = thread_id;
    }

    let mut drafts_created = 0_usize;
    for draft in prepared.drafts {
        let thread = draft
            .thread_index
            .and_then(|i| thread_ids.get(i).and_then(Clone::clone));
        account.create_draft(&draft.raw, thread, true);
        drafts_created += 1;
    }

    SeedResult {
        threads_created,
        messages_created,
        drafts_created,
        labels_created: user_label_ids.len(),
        history_id: account.history_id,
    }
}

/// Populate `account` with deterministic realistic threads, messages, labels, and drafts.
pub fn populate(account: &mut AccountState, spec: &SeedSpec) -> SeedResult {
    let prepared = prepare_seed(&account.email, spec);
    apply_prepared_seed(account, prepared)
}

/// Summary returned after importing `.eml` files from a directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportEmlResult {
    /// Files successfully imported.
    pub imported: usize,
    /// Files skipped (unreadable or non-`.eml`).
    pub skipped: usize,
    /// Final `historyId`.
    pub history_id: u64,
}

struct PreparedEmlMessage {
    raw: Vec<u8>,
    derived: DerivedMeta,
    in_reply_to: Option<String>,
    references: Vec<String>,
    norm_subject: Option<String>,
}

/// Pre-read and pre-parsed `.eml` directory import (suitable for `tokio::task::spawn_blocking`).
pub(crate) struct PreparedEmlImport {
    messages: Vec<PreparedEmlMessage>,
    skipped: usize,
}

pub(crate) fn prepare_eml_dir(dir: &Path) -> Result<PreparedEmlImport, String> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("cannot read directory: {e}"))?;
    let mut paths = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("eml"))
        {
            paths.push(path);
        }
    }
    paths.sort();

    let mut messages = Vec::with_capacity(paths.len());
    let mut skipped = 0_usize;

    for path in paths {
        let Ok(raw) = std::fs::read(&path) else {
            skipped += 1;
            continue;
        };
        let parsed = mailtide_mime::parse(&raw).ok();
        let header = |name: &str| -> Option<String> {
            parsed.as_ref().and_then(|p| {
                p.headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v.clone())
            })
        };
        let in_reply_to = header("In-Reply-To").map(|s| s.trim().to_owned());
        let references = header("References")
            .map_or_default(|r| r.split_whitespace().map(str::to_owned).collect());
        let norm_subject = header("Subject")
            .map(|s| normalize_subject(&mailtide_mime::decode_header(&s)))
            .filter(|s| !s.is_empty());
        let derived = derive_metadata(&raw, None);

        messages.push(PreparedEmlMessage {
            raw,
            derived,
            in_reply_to,
            references,
            norm_subject,
        });
    }

    Ok(PreparedEmlImport { messages, skipped })
}

pub(crate) fn apply_eml_import(
    account: &mut AccountState,
    prepared: PreparedEmlImport,
    default_labels: &[String],
) -> ImportEmlResult {
    let mut msgid_to_thread: BTreeMap<String, String> = BTreeMap::new();
    let mut subject_to_thread: BTreeMap<String, String> = BTreeMap::new();
    let mut imported = 0_usize;

    let labels = if default_labels.is_empty() {
        vec!["INBOX".to_owned()]
    } else {
        default_labels.to_vec()
    };

    for item in prepared.messages {
        let existing_thread = item
            .in_reply_to
            .as_deref()
            .and_then(|id| msgid_to_thread.get(id).cloned())
            .or_else(|| {
                item.references
                    .iter()
                    .find_map(|id| msgid_to_thread.get(id.as_str()).cloned())
            })
            .or_else(|| {
                item.norm_subject
                    .as_deref()
                    .and_then(|s| subject_to_thread.get(s).cloned())
            });

        let (stored, _) = account.add_prepared_message(
            None,
            existing_thread,
            labels.clone(),
            item.raw,
            item.derived,
        );
        if !stored.rfc822_message_id.is_empty() {
            msgid_to_thread.insert(stored.rfc822_message_id.clone(), stored.thread_id.clone());
        }
        if let Some(subj) = item.norm_subject {
            subject_to_thread.insert(subj, stored.thread_id);
        }
        imported += 1;
    }

    ImportEmlResult {
        imported,
        skipped: prepared.skipped,
        history_id: account.history_id,
    }
}

/// Import all `*.eml` files from `dir` into `account`, grouping threads by `References` /
/// `In-Reply-To` / normalized `Subject`.
pub fn import_eml_dir(
    account: &mut AccountState,
    dir: &Path,
    default_labels: &[String],
) -> Result<ImportEmlResult, String> {
    let prepared = prepare_eml_dir(dir)?;
    Ok(apply_eml_import(account, prepared, default_labels))
}

fn normalize_subject(subject: &str) -> String {
    let mut s = subject.trim().to_ascii_lowercase();
    while let Some(rest) = s
        .strip_prefix("re:")
        .or_else(|| s.strip_prefix("fwd:"))
        .or_else(|| s.strip_prefix("fw:"))
    {
        s = rest.trim().to_owned();
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_offset_ms_handles_i64_min_and_non_positive_span() {
        // Previously `(rng.next_u64() as i64).abs()` overflowed when raw_rand == i64::MIN as u64.
        let i64_min_bits = 1_u64 << 63;
        let span = 86_400_000_i64;
        let offset = random_offset_ms(i64_min_bits, span);
        assert!((0..span).contains(&offset));
        assert_eq!(random_offset_ms(i64_min_bits, 0), 0);
        assert_eq!(random_offset_ms(i64_min_bits, -100), 0);
    }

    #[test]
    fn populate_is_deterministic_and_creates_threads_labels_and_drafts() {
        let spec = SeedSpec {
            threads: 8,
            seed: 99,
            max_messages_per_thread: 3,
            draft_count: 2,
            ..SeedSpec::default()
        };
        let mut a1 = AccountState::new("alice@example.com".to_owned());
        let r1 = populate(&mut a1, &spec);
        assert_eq!(r1.threads_created, 8);
        assert_eq!(r1.drafts_created, 2);
        assert_eq!(r1.labels_created, spec.labels.len());
        assert!(r1.messages_created >= 8);
        assert_eq!(a1.drafts.len(), 2);

        let mut a2 = AccountState::new("alice@example.com".to_owned());
        let r2 = populate(&mut a2, &spec);
        assert_eq!(r1.messages_created, r2.messages_created);
        assert_eq!(r1.history_id, r2.history_id);
    }

    #[test]
    fn import_eml_dir_groups_replies_into_same_thread() {
        let dir =
            std::env::temp_dir().join(format!("mailtide-fake-eml-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");
        std::fs::write(
            dir.join("01.eml"),
            "From: a@example.com\r\nMessage-ID: <m1@example.com>\r\nSubject: Hello\r\n\r\nFirst\r\n",
        )
        .expect("write 1");
        std::fs::write(
            dir.join("02.eml"),
            "From: b@example.com\r\nMessage-ID: <m2@example.com>\r\nIn-Reply-To: <m1@example.com>\r\nSubject: Re: Hello\r\n\r\nSecond\r\n",
        )
        .expect("write 2");
        std::fs::write(dir.join("ignore.txt"), "not an eml").expect("write txt");

        let mut acc = AccountState::new("alice@example.com".to_owned());
        let res = import_eml_dir(&mut acc, &dir, &[]).expect("import");
        assert_eq!(res.imported, 2);
        assert_eq!(res.skipped, 0);
        let threads: std::collections::BTreeSet<&str> = acc
            .messages
            .values()
            .map(|m| m.thread_id.as_str())
            .collect();
        assert_eq!(threads.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
