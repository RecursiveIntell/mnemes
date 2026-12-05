//! Read-only replication status for one fact-create stream.
//!
//! Two owner-local reports (sender side, receiver side) are sampled
//! independently and joined by [`evaluate`]. Nothing here writes, repairs,
//! replays, or signs. The evaluation is conservative: anything not proved is
//! `unknown`, and a running timer, an HTTP 200, or an old ACK never yields
//! `caught_up` on its own.
//!
//! Cursor vocabulary (all "next" values are one past the last item):
//! * `S` — source journal `next_sequence` (contiguous verified prefix).
//! * `R` — receiver applied frontier (`replication_inbox_streams.next_sequence`).
//! * `C` — sender checkpoint (watermark file). `0` is the bootstrap sentinel
//!   and is reported as absent, never as an ordered cursor.
//! * catalog ACK head — evidence only; never a frontier.

use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const SOURCE_REPORT_SCHEMA: &str = "mnemes.replication-source-report.v1";
pub const RECEIVER_REPORT_SCHEMA: &str = "mnemes.replication-receiver-report.v1";
pub const STATUS_SCHEMA: &str = "mnemes.replication-status.v1";
pub const FACT_CREATE_AUDIT_ENDPOINT: &str = "/v1/replication/fact-create/v1";
const OP_FACT_CREATE: &str = "fact.create";
const RECORD_VERIFIED: &str = "verified_v1";
/// Number of most recent digests included in every report.
pub const TAIL_WINDOW: i64 = 8;
const AUDIT_SCAN_LIMIT: i64 = 32;

/// Typed, sanitized rejection classes. The wire response stays generic; these
/// appear only in owner-local audit events and operator reports.
pub const REJECTION_CLASSES: &[&str] = &[
    "not_admitted",
    "key_or_scope_mismatch",
    "revoked",
    "outside_validity_window",
    "epoch_mismatch",
    "fencing_mismatch",
    "invalid_envelope",
    "digest_collision",
    "semantic_gap",
    "semantic_fork",
    "semantic_epoch_conflict",
    "semantic_stale_predecessor",
    "other",
];

/// Classify a `FactCreateRejected` reason. Reasons carry a `class: ` prefix
/// when produced by the owner; anything else is `other`.
pub fn rejection_class(reason: &str) -> &'static str {
    let token = reason.split(':').next().unwrap_or("").trim();
    REJECTION_CLASSES
        .iter()
        .copied()
        .find(|class| *class == token)
        .unwrap_or("other")
}

/// Keep audit detail fields to a conservative alphabet.
fn sanitize_field(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(96)
        .collect()
}

/// Audit `detail` for a rejected fact-create request. Contains no payload,
/// key, credential, or free-form text.
pub fn rejection_audit_detail(
    class: &str,
    sequence: i64,
    stream_epoch: u64,
    store_id: &str,
) -> String {
    format!(
        "fact_create_reject;class={};seq={};epoch={};store={}",
        sanitize_field(class),
        sequence,
        stream_epoch,
        sanitize_field(store_id)
    )
}

fn parse_rejection_detail(detail: &str) -> Option<(String, i64, u64, String)> {
    let mut parts = detail.split(';');
    if parts.next()? != "fact_create_reject" {
        return None;
    }
    let (mut class, mut seq, mut epoch, mut store) = (None, None, None, None);
    for part in parts {
        let (key, value) = part.split_once('=')?;
        match key {
            "class" => class = Some(value.to_string()),
            "seq" => seq = value.parse::<i64>().ok(),
            "epoch" => epoch = value.parse::<u64>().ok(),
            "store" => store = Some(value.to_string()),
            _ => return None,
        }
    }
    let class = class?;
    let class = REJECTION_CLASSES
        .iter()
        .copied()
        .find(|c| *c == class)
        .unwrap_or("other")
        .to_string();
    Some((class, seq?, epoch?, store?))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamScope {
    pub home_device_id: String,
    pub store_id: String,
    pub stream_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestAt {
    pub sequence: i64,
    /// Lowercase hex envelope digest. Intended for operator tooling only;
    /// the evaluated status never prints raw digests.
    pub envelope_digest: String,
}

/// Last sender invocation, written by `mnemes-sync-client` next to its
/// watermark. Contains only allowlisted fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SenderAttempt {
    pub at_unix: i64,
    /// `synced`, `up_to_date`, or `failed`.
    pub outcome: String,
    /// For failures: `http_403`, `http_409`, `http_408`, `http_other`,
    /// `transport`, `ack_invalid`, `local`.
    pub class: Option<String>,
    /// Journal sequence the attempt tried to deliver, when known.
    pub sequence: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceReport {
    pub schema: String,
    pub scope: StreamScope,
    pub sampled_at_unix: i64,
    pub available: bool,
    pub problem: Option<String>,
    pub stream_present: bool,
    /// `S`.
    pub next_sequence: Option<i64>,
    /// `C`; `None` when absent or the bootstrap sentinel `0`.
    pub checkpoint_next_sequence: Option<i64>,
    /// `identity_mismatch` or `unreadable` when the checkpoint cannot be used.
    pub checkpoint_problem: Option<String>,
    pub last_attempt: Option<SenderAttempt>,
    pub digests: Vec<DigestAt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectionEvidence {
    pub at_unix: i64,
    pub class: String,
    pub sequence: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiverReport {
    pub schema: String,
    pub scope: StreamScope,
    pub sampled_at_unix: i64,
    pub available: bool,
    pub problem: Option<String>,
    /// Applied-frontier row exists in the shard.
    pub stream_present: bool,
    pub stream_epoch: Option<u64>,
    /// `R` (applied and durable in the shard).
    pub next_sequence: Option<i64>,
    /// A non-revoked fact-create admission exists for this exact stream.
    pub provisioned: bool,
    /// Highest accepted catalog ACK head — evidence only, never a frontier.
    pub catalog_ack_head: Option<i64>,
    pub last_rejection: Option<RejectionEvidence>,
    pub digests: Vec<DigestAt>,
}

fn ro_connection(path: &Path) -> Result<Connection, String> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|_| "database_unavailable".to_string())?;
    conn.busy_timeout(Duration::from_millis(2_000))
        .map_err(|_| "database_unavailable".to_string())?;
    conn.execute_batch("PRAGMA query_only=ON;")
        .map_err(|_| "database_unavailable".to_string())?;
    Ok(conn)
}

fn digest_hex(bytes: &[u8]) -> Option<String> {
    (bytes.len() == 32).then(|| bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn window(next: i64, probes: &[i64]) -> Vec<i64> {
    let mut wanted: Vec<i64> = ((next - TAIL_WINDOW).max(1)..next).collect();
    wanted.extend(probes.iter().copied().filter(|p| *p >= 1));
    wanted.sort_unstable();
    wanted.dedup();
    wanted
}

#[derive(Deserialize)]
struct WatermarkFile {
    home_device_id: String,
    store_id: String,
    stream_epoch: u64,
    next_sequence: i64,
}

/// Map a sender error message to an allowlisted class. Never echoes the
/// message: it may contain a response body.
pub fn classify_sender_error(message: &str) -> &'static str {
    if message.contains("HTTP 403") {
        "http_403"
    } else if message.contains("HTTP 409") {
        "http_409"
    } else if message.contains("HTTP 408") {
        "http_408"
    } else if message.contains("HTTP ") {
        "http_other"
    } else if message.starts_with("http:") || message.starts_with("body:") {
        "transport"
    } else if message.starts_with("ack ") || message.contains("ack ") {
        "ack_invalid"
    } else {
        "local"
    }
}

/// Atomically write the last-attempt record (mode 0600). Best effort: callers
/// must not let a failure here change the sender's own outcome.
pub fn write_attempt(path: &Path, attempt: &SenderAttempt) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let tmp = path.with_extension("tmp");
    let json = serde_json::to_string(attempt).map_err(std::io::Error::other)?;
    let mut file = std::fs::File::create(&tmp)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.write_all(json.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)
}

/// Default attempt-file location beside a watermark.
pub fn attempt_path_for(watermark: &Path) -> PathBuf {
    let mut name = watermark
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".attempt.json");
    watermark.with_file_name(name)
}

/// Sender-side report. Opens the semantic-memory journal read-only (the same
/// access pattern the sender uses on every run) and reads the checkpoint and
/// last-attempt files. Never writes.
pub fn source_report(
    db: &Path,
    scope: &StreamScope,
    watermark: &Path,
    attempt: &Path,
    probes: &[i64],
    now_unix: i64,
) -> SourceReport {
    let mut report = SourceReport {
        schema: SOURCE_REPORT_SCHEMA.to_string(),
        scope: scope.clone(),
        sampled_at_unix: now_unix,
        available: false,
        problem: None,
        stream_present: false,
        next_sequence: None,
        checkpoint_next_sequence: None,
        checkpoint_problem: None,
        last_attempt: None,
        digests: Vec::new(),
    };

    // Checkpoint first, so the sample brackets it with the source reads.
    match std::fs::read_to_string(watermark) {
        Ok(text) => match serde_json::from_str::<WatermarkFile>(&text) {
            Ok(w)
                if w.home_device_id == scope.home_device_id
                    && w.store_id == scope.store_id
                    && w.stream_epoch == scope.stream_epoch =>
            {
                report.checkpoint_next_sequence = (w.next_sequence > 0).then_some(w.next_sequence);
            }
            Ok(_) => report.checkpoint_problem = Some("identity_mismatch".into()),
            Err(_) => report.checkpoint_problem = Some("unreadable".into()),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => report.checkpoint_problem = Some("unreadable".into()),
    }
    if let Ok(text) = std::fs::read_to_string(attempt) {
        report.last_attempt = serde_json::from_str::<SenderAttempt>(&text).ok();
    }

    let conn = match ro_connection(db) {
        Ok(c) => c,
        Err(problem) => {
            report.problem = Some(problem);
            return report;
        }
    };
    let epoch = scope.stream_epoch as i64;
    let next: Result<Option<i64>, _> = conn
        .query_row(
            "SELECT next_sequence FROM replication_streams \
             WHERE home_device_id=?1 AND store_id=?2 AND stream_epoch=?3",
            params![scope.home_device_id, scope.store_id, epoch],
            |row| row.get(0),
        )
        .optional();
    let next = match next {
        Ok(v) => v,
        Err(_) => {
            report.problem = Some("journal_schema_unavailable".into());
            return report;
        }
    };
    report.available = true;
    let Some(next) = next else {
        return report; // stream absent: not the same as empty
    };
    report.stream_present = true;

    // Consistency without scanning the journal: the row at S-1 must be a
    // verified fact-create record and the row at S must not exist.
    let row_state = |sequence: i64| -> Result<Option<(String, String, Vec<u8>)>, rusqlite::Error> {
        conn.query_row(
            "SELECT record_state, operation_kind, envelope_digest FROM mutation_journal \
             WHERE home_device_id=?1 AND store_id=?2 AND stream_epoch=?3 AND sequence=?4",
            params![scope.home_device_id, scope.store_id, epoch, sequence],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
    };
    let consistent = (|| -> Result<bool, rusqlite::Error> {
        if row_state(next)?.is_some() {
            return Ok(false);
        }
        if next > 1 {
            match row_state(next - 1)? {
                Some((state, op, _)) if state == RECORD_VERIFIED && op == OP_FACT_CREATE => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    })();
    match consistent {
        Ok(true) => report.next_sequence = Some(next),
        Ok(false) => {
            report.problem = Some("journal_inconsistent".into());
            return report;
        }
        Err(_) => {
            report.problem = Some("journal_schema_unavailable".into());
            return report;
        }
    }
    for sequence in window(next, probes) {
        if sequence >= next {
            continue;
        }
        if let Ok(Some((_, _, digest))) = row_state(sequence) {
            if let Some(hex) = digest_hex(&digest) {
                report.digests.push(DigestAt {
                    sequence,
                    envelope_digest: hex,
                });
            }
        }
    }
    report
}

/// Receiver-side report. Opens the Mnemes control catalog and the device
/// shard read-only. Never writes, never opens an embedder.
pub fn receiver_report(
    data_dir: &Path,
    scope: &StreamScope,
    probes: &[i64],
    now_unix: i64,
) -> ReceiverReport {
    let mut report = ReceiverReport {
        schema: RECEIVER_REPORT_SCHEMA.to_string(),
        scope: scope.clone(),
        sampled_at_unix: now_unix,
        available: false,
        problem: None,
        stream_present: false,
        stream_epoch: None,
        next_sequence: None,
        provisioned: false,
        catalog_ack_head: None,
        last_rejection: None,
        digests: Vec::new(),
    };
    let epoch = scope.stream_epoch as i64;

    // Shard first: it holds the applied frontier (authoritative). A shard
    // database that does not exist yet is a normal state (nothing has ever
    // been applied for this device) and means "no stream on the receiver",
    // not "receiver unavailable". An existing but unreadable one is a problem.
    let shard_db = data_dir
        .join("memory")
        .join("shards")
        .join(&scope.home_device_id)
        .join("memory.db");
    if shard_db.exists() {
        let shard = match ro_connection(&shard_db) {
            Ok(c) => c,
            Err(problem) => {
                report.problem = Some(problem);
                return report;
            }
        };
        let has_stream_table: Result<i64, _> = shard.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='replication_inbox_streams'",
            [],
            |row| row.get(0),
        );
        match has_stream_table {
            Ok(0) => {} // shard predates replication: no stream yet
            Ok(_) => {
                let stream: Result<Option<(i64, i64)>, _> = shard
                    .query_row(
                        "SELECT stream_epoch, next_sequence FROM replication_inbox_streams \
                         WHERE home_device_id=?1 AND store_id=?2",
                        params![scope.home_device_id, scope.store_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional();
                match stream {
                    Ok(Some((stored_epoch, next))) => {
                        report.stream_present = true;
                        report.stream_epoch = u64::try_from(stored_epoch).ok();
                        report.next_sequence = Some(next);
                        if stored_epoch == epoch {
                            for sequence in window(next, probes) {
                                if sequence >= next {
                                    continue;
                                }
                                let digest: Result<Option<Vec<u8>>, _> = shard
                                    .query_row(
                                        "SELECT envelope_digest FROM replication_inbox \
                                         WHERE home_device_id=?1 AND store_id=?2 \
                                           AND stream_epoch=?3 AND sequence=?4",
                                        params![
                                            scope.home_device_id,
                                            scope.store_id,
                                            epoch,
                                            sequence
                                        ],
                                        |row| row.get(0),
                                    )
                                    .optional();
                                if let Ok(Some(bytes)) = digest {
                                    if let Some(hex) = digest_hex(&bytes) {
                                        report.digests.push(DigestAt {
                                            sequence,
                                            envelope_digest: hex,
                                        });
                                    }
                                }
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        report.problem = Some("receiver_schema_unavailable".into());
                        return report;
                    }
                }
            }
            Err(_) => {
                report.problem = Some("receiver_schema_unavailable".into());
                return report;
            }
        }
    }

    // Catalog: provisioning, ACK evidence, last typed rejection.
    let catalog = match ro_connection(&data_dir.join("pooled.db")) {
        Ok(c) => c,
        Err(problem) => {
            report.problem = Some(problem);
            return report;
        }
    };
    let provisioned: Result<i64, _> = catalog.query_row(
        "SELECT COUNT(*) FROM fact_create_admissions \
         WHERE device_id=?1 AND store_id=?2 AND stream_epoch=?3 AND revoked=0",
        params![scope.home_device_id, scope.store_id, epoch],
        |row| row.get(0),
    );
    let ack_head: Result<Option<i64>, _> = catalog.query_row(
        "SELECT MAX(accepted_head) FROM fact_create_acks \
         WHERE home_device_id=?1 AND store_id=?2 AND stream_epoch=?3 AND disposition='accepted'",
        params![scope.home_device_id, scope.store_id, epoch],
        |row| row.get(0),
    );
    match (provisioned, ack_head) {
        (Ok(count), Ok(head)) => {
            report.provisioned = count > 0;
            report.catalog_ack_head = head;
        }
        _ => {
            report.problem = Some("catalog_schema_unavailable".into());
            return report;
        }
    }
    if let Ok(mut stmt) = catalog.prepare(
        "SELECT created_at, detail FROM audit_events \
         WHERE endpoint=?1 AND device_id=?2 AND outcome='denied' \
         ORDER BY created_at DESC LIMIT ?3",
    ) {
        if let Ok(rows) = stmt.query_map(
            params![
                FACT_CREATE_AUDIT_ENDPOINT,
                scope.home_device_id,
                AUDIT_SCAN_LIMIT
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        ) {
            for row in rows.flatten() {
                let Some(detail) = row.1 else { continue };
                let Some((class, sequence, event_epoch, store)) = parse_rejection_detail(&detail)
                else {
                    continue;
                };
                if store != sanitize_field(&scope.store_id) || event_epoch != scope.stream_epoch {
                    continue;
                }
                if let Ok(at) = DateTime::parse_from_rfc3339(&row.0) {
                    report.last_rejection = Some(RejectionEvidence {
                        at_unix: at.with_timezone(&Utc).timestamp(),
                        class,
                        sequence,
                    });
                    break;
                }
            }
        }
    }
    report.available = true;
    report
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    CaughtUp,
    Pending,
    Blocked,
    Unknown,
}

#[derive(Debug, Clone, Copy)]
pub struct Policy {
    /// Samples older than this are `unknown(stale_sample)`.
    pub max_sample_age_secs: i64,
    /// Tolerated clock skew between hosts.
    pub skew_secs: i64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            max_sample_age_secs: 300,
            skew_secs: 60,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Frontiers {
    pub source_next: Option<i64>,
    pub receiver_next: Option<i64>,
    /// Sender checkpoint; `None` means absent or the bootstrap sentinel.
    pub checkpoint_next: Option<i64>,
    pub catalog_ack_head: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StatusReport {
    pub schema: &'static str,
    pub scope: StreamScope,
    pub state: State,
    pub reason: String,
    pub frontiers: Frontiers,
    pub backlog_records: Option<i64>,
    /// `match`, `mismatch`, `unavailable`, or `not_applicable`.
    pub prefix: &'static str,
    /// Set when a source digest at this sequence is needed to prove lineage.
    pub needs_probe_sequence: Option<i64>,
    pub sample_stable: bool,
    pub sample_age_secs: i64,
    pub last_attempt: Option<SenderAttempt>,
    pub last_rejection_class: Option<String>,
    pub notes: Vec<String>,
}

struct Builder<'a> {
    scope: &'a StreamScope,
    frontiers: Frontiers,
    backlog: Option<i64>,
    prefix: &'static str,
    needs_probe: Option<i64>,
    stable: bool,
    age: i64,
    attempt: Option<SenderAttempt>,
    rejection: Option<String>,
    notes: Vec<String>,
}

impl Builder<'_> {
    fn finish(self, state: State, reason: &str) -> StatusReport {
        StatusReport {
            schema: STATUS_SCHEMA,
            scope: self.scope.clone(),
            state,
            reason: reason.to_string(),
            frontiers: self.frontiers,
            backlog_records: self.backlog,
            prefix: self.prefix,
            needs_probe_sequence: self.needs_probe,
            sample_stable: self.stable,
            sample_age_secs: self.age,
            last_attempt: self.attempt,
            last_rejection_class: self.rejection,
            notes: self.notes,
        }
    }
}

fn find_digest<'a>(digests: &'a [DigestAt], sequence: i64) -> Option<&'a str> {
    digests
        .iter()
        .find(|d| d.sequence == sequence)
        .map(|d| d.envelope_digest.as_str())
}

/// Join a source sample taken *before* the receiver read with one taken
/// *after* it. Pure function: no I/O, no clock.
pub fn evaluate(
    before: &SourceReport,
    receiver: &ReceiverReport,
    after: &SourceReport,
    now_unix: i64,
    policy: &Policy,
) -> StatusReport {
    let scope = &receiver.scope;
    let mut b = Builder {
        scope,
        frontiers: Frontiers {
            source_next: after.next_sequence,
            receiver_next: receiver.next_sequence,
            checkpoint_next: after.checkpoint_next_sequence,
            catalog_ack_head: receiver.catalog_ack_head,
        },
        backlog: None,
        prefix: "not_applicable",
        needs_probe: None,
        stable: false,
        age: now_unix - after.sampled_at_unix,
        attempt: after.last_attempt.clone(),
        rejection: receiver.last_rejection.as_ref().map(|r| r.class.clone()),
        notes: Vec::new(),
    };

    // 1. Shape, identity, availability.
    if before.schema != SOURCE_REPORT_SCHEMA
        || after.schema != SOURCE_REPORT_SCHEMA
        || receiver.schema != RECEIVER_REPORT_SCHEMA
    {
        return b.finish(State::Unknown, "unsupported_report_schema");
    }
    if before.scope != *scope || after.scope != *scope {
        return b.finish(State::Unknown, "scope_mismatch");
    }
    if !before.available || !after.available {
        if let Some(p) = after.problem.as_ref().or(before.problem.as_ref()) {
            b.notes.push(format!("source_problem={p}"));
        }
        return b.finish(State::Unknown, "source_unavailable");
    }
    if !receiver.available {
        if let Some(p) = receiver.problem.as_ref() {
            b.notes.push(format!("receiver_problem={p}"));
        }
        return b.finish(State::Unknown, "receiver_unavailable");
    }

    // 2. Ordering and freshness.
    let skew = policy.skew_secs;
    if after.sampled_at_unix < before.sampled_at_unix
        || receiver.sampled_at_unix + skew < before.sampled_at_unix
        || receiver.sampled_at_unix > after.sampled_at_unix + skew
    {
        return b.finish(State::Unknown, "sample_order");
    }
    if now_unix + skew < after.sampled_at_unix {
        return b.finish(State::Unknown, "clock_skew");
    }
    if now_unix - after.sampled_at_unix > policy.max_sample_age_secs {
        return b.finish(State::Unknown, "stale_sample");
    }

    // 3. Source frontier.
    if before.problem.as_deref() == Some("journal_inconsistent")
        || after.problem.as_deref() == Some("journal_inconsistent")
    {
        return b.finish(State::Unknown, "source_inconsistent");
    }
    let (Some(s1), Some(s2)) = (before.next_sequence, after.next_sequence) else {
        return b.finish(State::Unknown, "source_stream_absent");
    };
    if s2 < s1 {
        return b.finish(State::Unknown, "sample_regressed");
    }
    if let (Some(c1), Some(c2)) = (
        before.checkpoint_next_sequence,
        after.checkpoint_next_sequence,
    ) {
        if c2 < c1 {
            return b.finish(State::Unknown, "sample_regressed");
        }
    }

    // 4. Checkpoint usability.
    match after
        .checkpoint_problem
        .as_deref()
        .or(before.checkpoint_problem.as_deref())
    {
        Some("identity_mismatch") => {
            return b.finish(State::Blocked, "checkpoint_identity_mismatch")
        }
        Some(_) => return b.finish(State::Unknown, "checkpoint_unreadable"),
        None => {}
    }

    // 5. Receiver lineage identity.
    if let Some(epoch) = receiver.stream_epoch {
        if epoch != scope.stream_epoch {
            return b.finish(State::Blocked, "epoch_mismatch");
        }
    }
    let r = receiver.next_sequence.unwrap_or(1);
    let s = s2;
    let c = after.checkpoint_next_sequence;
    if r > s {
        return b.finish(State::Blocked, "source_regressed");
    }

    // 6. Prefix lineage at R-1 (envelope digests chain their predecessors, so
    //    equality at the last shared sequence proves the whole prefix).
    if r > 1 {
        let k = r - 1;
        let src = find_digest(&after.digests, k).or_else(|| find_digest(&before.digests, k));
        match (src, find_digest(&receiver.digests, k)) {
            (Some(a), Some(z)) if a == z => b.prefix = "match",
            (Some(_), Some(_)) => {
                b.prefix = "mismatch";
                return b.finish(State::Blocked, "fork");
            }
            (None, _) => {
                b.prefix = "unavailable";
                b.needs_probe = Some(k);
                return b.finish(State::Unknown, "prefix_unavailable");
            }
            (_, None) => {
                b.prefix = "unavailable";
                return b.finish(State::Unknown, "prefix_unavailable");
            }
        }
    }

    // 7. Movement.
    b.stable = s1 == s2 && before.checkpoint_next_sequence == after.checkpoint_next_sequence;
    if !b.stable {
        return b.finish(State::Unknown, "sample_moving");
    }

    // 8. Checkpoint ahead of the receiver: hold, require reconciliation.
    if let Some(c) = c {
        if c > r {
            return b.finish(State::Blocked, "checkpoint_ahead_of_receiver");
        }
    }

    // 9. Provisioning.
    if !receiver.provisioned {
        return if r < s {
            b.finish(State::Blocked, "not_provisioned")
        } else {
            b.finish(State::Unknown, "unprovisioned")
        };
    }

    // 10. Behind: blocked when the latest attempt at the needed head failed
    //     with a policy answer, otherwise pending.
    if r < s {
        b.backlog = Some(s - r);
        if let Some(attempt) = &after.last_attempt {
            if attempt.outcome == "failed" && attempt.sequence == Some(r) {
                match attempt.class.as_deref() {
                    Some("http_403") => {
                        let reason = match &receiver.last_rejection {
                            Some(rej) if rej.sequence == r => rej.class.as_str(),
                            _ => "admission_rejected_unclassified",
                        };
                        return b.finish(State::Blocked, reason);
                    }
                    Some("http_409") => {
                        let reason = match &receiver.last_rejection {
                            Some(rej) if rej.sequence == r => rej.class.as_str(),
                            _ => "conflict_unclassified",
                        };
                        return b.finish(State::Blocked, reason);
                    }
                    Some(other) => b.notes.push(format!("last_attempt_failed={other}")),
                    None => b.notes.push("last_attempt_failed".to_string()),
                }
            }
        }
        let reason = match c {
            Some(c) if c < r => "pending_reconciling_checkpoint_behind",
            _ => "pending",
        };
        return b.finish(State::Pending, reason);
    }

    // 11. R == S.
    b.backlog = Some(0);
    if r == 1 {
        // Empty on both sides: requires positive provisioning evidence, which
        // step 9 already established. An absent receiver stream is expected.
        return b.finish(State::CaughtUp, "empty_stream_provisioned");
    }
    match c {
        None => b.finish(State::Pending, "pending_reconciling_checkpoint_absent"),
        Some(c) if c < r => b.finish(State::Pending, "pending_reconciling_checkpoint_behind"),
        Some(_) => {
            if receiver.catalog_ack_head.map_or(true, |h| h < r - 1) {
                b.notes
                    .push("catalog_ack_behind_applied_frontier".to_string());
            }
            b.finish(State::CaughtUp, "frontiers_match")
        }
    }
}

/// Plain-text rendering for operators. Never prints digests or credentials.
pub fn render_text(report: &StatusReport) -> String {
    let f = &report.frontiers;
    let show = |v: Option<i64>| v.map_or("-".to_string(), |n| n.to_string());
    let mut out = format!(
        "replication {:?}: {}\n  stream      {} / {} / epoch {}\n  source_next {}  receiver_next {}  checkpoint_next {}  catalog_ack_head {}\n  backlog     {}\n  prefix      {}  sample_stable {}  sample_age_secs {}\n",
        report.state,
        report.reason,
        report.scope.home_device_id,
        report.scope.store_id,
        report.scope.stream_epoch,
        show(f.source_next),
        show(f.receiver_next),
        show(f.checkpoint_next),
        show(f.catalog_ack_head),
        show(report.backlog_records),
        report.prefix,
        report.sample_stable,
        report.sample_age_secs,
    );
    if let Some(sequence) = report.needs_probe_sequence {
        out.push_str(&format!(
            "  needs a source digest at sequence {sequence} (rerun the source report with --probe {sequence})\n"
        ));
    }
    if let Some(attempt) = &report.last_attempt {
        out.push_str(&format!(
            "  last_attempt {} {} seq {}\n",
            attempt.outcome,
            attempt.class.as_deref().unwrap_or("-"),
            show(attempt.sequence)
        ));
    }
    if let Some(class) = &report.last_rejection_class {
        out.push_str(&format!("  last_rejection_class {class}\n"));
    }
    for note in &report.notes {
        out.push_str(&format!("  note: {note}\n"));
    }
    out
}
