//! Fixture matrix for the read-only replication status (P1).
//!
//! Part 1 drives the pure `evaluate` join through every state/reason in the
//! plan. Part 2 exercises the real source/receiver readers against genuine
//! semantic-memory stores and a real HTTP apply, and proves the readers do
//! not mutate anything.

use mnemes::status::{
    attempt_path_for, classify_sender_error, evaluate, receiver_report, rejection_audit_detail,
    rejection_class, render_text, source_report, write_attempt, DigestAt, Policy, ReceiverReport,
    RejectionEvidence, SenderAttempt, SourceReport, State, StreamScope, RECEIVER_REPORT_SCHEMA,
    SOURCE_REPORT_SCHEMA,
};

const NOW: i64 = 1_800_000_000;

fn scope() -> StreamScope {
    StreamScope {
        home_device_id: "dev".into(),
        store_id: "store".into(),
        stream_epoch: 1,
    }
}

fn dig(sequence: i64, tag: u8) -> DigestAt {
    DigestAt {
        sequence,
        envelope_digest: format!("{tag:02x}").repeat(32),
    }
}

fn source(next: i64, checkpoint: Option<i64>, at: i64) -> SourceReport {
    SourceReport {
        schema: SOURCE_REPORT_SCHEMA.into(),
        scope: scope(),
        sampled_at_unix: at,
        available: true,
        problem: None,
        stream_present: next > 1,
        next_sequence: Some(next),
        checkpoint_next_sequence: checkpoint,
        checkpoint_problem: None,
        last_attempt: None,
        digests: (1..next).map(|s| dig(s, s as u8)).collect(),
    }
}

fn receiver(next: Option<i64>, provisioned: bool, at: i64) -> ReceiverReport {
    ReceiverReport {
        schema: RECEIVER_REPORT_SCHEMA.into(),
        scope: scope(),
        sampled_at_unix: at,
        available: true,
        problem: None,
        stream_present: next.is_some(),
        stream_epoch: next.map(|_| 1),
        next_sequence: next,
        provisioned,
        catalog_ack_head: next.map(|n| n - 1).filter(|n| *n > 0),
        last_rejection: None,
        digests: next
            .map(|n| (1..n).map(|s| dig(s, s as u8)).collect())
            .unwrap_or_default(),
    }
}

fn eval(
    before: &SourceReport,
    rx: &ReceiverReport,
    after: &SourceReport,
) -> mnemes::status::StatusReport {
    evaluate(before, rx, after, NOW + 5, &Policy::default())
}

fn same(s: i64, c: Option<i64>) -> (SourceReport, SourceReport) {
    (source(s, c, NOW), source(s, c, NOW + 2))
}

// ---------- Part 1: pure state matrix ----------

#[test]
fn caught_up_requires_matching_frontiers_lineage_and_checkpoint() {
    let (b, a) = same(6, Some(6));
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    assert_eq!(r.state, State::CaughtUp);
    assert_eq!(r.reason, "frontiers_match");
    assert_eq!(r.backlog_records, Some(0));
    assert_eq!(r.prefix, "match");
    assert!(r.sample_stable);
}

#[test]
fn empty_stream_is_caught_up_only_with_positive_provisioning() {
    let (b, a) = same(1, None);
    let ok = eval(&b, &receiver(None, true, NOW + 1), &a);
    assert_eq!(
        (ok.state, ok.reason.as_str()),
        (State::CaughtUp, "empty_stream_provisioned")
    );
    // No evidence of provisioning: unknown, never green.
    let no = eval(&b, &receiver(None, false, NOW + 1), &a);
    assert_eq!(
        (no.state, no.reason.as_str()),
        (State::Unknown, "unprovisioned")
    );
}

#[test]
fn bootstrap_sentinel_checkpoint_never_satisfies_caught_up() {
    // C=0 on disk is reported as absent (None). With R=S>1 that is a
    // reconciliation case, not caught_up, and R=1 uses the provisioning path.
    let (b, a) = same(4, None);
    let r = eval(&b, &receiver(Some(4), true, NOW + 1), &a);
    assert_eq!(r.state, State::Pending);
    assert_eq!(r.reason, "pending_reconciling_checkpoint_absent");
}

#[test]
fn behind_with_matching_lineage_is_pending_with_backlog() {
    let (b, a) = same(10, Some(7));
    let r = eval(&b, &receiver(Some(7), true, NOW + 1), &a);
    assert_eq!((r.state, r.backlog_records), (State::Pending, Some(3)));
    assert_eq!(r.reason, "pending");
}

#[test]
fn shard_ahead_of_checkpoint_is_pending_reconciling_not_blocked() {
    // Apply-before-ACK: the receiver applied up to R=8 but the sender's
    // checkpoint (lost response) still says 7. Heals on the next send.
    let (b, a) = same(8, Some(7));
    let r = eval(&b, &receiver(Some(8), true, NOW + 1), &a);
    assert_eq!(r.state, State::Pending);
    assert_eq!(r.reason, "pending_reconciling_checkpoint_behind");
}

#[test]
fn catalog_ack_persisted_but_reply_lost_is_pending_not_blocked() {
    // Catalog ACK head exists (8) yet the sender never saw it (checkpoint 7).
    let (b, a) = same(8, Some(7));
    let mut rx = receiver(Some(8), true, NOW + 1);
    rx.catalog_ack_head = Some(7); // ACK for seq 7 only, shard already at 8
    let r = eval(&b, &rx, &a);
    assert_eq!(r.state, State::Pending);
}

#[test]
fn old_ack_alone_never_yields_green() {
    // ACK head matches but the applied frontier is behind the source.
    let (b, a) = same(9, Some(9));
    let mut rx = receiver(Some(5), true, NOW + 1);
    rx.catalog_ack_head = Some(8);
    let r = eval(&b, &rx, &a);
    assert_ne!(r.state, State::CaughtUp);
    assert_eq!(r.state, State::Blocked); // checkpoint 9 > receiver 5
    assert_eq!(r.reason, "checkpoint_ahead_of_receiver");
}

#[test]
fn checkpoint_ahead_of_receiver_is_blocked() {
    let (b, a) = same(12, Some(10));
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Blocked, "checkpoint_ahead_of_receiver")
    );
}

#[test]
fn source_regression_receiver_ahead_of_source_is_blocked() {
    let (b, a) = same(5, Some(5));
    let r = eval(&b, &receiver(Some(9), true, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Blocked, "source_regressed")
    );
}

#[test]
fn digest_mismatch_at_equal_counts_is_a_fork() {
    let (b, a) = same(6, Some(6));
    let mut rx = receiver(Some(6), true, NOW + 1);
    rx.digests
        .iter_mut()
        .find(|d| d.sequence == 5)
        .unwrap()
        .envelope_digest = "ee".repeat(32);
    let r = eval(&b, &rx, &a);
    assert_eq!(
        (r.state, r.reason.as_str(), r.prefix),
        (State::Blocked, "fork", "mismatch")
    );
}

#[test]
fn missing_prefix_evidence_is_unknown_and_names_the_probe() {
    let (b, mut a) = same(6, Some(6));
    a.digests.clear();
    let mut b = b;
    b.digests.clear();
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Unknown, "prefix_unavailable")
    );
    assert_eq!(r.needs_probe_sequence, Some(5));
}

#[test]
fn typed_rejection_makes_a_current_block_actionable() {
    let (b, mut a) = same(10, Some(7));
    a.last_attempt = Some(SenderAttempt {
        at_unix: NOW,
        outcome: "failed".into(),
        class: Some("http_403".into()),
        sequence: Some(7),
    });
    let mut rx = receiver(Some(7), true, NOW + 1);
    rx.last_rejection = Some(RejectionEvidence {
        at_unix: NOW,
        class: "not_admitted".into(),
        sequence: 7,
    });
    let r = eval(&b, &rx, &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Blocked, "not_admitted")
    );
    assert_eq!(r.last_rejection_class.as_deref(), Some("not_admitted"));
}

#[test]
fn stale_rejection_for_an_old_sequence_does_not_block() {
    let (b, mut a) = same(10, Some(7));
    a.last_attempt = Some(SenderAttempt {
        at_unix: NOW,
        outcome: "failed".into(),
        class: Some("http_403".into()),
        sequence: Some(7),
    });
    let mut rx = receiver(Some(8), true, NOW + 1); // receiver moved past 7
    rx.last_rejection = Some(RejectionEvidence {
        at_unix: NOW - 9_000,
        class: "not_admitted".into(),
        sequence: 7,
    });
    let r = eval(&b, &rx, &a);
    assert_eq!(
        r.state,
        State::Pending,
        "an old denial must not mask progress"
    );
}

#[test]
fn unclassified_403_is_blocked_with_an_honest_reason() {
    let (b, mut a) = same(10, Some(7));
    a.last_attempt = Some(SenderAttempt {
        at_unix: NOW,
        outcome: "failed".into(),
        class: Some("http_403".into()),
        sequence: Some(7),
    });
    let r = eval(&b, &receiver(Some(7), true, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Blocked, "admission_rejected_unclassified")
    );
}

#[test]
fn transient_failure_stays_pending() {
    let (b, mut a) = same(10, Some(7));
    a.last_attempt = Some(SenderAttempt {
        at_unix: NOW,
        outcome: "failed".into(),
        class: Some("transport".into()),
        sequence: Some(7),
    });
    let r = eval(&b, &receiver(Some(7), true, NOW + 1), &a);
    assert_eq!(r.state, State::Pending);
    assert!(r.notes.iter().any(|n| n.contains("transport")));
}

#[test]
fn moving_samples_are_unknown_not_a_false_block() {
    // Source advanced between the two brackets.
    let b = source(6, Some(6), NOW);
    let a = source(7, Some(7), NOW + 2);
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Unknown, "sample_moving")
    );
    // Checkpoint moved while the receiver was read: do not infer C>R.
    let b = source(9, Some(5), NOW);
    let a = source(9, Some(9), NOW + 2);
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    assert_eq!(
        r.state,
        State::Unknown,
        "checkpoint movement must not become checkpoint_ahead"
    );
}

#[test]
fn decreasing_samples_and_bad_ordering_are_unknown() {
    let b = source(9, Some(9), NOW);
    let a = source(8, Some(8), NOW + 2);
    assert_eq!(
        eval(&b, &receiver(Some(8), true, NOW + 1), &a).reason,
        "sample_regressed"
    );
    let (b, a) = same(6, Some(6));
    assert_eq!(
        eval(&b, &receiver(Some(6), true, NOW - 600), &a).reason,
        "sample_order"
    );
}

#[test]
fn stale_future_and_unsupported_samples_are_unknown() {
    let (b, a) = same(6, Some(6));
    let rx = receiver(Some(6), true, NOW + 1);
    let stale = evaluate(&b, &rx, &a, NOW + 10_000, &Policy::default());
    assert_eq!(
        (stale.state, stale.reason.as_str()),
        (State::Unknown, "stale_sample")
    );
    let future = evaluate(&b, &rx, &a, NOW - 1_000, &Policy::default());
    assert_eq!(future.reason, "clock_skew");
    let mut old = rx.clone();
    old.schema = "mnemes.replication-receiver-report.v0".into();
    assert_eq!(eval(&b, &old, &a).reason, "unsupported_report_schema");
}

#[test]
fn unavailable_sides_and_identity_mismatches() {
    let (b, a) = same(6, Some(6));
    let mut down = receiver(Some(6), true, NOW + 1);
    down.available = false;
    assert_eq!(eval(&b, &down, &a).reason, "receiver_unavailable");
    let mut src_down = a.clone();
    src_down.available = false;
    assert_eq!(
        eval(&b, &receiver(Some(6), true, NOW + 1), &src_down).reason,
        "source_unavailable"
    );
    let mut other = a.clone();
    other.scope.store_id = "other".into();
    assert_eq!(
        eval(&b, &receiver(Some(6), true, NOW + 1), &other).reason,
        "scope_mismatch"
    );
    let mut epoch = receiver(Some(6), true, NOW + 1);
    epoch.stream_epoch = Some(2);
    assert_eq!(eval(&b, &epoch, &a).reason, "epoch_mismatch");
    let mut ident = a.clone();
    ident.checkpoint_problem = Some("identity_mismatch".into());
    assert_eq!(
        eval(&b, &receiver(Some(6), true, NOW + 1), &ident).state,
        State::Blocked
    );
}

#[test]
fn unprovisioned_with_backlog_is_blocked() {
    let (b, a) = same(6, Some(3));
    let r = eval(&b, &receiver(Some(3), false, NOW + 1), &a);
    assert_eq!(
        (r.state, r.reason.as_str()),
        (State::Blocked, "not_provisioned")
    );
}

#[test]
fn rendered_output_never_contains_digests() {
    let (b, a) = same(6, Some(6));
    let r = eval(&b, &receiver(Some(6), true, NOW + 1), &a);
    let text = render_text(&r);
    let json = serde_json::to_string(&r).unwrap();
    for sample in [text, json] {
        assert!(!sample.contains(&"05".repeat(32)), "raw digest leaked");
        assert!(!sample.to_lowercase().contains("credential"));
    }
}

#[test]
fn error_and_rejection_classifiers_use_a_closed_alphabet() {
    assert_eq!(
        classify_sender_error("HTTP 403 Forbidden: {...body...}"),
        "http_403"
    );
    assert_eq!(classify_sender_error("HTTP 409 Conflict"), "http_409");
    assert_eq!(
        classify_sender_error("HTTP 408 Request Timeout"),
        "http_408"
    );
    assert_eq!(
        classify_sender_error("http: error sending request"),
        "transport"
    );
    assert_eq!(
        classify_sender_error("ack request digest mismatch"),
        "ack_invalid"
    );
    assert_eq!(rejection_class("not_admitted: anything"), "not_admitted");
    assert_eq!(rejection_class("something free form"), "other");
    let detail = rejection_audit_detail("not_admitted", 7, 1, "weird store;id=<x>");
    assert!(!detail.contains('<') && !detail.contains("id=<"));
    assert_eq!(detail.matches(';').count(), 4);
}

// ---------- Part 2: real stores, real HTTP, no mutation ----------

#[cfg(feature = "server")]
mod live {
    use super::*;
    use ed25519_dalek::SigningKey;
    use mnemes::replication::{FactCreateTransportEntryV1, SignedFactCreateBatchV1};
    use mnemes::server::build_router;
    use mnemes::{Device, DeviceId, FactCreateAdmission, MnemesStore};
    use semantic_memory::journal::{export_verified_contiguous, ExportStatus};
    use semantic_memory::{MemoryConfig, MemoryStore, MockEmbedder, ReplicationMode};
    use std::path::Path;
    use tempfile::TempDir;

    const STORE: &str = "status-source";
    const EPOCH: u64 = 5;

    fn tree_fingerprint(root: &Path) -> Vec<(String, u64, Vec<u8>)> {
        // Logical fingerprint of every file: relative path, size, sha-like
        // content digest. Reads only; excludes SQLite sidecar files because a
        // read-only connection may legitimately create/touch -shm/-wal.
        fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, u64, Vec<u8>)>) {
            let mut entries: Vec<_> = std::fs::read_dir(dir).unwrap().flatten().collect();
            entries.sort_by_key(|e| e.path());
            for e in entries {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, root, out);
                } else {
                    let name = p.file_name().unwrap().to_string_lossy().to_string();
                    if name.ends_with("-wal") || name.ends_with("-shm") {
                        continue;
                    }
                    let bytes = std::fs::read(&p).unwrap();
                    out.push((
                        p.strip_prefix(root).unwrap().to_string_lossy().into(),
                        bytes.len() as u64,
                        bytes,
                    ));
                }
            }
        }
        let mut out = Vec::new();
        walk(root, root, &mut out);
        out
    }

    async fn make_source(facts: usize) -> (TempDir, DeviceId) {
        let temp = TempDir::new().unwrap();
        let device = DeviceId::new();
        let config = MemoryConfig {
            base_dir: temp.path().to_path_buf(),
            journal_device_id: Some(device.to_string()),
            journal_store_id: Some(STORE.into()),
            replication_mode: ReplicationMode::FactCreateRequired,
            replication_stream_epoch: EPOCH,
            ..Default::default()
        };
        let store =
            MemoryStore::open_with_embedder(config, Box::new(MockEmbedder::new(768))).unwrap();
        for i in 0..facts {
            store
                .add_fact(
                    "canary",
                    &format!("status fixture fact {i}"),
                    Some("test"),
                    None,
                )
                .await
                .unwrap();
        }
        drop(store);
        (temp, device)
    }

    fn entries(source: &TempDir, device: &DeviceId, upto: i64) -> Vec<FactCreateTransportEntryV1> {
        let conn = rusqlite::Connection::open(source.path().join("memory.db")).unwrap();
        let mut out = Vec::new();
        for seq in 1..=upto {
            let exported =
                export_verified_contiguous(&conn, device.as_str(), STORE, EPOCH, seq, 1).unwrap();
            assert_eq!(exported.entries.len(), 1);
            let _ = ExportStatus::End;
            out.push(FactCreateTransportEntryV1::from_journal_entry(&exported.entries[0]).unwrap());
        }
        out
    }

    fn batch(
        device: &DeviceId,
        entry: FactCreateTransportEntryV1,
        key: &SigningKey,
        fence: &str,
    ) -> SignedFactCreateBatchV1 {
        let seq = entry.sequence;
        let mut b = SignedFactCreateBatchV1::new(
            format!("status-batch-{seq}"),
            device.as_str(),
            STORE,
            EPOCH,
            seq,
            vec![entry],
            "status-principal",
            1,
            0,
            fence,
        )
        .unwrap();
        b.sign(key).unwrap();
        b
    }

    struct Rig {
        receiver_dir: TempDir,
        base: String,
        credential: String,
        task: tokio::task::JoinHandle<()>,
    }

    async fn rig(device: &DeviceId, admit_namespace: Option<&str>, key: &SigningKey) -> Rig {
        let receiver_dir = TempDir::new().unwrap();
        let store = MnemesStore::open_with_embedder(
            receiver_dir.path().to_path_buf(),
            MemoryConfig {
                base_dir: receiver_dir.path().to_path_buf(),
                ..Default::default()
            },
            Box::new(MockEmbedder::new(768)),
        )
        .unwrap();
        let (registered, credential) = store
            .register_device_with_generated_credential(Device::new(
                device.clone(),
                "status-fixture",
                "linux",
                "localhost",
            ))
            .await
            .unwrap();
        if let Some(ns) = admit_namespace {
            store
                .admit_fact_create_key(FactCreateAdmission {
                    device_id: registered,
                    store_id: STORE.into(),
                    namespace: ns.into(),
                    principal_id: "status-principal".into(),
                    key_version: 1,
                    public_key: key.verifying_key().to_bytes(),
                    activated_at: 0,
                    cutoff_at: i64::MAX as u64,
                    stream_epoch: EPOCH,
                    fencing_token: "status-fence".into(),
                })
                .await
                .unwrap();
        }
        let app = build_router(store);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Rig {
            receiver_dir,
            base: format!("http://{addr}"),
            credential,
            task,
        }
    }

    async fn post(rig: &Rig, b: &SignedFactCreateBatchV1) -> (reqwest::StatusCode, String) {
        let response = reqwest::Client::new()
            .post(format!("{}/v1/replication/fact-create/v1", rig.base))
            .bearer_auth(&rig.credential)
            .header("content-type", "application/json")
            .body(serde_json::to_string(b).unwrap())
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.text().await.unwrap())
    }

    fn scope_for(device: &DeviceId) -> StreamScope {
        StreamScope {
            home_device_id: device.to_string(),
            store_id: STORE.into(),
            stream_epoch: EPOCH,
        }
    }

    fn write_checkpoint(path: &Path, device: &DeviceId, next: i64) {
        std::fs::write(
            path,
            serde_json::json!({
                "protocol_version": 1,
                "home_device_id": device.to_string(),
                "store_id": STORE,
                "stream_epoch": EPOCH,
                "next_sequence": next,
                "last_batch_id": null,
                "last_disposition": null,
                "updated_at": ""
            })
            .to_string(),
        )
        .unwrap();
    }

    fn now() -> i64 {
        chrono::Utc::now().timestamp()
    }

    #[tokio::test]
    async fn real_readers_report_pending_then_caught_up_without_mutating() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let (source, device) = make_source(3).await;
        let rig = rig(&device, Some("canary"), &key).await;
        let scope = scope_for(&device);
        let work = TempDir::new().unwrap();
        let wm = work.path().join("wm.json");
        let attempt = attempt_path_for(&wm);
        write_checkpoint(&wm, &device, 1);

        // Apply records 1 and 2 over real HTTP.
        let es = entries(&source, &device, 3);
        for entry in es.iter().take(2).cloned() {
            let (status, _) = post(&rig, &batch(&device, entry, &key, "status-fence")).await;
            assert_eq!(status, reqwest::StatusCode::OK);
        }
        write_checkpoint(&wm, &device, 3);

        let src_fp = tree_fingerprint(source.path());
        let rx_fp = tree_fingerprint(rig.receiver_dir.path());
        let b = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        let rx = receiver_report(rig.receiver_dir.path(), &scope, &[], now());
        let a = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        assert!(
            b.available && rx.available,
            "{:?} {:?}",
            b.problem,
            rx.problem
        );
        assert_eq!(b.next_sequence, Some(4));
        assert_eq!(rx.next_sequence, Some(3));
        assert!(rx.provisioned);
        assert_eq!(rx.catalog_ack_head, Some(2));
        let status = evaluate(&b, &rx, &a, now(), &Policy::default());
        assert_eq!(
            (status.state, status.backlog_records),
            (State::Pending, Some(1)),
            "{status:?}"
        );
        assert_eq!(status.prefix, "match");

        // Deliver the last record; frontiers meet.
        let (code, _) = post(&rig, &batch(&device, es[2].clone(), &key, "status-fence")).await;
        assert_eq!(code, reqwest::StatusCode::OK);
        write_checkpoint(&wm, &device, 4);
        let b = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        let rx = receiver_report(rig.receiver_dir.path(), &scope, &[], now());
        let a = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        let status = evaluate(&b, &rx, &a, now(), &Policy::default());
        assert_eq!(
            (status.state, status.reason.as_str()),
            (State::CaughtUp, "frontiers_match"),
            "{status:?}"
        );

        // The readers changed no logical content on either side (the second
        // apply above is the only mutation, performed by the server itself).
        let src_after = tree_fingerprint(source.path());
        assert_eq!(src_fp, src_after, "source store changed");
        let _ = rx_fp; // receiver legitimately changed by the explicit apply
                       // Repeated report reads are idempotent on the receiver.
        let rx_before = tree_fingerprint(rig.receiver_dir.path());
        for _ in 0..3 {
            let _ = receiver_report(rig.receiver_dir.path(), &scope, &[], now());
            let _ = source_report(
                &source.path().join("memory.db"),
                &scope,
                &wm,
                &attempt,
                &[],
                now(),
            );
        }
        assert_eq!(
            rx_before,
            tree_fingerprint(rig.receiver_dir.path()),
            "readers mutated state"
        );
        rig.task.abort();
    }

    #[tokio::test]
    async fn unadmitted_namespace_yields_typed_owner_evidence_and_a_blocked_status() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let (source, device) = make_source(1).await;
        // Admit a *different* namespace: record 1's namespace is not admitted.
        let rig = rig(&device, Some("elsewhere"), &key).await;
        let scope = scope_for(&device);
        let work = TempDir::new().unwrap();
        let wm = work.path().join("wm.json");
        let attempt = attempt_path_for(&wm);
        write_checkpoint(&wm, &device, 1);

        let es = entries(&source, &device, 1);
        let (status, body) = post(&rig, &batch(&device, es[0].clone(), &key, "status-fence")).await;
        assert_eq!(status, reqwest::StatusCode::FORBIDDEN);
        // The wire stays generic: no class, no namespace, nothing new.
        assert_eq!(body, r#"{"error":"fact-create admission rejected"}"#);

        write_attempt(
            &attempt,
            &SenderAttempt {
                at_unix: now(),
                outcome: "failed".into(),
                class: Some("http_403".into()),
                sequence: Some(1),
            },
        )
        .unwrap();

        let b = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        let rx = receiver_report(rig.receiver_dir.path(), &scope, &[], now());
        let a = source_report(
            &source.path().join("memory.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        let evidence = rx
            .last_rejection
            .as_ref()
            .expect("typed rejection recorded");
        assert_eq!(
            (evidence.class.as_str(), evidence.sequence),
            ("not_admitted", 1)
        );
        let status = evaluate(&b, &rx, &a, now(), &Policy::default());
        assert_eq!(
            (status.state, status.reason.as_str()),
            (State::Blocked, "not_admitted"),
            "{status:?}"
        );
        // No payload or namespace in anything the operator sees.
        let shown = render_text(&status) + &serde_json::to_string(&status).unwrap();
        assert!(!shown.contains("canary") && !shown.contains("elsewhere"));
        rig.task.abort();
    }

    #[tokio::test]
    async fn repeated_identical_rejections_do_not_grow_the_audit_table() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let (source, device) = make_source(1).await;
        let rig = rig(&device, None, &key).await; // nothing admitted at all
        let es = entries(&source, &device, 1);
        for _ in 0..6 {
            let (status, _) =
                post(&rig, &batch(&device, es[0].clone(), &key, "status-fence")).await;
            assert_eq!(status, reqwest::StatusCode::FORBIDDEN);
        }
        let conn = rusqlite::Connection::open(rig.receiver_dir.path().join("pooled.db")).unwrap();
        let rows: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM audit_events WHERE endpoint='/v1/replication/fact-create/v1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(rows, 1, "identical consecutive rejections must coalesce");
        rig.task.abort();
    }

    #[tokio::test]
    async fn absent_stream_and_checkpoint_problems_are_reported_honestly() {
        let (source, device) = make_source(2).await;
        let scope = scope_for(&device);
        let work = TempDir::new().unwrap();
        let wm = work.path().join("wm.json");
        let attempt = attempt_path_for(&wm);
        let db = source.path().join("memory.db");

        // Wrong stream epoch: stream absent on the source, not "empty".
        let mut wrong = scope.clone();
        wrong.stream_epoch = EPOCH + 1;
        let r = source_report(&db, &wrong, &wm, &attempt, &[], now());
        assert!(r.available && !r.stream_present && r.next_sequence.is_none());

        // Missing checkpoint file is absent, not an error.
        let r = source_report(&db, &scope, &wm, &attempt, &[], now());
        assert!(r.checkpoint_next_sequence.is_none() && r.checkpoint_problem.is_none());
        // Bootstrap sentinel 0 is reported as absent.
        write_checkpoint(&wm, &device, 0);
        assert!(source_report(&db, &scope, &wm, &attempt, &[], now())
            .checkpoint_next_sequence
            .is_none());
        // Foreign identity and garbage are flagged.
        std::fs::write(&wm, r#"{"protocol_version":1,"home_device_id":"x","store_id":"y","stream_epoch":9,"next_sequence":3,"last_batch_id":null,"last_disposition":null,"updated_at":""}"#).unwrap();
        assert_eq!(
            source_report(&db, &scope, &wm, &attempt, &[], now())
                .checkpoint_problem
                .as_deref(),
            Some("identity_mismatch")
        );
        std::fs::write(&wm, "{not json").unwrap();
        assert_eq!(
            source_report(&db, &scope, &wm, &attempt, &[], now())
                .checkpoint_problem
                .as_deref(),
            Some("unreadable")
        );
        // Missing database is "unavailable", never a panic or a green.
        let gone = source_report(
            &work.path().join("none.db"),
            &scope,
            &wm,
            &attempt,
            &[],
            now(),
        );
        assert!(!gone.available);
        let rx = receiver_report(work.path(), &scope, &[], now());
        assert!(!rx.available);
    }

    /// Raw MCP call returning (http status, body) so denials are observable.
    async fn mcp(
        rig: &Rig,
        actor: &str,
        name: &str,
        arguments: serde_json::Value,
    ) -> (reqwest::StatusCode, serde_json::Value) {
        let response = reqwest::Client::new()
            .post(format!("{}/v1/mcp", rig.base))
            .bearer_auth(&rig.credential)
            .json(&serde_json::json!({
                "method": "tools/call",
                "params": {"actor_id": actor, "name": name, "arguments": arguments},
                "id": "t"
            }))
            .send()
            .await
            .unwrap();
        let status = response.status();
        (
            status,
            response.json().await.unwrap_or(serde_json::Value::Null),
        )
    }

    async fn actor(rig: &Rig, device: &DeviceId, profile: &str) -> String {
        let response = reqwest::Client::new()
            .post(format!("{}/v1/actors", rig.base))
            .bearer_auth(&rig.credential)
            .json(&serde_json::json!({
                "device_id": device.to_string(),
                "actor_kind": "hermes",
                "tool_profile": profile,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::CREATED);
        let body: serde_json::Value = response.json().await.unwrap();
        body["actor_id"].as_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn receiver_report_tool_is_operator_only_self_scoped_and_validates_input() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let (source, device) = make_source(2).await;
        let rig = rig(&device, Some("canary"), &key).await;
        for entry in entries(&source, &device, 2) {
            let (code, _) = post(&rig, &batch(&device, entry, &key, "status-fence")).await;
            assert_eq!(code, reqwest::StatusCode::OK);
        }
        let agent = actor(&rig, &device, "agent").await;
        let operator = actor(&rig, &device, "operator").await;
        let args = serde_json::json!({"store_id": STORE, "stream_epoch": EPOCH, "probes": [1]});

        // An agent-profile actor must not be able to call it, nor see it listed.
        let (_, denied) = mcp(&rig, &agent, "sm_replication_receiver_report", args.clone()).await;
        assert!(
            denied.get("error").is_some() || denied["result"].is_null(),
            "{denied}"
        );
        let listed = reqwest::Client::new()
            .post(format!("{}/v1/mcp", rig.base))
            .bearer_auth(&rig.credential)
            .json(&serde_json::json!({"method":"tools/list","params":{"actor_id":agent},"id":"l"}))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!listed.contains("sm_replication_receiver_report"));

        // The operator gets a report scoped to its own authenticated device.
        let (status, body) = mcp(&rig, &operator, "sm_replication_receiver_report", args).await;
        assert_eq!(status, reqwest::StatusCode::OK);
        let report = &body["result"];
        let report = if report.is_object() { report } else { &body };
        let text = report.to_string();
        assert!(text.contains(&device.to_string()), "{text}");
        assert!(text.contains("\"next_sequence\":3"), "{text}");
        assert!(text.contains("\"provisioned\":true"), "{text}");

        // Unknown fields (e.g. trying to name another device) are refused.
        let (_, spoof) = mcp(
            &rig,
            &operator,
            "sm_replication_receiver_report",
            serde_json::json!({"store_id": STORE, "stream_epoch": EPOCH, "device_id": "someone-else"}),
        )
        .await;
        assert!(
            !spoof.to_string().contains("someone-else") || spoof.to_string().contains("invalid")
        );
        assert!(!spoof.to_string().contains("\"next_sequence\""));
        // Invalid arguments are refused.
        let (_, bad) = mcp(
            &rig,
            &operator,
            "sm_replication_receiver_report",
            serde_json::json!({"store_id": "", "stream_epoch": 0}),
        )
        .await;
        assert!(!bad.to_string().contains("\"next_sequence\""));
        rig.task.abort();
    }

    #[tokio::test]
    async fn attempt_file_is_private_and_contains_only_allowlisted_fields() {
        use std::os::unix::fs::PermissionsExt;
        let work = TempDir::new().unwrap();
        let path = work.path().join("a.attempt.json");
        write_attempt(
            &path,
            &SenderAttempt {
                at_unix: 1,
                outcome: "failed".into(),
                class: Some("http_403".into()),
                sequence: Some(3),
            },
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["at_unix", "class", "outcome", "sequence"]);
    }
}
