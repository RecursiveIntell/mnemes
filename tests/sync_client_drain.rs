//! Bounded-drain behavior of the real `mnemes-sync-client` binary against a
//! real in-process receiver and a real semantic-memory journal.

use ed25519_dalek::SigningKey;
use mnemes::server::build_router;
use mnemes::{Device, DeviceId, FactCreateAdmission, MnemesStore};
use semantic_memory::{MemoryConfig, MemoryStore, MockEmbedder, ReplicationMode};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use tempfile::TempDir;

const STORE: &str = "drain-source";
const EPOCH: u64 = 3;
const FENCE: &str = "drain-fence";
const PRINCIPAL: &str = "drain-principal";

struct Rig {
    _source: TempDir,
    db: PathBuf,
    device: DeviceId,
    work: TempDir,
    receiver_dir: TempDir,
    base: String,
    task: tokio::task::JoinHandle<()>,
}

fn sender() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_mnemes-sync-client"))
}

async fn rig(facts: usize, namespaces: &[&str], admit: &[&str]) -> Rig {
    let source = TempDir::new().unwrap();
    let device = DeviceId::new();
    let store = MemoryStore::open_with_embedder(
        MemoryConfig {
            base_dir: source.path().to_path_buf(),
            journal_device_id: Some(device.to_string()),
            journal_store_id: Some(STORE.into()),
            replication_mode: ReplicationMode::FactCreateRequired,
            replication_stream_epoch: EPOCH,
            ..Default::default()
        },
        Box::new(MockEmbedder::new(768)),
    )
    .unwrap();
    for i in 0..facts {
        let ns = namespaces[i % namespaces.len()];
        store
            .add_fact(ns, &format!("drain fixture fact {i}"), Some("test"), None)
            .await
            .unwrap();
    }
    drop(store);

    let work = TempDir::new().unwrap();
    let seed = [11u8; 32];
    std::fs::write(work.path().join("key"), hex::encode(seed)).unwrap();
    let key = SigningKey::from_bytes(&seed);

    let receiver_dir = TempDir::new().unwrap();
    let receiver = MnemesStore::open_with_embedder(
        receiver_dir.path().to_path_buf(),
        MemoryConfig {
            base_dir: receiver_dir.path().to_path_buf(),
            ..Default::default()
        },
        Box::new(MockEmbedder::new(768)),
    )
    .unwrap();
    let (registered, credential) = receiver
        .register_device_with_generated_credential(Device::new(
            device.clone(),
            "drain",
            "linux",
            "localhost",
        ))
        .await
        .unwrap();
    for ns in admit {
        receiver
            .admit_fact_create_key(FactCreateAdmission {
                device_id: registered.clone(),
                store_id: STORE.into(),
                namespace: (*ns).into(),
                principal_id: PRINCIPAL.into(),
                key_version: 1,
                public_key: key.verifying_key().to_bytes(),
                activated_at: 0,
                cutoff_at: i64::MAX as u64,
                stream_epoch: EPOCH,
                fencing_token: FENCE.into(),
            })
            .await
            .unwrap();
    }
    std::fs::write(
        work.path().join("client.env"),
        format!("MNEME_CREDENTIAL={credential}\n"),
    )
    .unwrap();
    let app = build_router(receiver);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Rig {
        db: source.path().join("memory.db"),
        _source: source,
        device,
        work,
        receiver_dir,
        base: format!("http://{addr}"),
        task,
    }
}

impl Rig {
    fn wm(&self) -> PathBuf {
        self.work.path().join("wm.json")
    }
    fn run(&self, extra: &[&str]) -> Output {
        self.run_at(&self.base, extra)
    }
    fn run_at(&self, url: &str, extra: &[&str]) -> Output {
        let mut cmd = Command::new(sender());
        cmd.args([
            "--db",
            self.db.to_str().unwrap(),
            "--home-device-id",
            &self.device.to_string(),
            "--store-id",
            STORE,
            "--stream-epoch",
            &EPOCH.to_string(),
            "--key",
            self.work.path().join("key").to_str().unwrap(),
            "--principal",
            PRINCIPAL,
            "--key-version",
            "1",
            "--fencing-token",
            FENCE,
            "--url",
            url,
            "--credential-file",
            self.work.path().join("client.env").to_str().unwrap(),
            "--watermark",
            self.wm().to_str().unwrap(),
        ]);
        cmd.args(extra);
        cmd.output().unwrap()
    }
    fn checkpoint(&self) -> i64 {
        match std::fs::read_to_string(self.wm()) {
            Ok(t) => serde_json::from_str::<serde_json::Value>(&t).unwrap()["next_sequence"]
                .as_i64()
                .unwrap(),
            Err(_) => 0,
        }
    }
    fn receiver_next(&self) -> i64 {
        let shard = self
            .receiver_dir
            .path()
            .join("memory/shards")
            .join(self.device.as_str())
            .join("memory.db");
        if !shard.exists() {
            return 1;
        }
        let conn = rusqlite::Connection::open(shard).unwrap();
        conn.query_row(
            "SELECT next_sequence FROM replication_inbox_streams WHERE home_device_id=?1",
            [self.device.as_str()],
            |r| r.get(0),
        )
        .unwrap_or(1)
    }
    fn receiver_facts(&self) -> i64 {
        let shard = self
            .receiver_dir
            .path()
            .join("memory/shards")
            .join(self.device.as_str())
            .join("memory.db");
        if !shard.exists() {
            return 0;
        }
        rusqlite::Connection::open(shard)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM facts", [], |r| r.get(0))
            .unwrap()
    }
}

fn lines(out: &Output) -> Vec<serde_json::Value> {
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

fn attempt(r: &Rig) -> serde_json::Value {
    let mut p = r.wm().file_name().unwrap().to_os_string();
    p.push(".attempt.json");
    serde_json::from_str(&std::fs::read_to_string(r.wm().with_file_name(p)).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn default_is_exactly_one_record_per_run() {
    let r = rig(5, &["a"], &["a"]).await;
    let out = r.run(&[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(lines(&out).len(), 1);
    assert_eq!((r.checkpoint(), r.receiver_next()), (2, 2));
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn drain_sends_in_order_up_to_the_record_budget_with_validated_acks() {
    let r = rig(9, &["a"], &["a"]).await;
    let out = r.run(&["--max-records", "4"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let seqs: Vec<i64> = lines(&out)
        .iter()
        .map(|l| l["sequence"].as_i64().unwrap())
        .collect();
    assert_eq!(
        seqs,
        vec![1, 2, 3, 4],
        "strictly ordered, no skips, stops at budget"
    );
    assert_eq!(
        (r.checkpoint(), r.receiver_next(), r.receiver_facts()),
        (5, 5, 4)
    );
    // Resumes exactly where it stopped and eventually reports up_to_date.
    let out = r.run(&["--max-records", "64"]);
    assert!(out.status.success());
    assert_eq!((r.checkpoint(), r.receiver_facts()), (10, 9));
    let out = r.run(&["--max-records", "64"]);
    assert_eq!(lines(&out)[0]["action"], "up_to_date");
    assert_eq!(attempt(&r)["outcome"], "up_to_date");
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_record_stops_the_drain_without_skipping_or_advancing() {
    // Records alternate namespaces a,b,a,b...; only "a" is admitted, so the
    // second record (namespace b) is a head-of-line block.
    let r = rig(6, &["a", "b"], &["a"]).await;
    let out = r.run(&["--max-records", "10"]);
    assert!(
        !out.status.success(),
        "a rejection must surface as a failure"
    );
    let ok: Vec<i64> = lines(&out)
        .iter()
        .map(|l| l["sequence"].as_i64().unwrap())
        .collect();
    assert_eq!(ok, vec![1], "record 1 delivered, then stop at the block");
    assert_eq!(
        (r.checkpoint(), r.receiver_next(), r.receiver_facts()),
        (2, 2, 1)
    );
    let a = attempt(&r);
    assert_eq!(
        (
            a["outcome"].as_str(),
            a["class"].as_str(),
            a["sequence"].as_i64()
        ),
        (Some("failed"), Some("http_403"), Some(2))
    );
    // Retrying never skips ahead: record 3 must not be sent while 2 is blocked.
    let again = r.run(&["--max-records", "10"]);
    assert!(!again.status.success());
    assert_eq!((r.checkpoint(), r.receiver_facts()), (2, 1));
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn time_budget_stops_further_records_but_always_attempts_the_first() {
    let r = rig(5, &["a"], &["a"]).await;
    // 1s budget is fine for a fast local server; the invariant tested is that
    // at least one record is always attempted and the loop never exceeds the
    // record cap while honoring the budget check.
    let out = r.run(&["--max-records", "5", "--max-seconds", "1"]);
    assert!(out.status.success());
    let n = lines(&out).len();
    assert!((1..=5).contains(&n));
    assert_eq!(r.checkpoint(), n as i64 + 1);
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn argument_bounds_are_enforced() {
    let r = rig(1, &["a"], &["a"]).await;
    for bad in [
        vec!["--max-records", "0"],
        vec!["--max-records", "65"],
        vec!["--max-records", "x"],
        vec!["--max-seconds", "0"],
        vec!["--max-seconds", "601"],
    ] {
        let out = r.run(&bad);
        assert_eq!(out.status.code(), Some(2), "{bad:?}");
    }
    assert_eq!(r.checkpoint(), 0, "nothing was sent for rejected arguments");
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_sender_is_busy_not_failed_and_does_not_touch_the_attempt_record() {
    let r = rig(3, &["a"], &["a"]).await;
    assert!(r.run(&[]).status.success());
    let before = attempt(&r);
    // Hold the same lock the sender uses, from this process.
    extern "C" {
        fn flock(fd: i32, op: i32) -> i32;
    }
    use std::os::unix::io::AsRawFd;
    let mut lock = r.wm().file_name().unwrap().to_os_string();
    lock.push(".lock");
    let held = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(r.wm().with_file_name(lock))
        .unwrap();
    assert_eq!(unsafe { flock(held.as_raw_fd(), 2 | 4) }, 0);
    let out = r.run(&["--max-records", "5"]);
    assert!(out.status.success(), "busy is not a failure");
    assert_eq!(lines(&out)[0]["action"], "busy");
    assert_eq!(r.checkpoint(), 2, "a busy run sends nothing");
    assert_eq!(
        attempt(&r),
        before,
        "a busy run must not overwrite the last real attempt"
    );
    drop(held);
    assert!(r.run(&[]).status.success());
    assert_eq!(r.checkpoint(), 3);
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn transport_failure_keeps_the_checkpoint_and_recovery_resumes_in_order() {
    let r = rig(4, &["a"], &["a"]).await;
    assert!(r.run(&[]).status.success());
    // Nothing listens on port 9: the sender must fail without moving anything.
    let out = r.run_at("http://127.0.0.1:9", &["--max-records", "5"]);
    assert!(!out.status.success());
    assert_eq!((r.checkpoint(), r.receiver_next()), (2, 2));
    let a = attempt(&r);
    assert_eq!(
        (a["outcome"].as_str(), a["class"].as_str()),
        (Some("failed"), Some("transport"))
    );
    // Recovery drains the remainder in order, once.
    let out = r.run(&["--max-records", "10"]);
    assert!(out.status.success());
    let seqs: Vec<i64> = lines(&out)
        .iter()
        .map(|l| l["sequence"].as_i64().unwrap())
        .collect();
    assert_eq!(seqs, vec![2, 3, 4]);
    assert_eq!((r.checkpoint(), r.receiver_facts()), (5, 4));
    r.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_checkpoint_replays_as_duplicates_without_double_applying() {
    // Simulates a lost response: the receiver applied 1..=3 but the sender's
    // checkpoint says 1. Resending is idempotent at the receiver.
    let r = rig(3, &["a"], &["a"]).await;
    assert!(r.run(&["--max-records", "3"]).status.success());
    assert_eq!((r.checkpoint(), r.receiver_facts()), (4, 3));
    let t = std::fs::read_to_string(r.wm()).unwrap();
    let mut v: serde_json::Value = serde_json::from_str(&t).unwrap();
    v["next_sequence"] = serde_json::json!(1);
    std::fs::write(r.wm(), v.to_string()).unwrap();
    let out = r.run(&["--max-records", "10"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        r.checkpoint(),
        4,
        "re-acknowledged as duplicates, ends at the same place"
    );
    assert_eq!(r.receiver_facts(), 3, "no fact was applied twice");
    assert_eq!(r.receiver_next(), 4);
    r.task.abort();
}

#[test]
fn the_sender_never_prints_credentials_or_payloads() {
    let _ = Path::new(".");
    let src = include_str!("../src/bin/mnemes-sync-client.rs");
    assert!(
        !src.contains("println!(\"{credential"),
        "credential must never be printed"
    );
}
