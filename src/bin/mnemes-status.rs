//! mnemes-status — read-only replication status for one fact-create stream.
//!
//! Subcommands (none of them writes, signs, repairs, or replays):
//!
//!   mnemes-status source   --db <semantic-memory memory.db> --home-device-id D --store-id S
//!                          --stream-epoch N [--watermark P] [--attempt-file P] [--probe SEQ]...
//!   mnemes-status receiver --data-dir <mnemes data dir> --home-device-id D --store-id S
//!                          --stream-epoch N [--probe SEQ]...
//!   mnemes-status join     --before <source.json> --receiver <receiver.json> --after <source.json>
//!                          [--format json|text] [--max-age-secs N]
//!
//! `source` runs on the sender host; `receiver` runs on the receiver host
//! against the receiver's data directory while the owning server runs
//! (SQLite read-only, no embedder). Take `source`, then `receiver`, then
//! `source` again and `join` the three reports. No credential is read.

use mnemes::status::{
    attempt_path_for, evaluate, receiver_report, render_text, source_report, Policy,
    ReceiverReport, SourceReport, State, StreamScope,
};
use std::path::PathBuf;
use std::process::ExitCode;

fn usage() -> ExitCode {
    eprintln!(
        "usage:\n  mnemes-status source --db P --home-device-id D --store-id S --stream-epoch N [--watermark P] [--attempt-file P] [--probe SEQ]...\n  mnemes-status receiver --data-dir P --home-device-id D --store-id S --stream-epoch N [--probe SEQ]...\n  mnemes-status join --before F --receiver F --after F [--format json|text] [--max-age-secs N]"
    );
    ExitCode::from(2)
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Default)]
struct Args {
    db: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    device: Option<String>,
    store: Option<String>,
    epoch: Option<u64>,
    watermark: Option<PathBuf>,
    attempt: Option<PathBuf>,
    probes: Vec<i64>,
    before: Option<PathBuf>,
    receiver: Option<PathBuf>,
    after: Option<PathBuf>,
    format: Option<String>,
    max_age: Option<i64>,
}

fn parse(rest: &[String]) -> Option<Args> {
    let mut a = Args::default();
    let mut i = 0;
    while i < rest.len() {
        let value = rest.get(i + 1)?.clone();
        match rest[i].as_str() {
            "--db" => a.db = Some(value.into()),
            "--data-dir" => a.data_dir = Some(value.into()),
            "--home-device-id" => a.device = Some(value),
            "--store-id" => a.store = Some(value),
            "--stream-epoch" => a.epoch = Some(value.parse().ok()?),
            "--watermark" => a.watermark = Some(value.into()),
            "--attempt-file" => a.attempt = Some(value.into()),
            "--probe" => a.probes.push(value.parse().ok()?),
            "--before" => a.before = Some(value.into()),
            "--receiver" => a.receiver = Some(value.into()),
            "--after" => a.after = Some(value.into()),
            "--format" => a.format = Some(value),
            "--max-age-secs" => a.max_age = Some(value.parse().ok()?),
            _ => return None,
        }
        i += 2;
    }
    if a.probes.len() > 8 {
        return None;
    }
    Some(a)
}

fn scope(a: &Args) -> Option<StreamScope> {
    Some(StreamScope {
        home_device_id: a.device.clone()?,
        store_id: a.store.clone()?,
        stream_epoch: a.epoch.filter(|e| *e > 0)?,
    })
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some((cmd, rest)) = argv.split_first() else {
        return usage();
    };
    let Some(args) = parse(rest) else {
        return usage();
    };
    match cmd.as_str() {
        "source" => {
            let (Some(db), Some(scope)) = (args.db.clone(), scope(&args)) else {
                return usage();
            };
            let home = std::env::var("HOME").unwrap_or_default();
            let watermark = args.watermark.clone().unwrap_or_else(|| {
                PathBuf::from(format!(
                    "{home}/.local/state/mnemes/fact-create-watermark.json"
                ))
            });
            let attempt = args
                .attempt
                .clone()
                .unwrap_or_else(|| attempt_path_for(&watermark));
            let report = source_report(&db, &scope, &watermark, &attempt, &args.probes, now());
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
            ExitCode::SUCCESS
        }
        "receiver" => {
            let (Some(dir), Some(scope)) = (args.data_dir.clone(), scope(&args)) else {
                return usage();
            };
            let report = receiver_report(&dir, &scope, &args.probes, now());
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
            ExitCode::SUCCESS
        }
        "join" => {
            let (Some(b), Some(r), Some(f)) = (&args.before, &args.receiver, &args.after) else {
                return usage();
            };
            let load = |p: &PathBuf| std::fs::read_to_string(p).ok();
            let (Some(b), Some(r), Some(f)) = (load(b), load(r), load(f)) else {
                eprintln!("cannot read a report file");
                return ExitCode::from(2);
            };
            let (Ok(before), Ok(receiver), Ok(after)) = (
                serde_json::from_str::<SourceReport>(&b),
                serde_json::from_str::<ReceiverReport>(&r),
                serde_json::from_str::<SourceReport>(&f),
            ) else {
                eprintln!("a report file is not valid for this version");
                return ExitCode::from(2);
            };
            let mut policy = Policy::default();
            if let Some(max) = args.max_age {
                policy.max_sample_age_secs = max;
            }
            let status = evaluate(&before, &receiver, &after, now(), &policy);
            if args.format.as_deref() == Some("text") {
                print!("{}", render_text(&status));
            } else {
                println!("{}", serde_json::to_string_pretty(&status).unwrap());
            }
            // Exit codes: 0 caught_up, 10 pending, 11 blocked, 12 unknown.
            ExitCode::from(match status.state {
                State::CaughtUp => 0,
                State::Pending => 10,
                State::Blocked => 11,
                State::Unknown => 12,
            })
        }
        _ => usage(),
    }
}
