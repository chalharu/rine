//! Mirror-workload benchmarks for the SQLite backend.
//!
//! Shape reproduces what `etcdctl make-mirror` sends: a first run of
//! sequential unconditional puts (fresh keys), a second run overwriting the
//! same keys (existing-key path), single-key deletes, and the batched
//! equivalents (one multi-event commit, [`Backend::commit_batch`]). The
//! single-round-trip [`Backend::put_one`] / [`delete_one`] path is measured
//! alongside the fetch-then-commit path it replaces for solo writes.
//!
//! The tests always assert functional equivalence (same final rows whichever
//! path commits them) and log wall-clock measurements (`--nocapture` to see
//! them). Timing budgets are opt-in via `RINE_MIRROR_PERF_BUDGET_MS`: when
//! set, the batched phases must finish within that many milliseconds,
//! otherwise the timing is log-only so shared CI runners never flake.

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use rine_etcd::backend::{Backend, Event, KeyValue, ListOptions, PutOneRequest, ReadSet};
use rine_store_sqlite::{SqliteBackend, SqliteDb};

const KEYS: usize = 500;
const FILE_KEYS: usize = 50;

fn value_1k(i: usize) -> Bytes {
    // Deterministic 1KiB value, varying per key index (mirrors the e2e
    // performance fixture's value size).
    let mut v = vec![0u8; 1024];
    let tag = format!("val-{i}-");
    v[..tag.len()].copy_from_slice(tag.as_bytes());
    for (j, b) in v.iter_mut().enumerate() {
        *b ^= (j & 0xff) as u8;
    }
    Bytes::from(v)
}

fn keys(prefix: &str, n: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| format!("{prefix}/{i:05}").into_bytes())
        .collect()
}

async fn mem_backend() -> SqliteBackend {
    let db = SqliteDb::open_in_memory().unwrap();
    let b = SqliteBackend::new(Arc::new(db));
    b.initialize().await.unwrap();
    b
}

/// Mirror-shaped unconditional put: predecessor fetch via `list`, then an
/// unguarded single-event commit — exactly what the KV layer builds for a
/// plain `Put` (no compares, no `prev_kv` request).
async fn mirror_put(b: &SqliteBackend, key: &[u8], value: Bytes) -> i64 {
    let (_, rows, _) = b.list(key, None, ListOptions::default()).await.unwrap();
    let prev = rows.into_iter().next();
    let rev = b.current_revision().await + 1;
    let key_b = Bytes::copy_from_slice(key);
    b.commit(
        ReadSet::default(),
        vec![Event {
            revision: rev,
            key: key_b.clone(),
            deleted: false,
            kv: Some(KeyValue {
                key: key_b,
                value,
                create_revision: prev.as_ref().map_or(rev, |kv| kv.create_revision),
                mod_revision: rev,
                version: prev.as_ref().map_or(1, |kv| kv.version + 1),
                lease: 0,
            }),
            prev_kv: prev,
        }],
    )
    .await
    .unwrap()
}

async fn mirror_delete(b: &SqliteBackend, key: &[u8]) {
    let (_, rows, _) = b.list(key, None, ListOptions::default()).await.unwrap();
    let Some(prev) = rows.into_iter().next() else {
        return;
    };
    let rev = b.current_revision().await + 1;
    b.commit(
        ReadSet::default(),
        vec![Event {
            revision: rev,
            key: Bytes::copy_from_slice(key),
            deleted: true,
            kv: None,
            prev_kv: Some(prev),
        }],
    )
    .await
    .unwrap();
}

/// Single-round-trip unconditional put over [`Backend::put_one`]: the
/// fetch-then-commit above folded into one commit unit.
async fn mirror_put_one(b: &SqliteBackend, key: &[u8], value: Bytes) {
    b.put_one(PutOneRequest {
        key: Bytes::copy_from_slice(key),
        value,
        lease: 0,
        ignore_value: false,
        ignore_lease: false,
        want_prev_kv: false,
    })
    .await
    .unwrap();
}

/// Single-round-trip unconditional delete over [`Backend::delete_one`].
async fn mirror_delete_one(b: &SqliteBackend, key: &[u8]) {
    b.delete_one(Bytes::copy_from_slice(key), false)
        .await
        .unwrap();
}

async fn expect_live(b: &SqliteBackend, key: &[u8], value: &[u8], version: i64) {
    let (_, rows, count) = b.list(key, None, ListOptions::default()).await.unwrap();
    assert_eq!(count, 1);
    assert_eq!(rows[0].value, Bytes::copy_from_slice(value));
    assert_eq!(rows[0].version, version);
}

/// Optional wall-clock budget (milliseconds) for the batched phases, read
/// from `RINE_MIRROR_PERF_BUDGET_MS`. Unset (the default) means log-only.
fn budget_ms() -> Option<u128> {
    std::env::var("RINE_MIRROR_PERF_BUDGET_MS")
        .ok()
        .and_then(|v| v.parse().ok())
}

fn check_budget(label: &str, elapsed: std::time::Duration) {
    match budget_ms() {
        Some(budget) => assert!(
            elapsed.as_millis() <= budget,
            "{label} took {elapsed:?}, over budget {budget}ms"
        ),
        None => println!("{label}: {elapsed:?} (no budget set, log-only)"),
    }
}

#[tokio::test]
async fn mirror_second_run_overwrites_and_deletes() {
    let b = mem_backend().await;
    let ks = keys("mirror/perf", KEYS);

    // First run: fresh keys.
    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put(&b, k, value_1k(i)).await;
    }
    let fresh = start.elapsed();
    println!(
        "fresh puts: {KEYS} x 1KiB in {fresh:?} ({:?}/op)",
        fresh / KEYS as u32
    );
    expect_live(&b, &ks[0], &value_1k(0), 1).await;

    // Second run: overwrites of the same keys (the slow path in the report).
    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put(&b, k, value_1k(i + KEYS)).await;
    }
    let overwrite = start.elapsed();
    println!(
        "overwrite puts: {KEYS} x 1KiB in {overwrite:?} ({:?}/op, ratio {:.2}x)",
        overwrite / KEYS as u32,
        overwrite.as_secs_f64() / fresh.as_secs_f64(),
    );
    expect_live(&b, &ks[0], &value_1k(KEYS), 2).await;

    // Deletes of the same keys.
    let start = Instant::now();
    for k in &ks {
        mirror_delete(&b, k).await;
    }
    let dels = start.elapsed();
    println!("deletes: {KEYS} in {dels:?} ({:?}/op)", dels / KEYS as u32);
    let (_, rows, count) = b.list(&ks[0], None, ListOptions::default()).await.unwrap();
    assert!(rows.is_empty() && count == 0);
}

#[tokio::test]
async fn mirror_batching_amortizes_commits() {
    let ks = keys("mirror/batch", KEYS);

    // Baseline: sequential solo commits.
    let solo = mem_backend().await;
    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put(&solo, k, value_1k(i)).await;
    }
    let solo_elapsed = start.elapsed();

    // One multi-event commit for the same keys (what a batched Txn builds).
    let batched = mem_backend().await;
    let start = Instant::now();
    let rev = batched.current_revision().await + 1;
    let events = ks
        .iter()
        .enumerate()
        .map(|(i, k)| {
            let kb = Bytes::copy_from_slice(k);
            Event {
                revision: rev,
                key: kb.clone(),
                deleted: false,
                kv: Some(KeyValue {
                    key: kb,
                    value: value_1k(i),
                    create_revision: rev,
                    mod_revision: rev,
                    version: 1,
                    lease: 0,
                }),
                prev_kv: None,
            }
        })
        .collect();
    batched.commit(ReadSet::default(), events).await.unwrap();
    let single_commit = start.elapsed();

    // Same final state either way.
    for (i, k) in ks.iter().enumerate() {
        expect_live(&batched, k, &value_1k(i), 1).await;
        expect_live(&solo, k, &value_1k(i), 1).await;
    }
    println!(
        "solo {KEYS} commits: {solo_elapsed:?} ({:?}/op)",
        solo_elapsed / KEYS as u32
    );
    println!(
        "single {KEYS}-event commit: {single_commit:?} ({:.1}x faster)",
        solo_elapsed.as_secs_f64() / single_commit.as_secs_f64()
    );
    check_budget("single-commit batch", single_commit);

    // Overwrites via one commit_batch unit (what group commit does for
    // contending writers).
    let rev = solo.current_revision().await + 1;
    let mut batches = Vec::with_capacity(KEYS);
    for (i, k) in ks.iter().enumerate() {
        let (_, rows, _) = solo.list(k, None, ListOptions::default()).await.unwrap();
        let prev = rows.into_iter().next().unwrap();
        let kb = Bytes::copy_from_slice(k);
        batches.push((
            ReadSet::default(),
            vec![Event {
                revision: rev,
                key: kb.clone(),
                deleted: false,
                kv: Some(KeyValue {
                    key: kb,
                    value: value_1k(i + KEYS),
                    create_revision: prev.create_revision,
                    mod_revision: rev,
                    version: prev.version + 1,
                    lease: 0,
                }),
                prev_kv: Some(prev),
            }],
        ));
    }
    let start = Instant::now();
    let results = solo.commit_batch(batches).await;
    let grouped = start.elapsed();
    assert!(results.iter().all(|r| r.is_ok()));
    println!(
        "commit_batch {KEYS} overwrites: {grouped:?} ({:?}/op)",
        grouped / KEYS as u32
    );
    check_budget("commit_batch overwrites", grouped);
    expect_live(&solo, &ks[0], &value_1k(KEYS), 2).await;
}

#[tokio::test]
async fn mirror_batching_on_durable_file() {
    // Durable (fsync-per-commit) variant on a small key count: each solo
    // commit pays a COMMIT while the batch pays one for all keys.
    let path = std::env::temp_dir().join(format!(
        "rine-mirror-perf-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_file(&path);
    let db = SqliteDb::open(&path).unwrap();
    let b = SqliteBackend::new(Arc::new(db));
    b.initialize().await.unwrap();
    let ks = keys("mirror/file", FILE_KEYS);

    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put(&b, k, value_1k(i)).await;
    }
    let solo_elapsed = start.elapsed();

    let rev = b.current_revision().await + 1;
    let mut batches = Vec::with_capacity(FILE_KEYS);
    for (i, k) in ks.iter().enumerate() {
        let (_, rows, _) = b.list(k, None, ListOptions::default()).await.unwrap();
        let prev = rows.into_iter().next().unwrap();
        let kb = Bytes::copy_from_slice(k);
        batches.push((
            ReadSet::default(),
            vec![Event {
                revision: rev,
                key: kb.clone(),
                deleted: false,
                kv: Some(KeyValue {
                    key: kb,
                    value: value_1k(i + FILE_KEYS),
                    create_revision: prev.create_revision,
                    mod_revision: rev,
                    version: prev.version + 1,
                    lease: 0,
                }),
                prev_kv: Some(prev),
            }],
        ));
    }
    let start = Instant::now();
    let results = b.commit_batch(batches).await;
    let grouped = start.elapsed();
    assert!(results.iter().all(|r| r.is_ok()));

    println!(
        "file solo {FILE_KEYS} overwrites: {solo_elapsed:?} ({:?}/op)",
        solo_elapsed / FILE_KEYS as u32
    );
    println!(
        "file commit_batch {FILE_KEYS} overwrites: {grouped:?} ({:.1}x faster)",
        solo_elapsed.as_secs_f64() / grouped.as_secs_f64()
    );
    check_budget("file commit_batch overwrites", grouped);

    drop(b);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn mirror_single_roundtrip_put_and_delete() {
    // Same three phases as `mirror_second_run_overwrites_and_deletes`, but
    // through the single-round-trip put_one/delete_one path. Revisions,
    // versions, and tombstones must chain exactly like the fetch-then-commit
    // path, including mixing the two APIs on one key.
    let ks = keys("mirror/one", KEYS);
    let b = mem_backend().await;

    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put_one(&b, k, value_1k(i)).await;
    }
    let fresh = start.elapsed();
    println!(
        "put_one fresh: {KEYS} x 1KiB in {fresh:?} ({:?}/op)",
        fresh / KEYS as u32
    );
    expect_live(&b, &ks[0], &value_1k(0), 1).await;

    let start = Instant::now();
    for (i, k) in ks.iter().enumerate() {
        mirror_put_one(&b, k, value_1k(i + KEYS)).await;
    }
    let overwrite = start.elapsed();
    println!(
        "put_one overwrite: {KEYS} x 1KiB in {overwrite:?} ({:?}/op, ratio {:.2}x)",
        overwrite / KEYS as u32,
        overwrite.as_secs_f64() / fresh.as_secs_f64(),
    );
    expect_live(&b, &ks[0], &value_1k(KEYS), 2).await;

    // Mix APIs on one key: commit-path update sees put_one's version chain.
    let (_, rows, _) = b.list(&ks[1], None, ListOptions::default()).await.unwrap();
    let prev = rows.into_iter().next().unwrap();
    assert_eq!(prev.version, 2);
    mirror_put(&b, &ks[1], value_1k(KEYS + 1)).await;
    expect_live(&b, &ks[1], &value_1k(KEYS + 1), 3).await;
    let (_, rows, _) = b.list(&ks[1], None, ListOptions::default()).await.unwrap();
    assert_eq!(
        rows.into_iter().next().unwrap().create_revision,
        prev.create_revision
    );

    let start = Instant::now();
    for k in &ks {
        mirror_delete_one(&b, k).await;
    }
    let dels = start.elapsed();
    println!(
        "delete_one: {KEYS} in {dels:?} ({:?}/op)",
        dels / KEYS as u32
    );
    let (_, rows, count) = b.list(&ks[0], None, ListOptions::default()).await.unwrap();
    assert!(rows.is_empty() && count == 0);
    // Deleting again is a no-op at the same revision.
    let cur = b.current_revision().await;
    mirror_delete_one(&b, &ks[0]).await;
    assert_eq!(b.current_revision().await, cur);
}
