use super::engine::PraxisEngine;
use crate::config::{PraxisConfig, WalSyncPolicy};
use crate::transactions::WriteBatch;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !predicate() {
        assert!(Instant::now() < deadline, "commit progress timed out");
        std::thread::yield_now();
    }
}

fn wait_for_admissions(engine: &PraxisEngine, expected: u64) {
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == expected
    });
}

fn engine() -> (tempfile::TempDir, PraxisConfig, PraxisEngine) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = PraxisConfig::new(dir.path());
    config.wal_sync_policy = WalSyncPolicy::GroupCommit;
    config.memtable_flush_threshold_bytes = usize::MAX;
    let engine = PraxisEngine::open(config.clone()).unwrap();
    (dir, config, engine)
}

#[test]
fn queued_concurrent_batches_share_one_commit_sync_and_recover() {
    let (_dir, config, engine) = engine();
    let writer = engine.inner.write_serialization.lock();
    let mut writers = Vec::new();
    for index in 0..8 {
        let writer_engine = engine.clone();
        writers.push(std::thread::spawn(move || {
            writer_engine
                .put(format!("key-{index}"), format!("value-{index}"))
                .unwrap()
        }));
        wait_until(|| {
            engine
                .inner
                .metrics
                .write_admissions
                .load(Ordering::Relaxed)
                == index + 1
        });
    }
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 8
    });
    assert_eq!(engine.snapshot().sequence, 0);
    drop(writer);
    let mut sequences: Vec<_> = writers
        .into_iter()
        .enumerate()
        .map(|(index, writer)| {
            let sequence = writer.join().unwrap();
            assert_eq!(sequence, index as u64 + 1, "FIFO publication sequence");
            sequence
        })
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=8).collect::<Vec<_>>());
    assert_eq!(
        engine.inner.metrics.commit_syncs.load(Ordering::Relaxed),
        1,
        "all requests admitted behind the writer lock must share the closed group sync"
    );
    assert_eq!(
        engine.inner.metrics.commit_batches.load(Ordering::Relaxed),
        8
    );
    drop(engine);
    let engine = PraxisEngine::open(config).unwrap();
    for index in 0..8 {
        assert_eq!(
            engine
                .get(format!("key-{index}"))
                .unwrap()
                .unwrap()
                .as_ref(),
            format!("value-{index}").as_bytes()
        );
    }
    assert_eq!(engine.snapshot().sequence, 8);
}

#[test]
fn synced_group_is_not_visible_or_complete_until_memtable_publication() {
    let (_dir, _config, engine) = engine();
    let memtable = engine.inner.memtable.write();
    let (sent, received) = std::sync::mpsc::channel();
    let writer = {
        let engine = engine.clone();
        std::thread::spawn(move || {
            sent.send(engine.put("pending", "value")).unwrap();
        })
    };
    wait_until(|| engine.inner.metrics.commit_syncs.load(Ordering::Acquire) == 1);
    assert_eq!(engine.snapshot().sequence, 0);
    assert!(received.try_recv().is_err());
    drop(memtable);
    assert_eq!(
        received
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap(),
        1
    );
    writer.join().unwrap();
    assert_eq!(engine.get("pending").unwrap().unwrap().as_ref(), b"value");
}

#[test]
fn conditional_requests_validate_in_fifo_order_and_fail_individually() {
    let (_dir, _config, engine) = engine();
    let writer = engine.inner.write_serialization.lock();
    let first = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.put("key", "first"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 1
    });
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"first"), "cas"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 2
    });
    let bad_cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"first"), "bad"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 3
    });
    let last = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.put("key", "last"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 4
    });
    drop(writer);
    assert_eq!(first.join().unwrap().unwrap(), 1);
    assert_eq!(cas.join().unwrap().unwrap(), 2);
    assert!(matches!(
        bad_cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(last.join().unwrap().unwrap(), 3);
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"last");
    assert_eq!(engine.inner.metrics.commit_syncs.load(Ordering::Relaxed), 3);
}

#[test]
fn cas_rejects_when_prior_regular_write_changes_expected_value() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let writer = engine.inner.write_serialization.lock();
    let ordinary = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.put("key", "ordinary"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 2
    });
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 3
    });
    drop(writer);

    assert_eq!(ordinary.join().unwrap().unwrap(), 2);
    assert!(matches!(
        cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"ordinary");
}

// The fixtures below reuse the merged #154 barrier pattern: the writer
// mutex is held externally so writers pause *before admission*, then are
// released in FIFO admission order. They do not pause inside the
// validate-to-publish window; indivisibility there rests on the leader
// holding `write_serialization` across validation, WAL sync, and
// publication (`engine.rs` `commit_closed_group`), recorded in the
// proof-obligation register for this ticket.

#[test]
fn cas_admitted_before_competing_put_succeeds_then_put_overwrites() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let writer = engine.inner.write_serialization.lock();
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_for_admissions(&engine, 2);
    let ordinary = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.put("key", "ordinary"))
    };
    wait_for_admissions(&engine, 3);
    drop(writer);

    // Serial order CAS -> Put: the CAS expectation is true at its
    // linearization point, and the later Put legitimately overwrites it.
    assert_eq!(cas.join().unwrap().unwrap(), 2);
    assert_eq!(ordinary.join().unwrap().unwrap(), 3);
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"ordinary");
}

#[test]
fn cas_rejects_when_prior_delete_changes_expected_value() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let writer = engine.inner.write_serialization.lock();
    let delete = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.delete("key"))
    };
    wait_for_admissions(&engine, 2);
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_for_admissions(&engine, 3);
    drop(writer);

    assert_eq!(delete.join().unwrap().unwrap(), 2);
    assert!(matches!(
        cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(engine.get("key").unwrap(), None);
    // After the Delete publishes, expecting absence succeeds.
    assert_eq!(
        engine
            .compare_and_swap("key", None, "after-delete")
            .unwrap(),
        3
    );
    assert_eq!(
        engine.get("key").unwrap().unwrap().as_ref(),
        b"after-delete"
    );
}

#[test]
fn cas_rejects_when_prior_merge_changes_expected_value() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let writer = engine.inner.write_serialization.lock();
    let merge = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.merge("default", "key", "+merged"))
    };
    wait_for_admissions(&engine, 2);
    let stale_cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "stale"))
    };
    wait_for_admissions(&engine, 3);
    let merged_cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed+merged"), "cas"))
    };
    wait_for_admissions(&engine, 4);
    drop(writer);

    assert_eq!(merge.join().unwrap().unwrap(), 2);
    assert!(matches!(
        stale_cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(merged_cas.join().unwrap().unwrap(), 3);
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"cas");
}

#[test]
fn cas_rejects_when_prior_atomic_batch_changes_expected_value() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let mut batch = WriteBatch::new();
    batch.put_default("key", "batched");
    batch.put_default("other", "other-value");

    let writer = engine.inner.write_serialization.lock();
    let batch_writer = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.write_batch(batch))
    };
    wait_for_admissions(&engine, 2);
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_for_admissions(&engine, 3);
    drop(writer);

    // The whole batch publishes at one sequence before the CAS validates.
    assert_eq!(batch_writer.join().unwrap().unwrap(), 2);
    assert!(matches!(
        cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"batched");
    assert_eq!(
        engine.get("other").unwrap().unwrap().as_ref(),
        b"other-value"
    );
    assert_eq!(
        engine
            .compare_and_swap("key", Some(b"batched"), "cas")
            .unwrap(),
        3
    );
}

#[test]
fn cas_reopen_returns_fifo_winner() {
    let (_dir, config, engine) = engine();
    engine.put("key", "seed").unwrap();

    let writer = engine.inner.write_serialization.lock();
    let ordinary = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.put("key", "ordinary"))
    };
    wait_for_admissions(&engine, 2);
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_for_admissions(&engine, 3);
    drop(writer);

    assert_eq!(ordinary.join().unwrap().unwrap(), 2);
    assert!(matches!(
        cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    drop(engine);

    let engine = PraxisEngine::open(config.clone()).unwrap();
    assert_eq!(engine.snapshot().sequence, 2);
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"ordinary");
    // The stale expectation still fails after reopen; the published
    // expectation succeeds and that CAS value survives a second reopen.
    assert!(matches!(
        engine.compare_and_swap("key", Some(b"seed"), "stale"),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(
        engine
            .compare_and_swap("key", Some(b"ordinary"), "cas")
            .unwrap(),
        3
    );
    drop(engine);

    let engine = PraxisEngine::open(config).unwrap();
    assert_eq!(engine.snapshot().sequence, 3);
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"cas");
}

#[test]
fn cas_rejects_when_prior_optimistic_commit_changes_expected_value() {
    let (_dir, _config, engine) = engine();
    engine.put("key", "seed").unwrap();

    // Direction 1: Optimistic commit admitted before the CAS.
    let mut optimistic = engine.begin_transaction();
    optimistic.put("key", "optimistic");
    let writer = engine.inner.write_serialization.lock();
    let optimistic_commit = std::thread::spawn(move || optimistic.commit());
    wait_for_admissions(&engine, 2);
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"seed"), "cas"))
    };
    wait_for_admissions(&engine, 3);
    drop(writer);

    assert_eq!(optimistic_commit.join().unwrap().unwrap(), 2);
    assert!(matches!(
        cas.join().unwrap(),
        Err(crate::errors::PraxisError::CompareAndSwapFailed)
    ));
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"optimistic");

    // Direction 2 (inverse cross-condition): CAS admitted before an
    // optimistic commit whose write set overlaps the CAS key. The
    // optimistic commit must conflict and publish nothing.
    let mut optimistic = engine.begin_transaction();
    optimistic.put("key", "optimistic-2");
    let writer = engine.inner.write_serialization.lock();
    let cas = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.compare_and_swap("key", Some(b"optimistic"), "cas"))
    };
    wait_for_admissions(&engine, 4);
    let optimistic_commit = std::thread::spawn(move || optimistic.commit());
    wait_for_admissions(&engine, 5);
    drop(writer);

    assert_eq!(cas.join().unwrap().unwrap(), 3);
    assert!(matches!(
        optimistic_commit.join().unwrap(),
        Err(crate::errors::PraxisError::TransactionConflict { cf, key })
            if cf == "default" && key == "key"
    ));
    assert_eq!(engine.get("key").unwrap().unwrap().as_ref(), b"cas");
    assert_eq!(engine.snapshot().sequence, 3);
}

#[test]
fn optimistic_conflict_reports_first_key_and_publishes_nothing() {
    let (_dir, config, engine) = engine();
    engine.put("a", "seed-a").unwrap();
    engine.put("b", "seed-b").unwrap();

    // Snapshot barrier: the transaction pins sequence 2 before staging.
    let mut transaction = engine.begin_transaction();
    transaction.put("a", "txn-a");
    transaction.put("b", "txn-b");
    transaction.put("c", "txn-c");

    // Both staged keys `a` and `b` change externally; `c` does not.
    engine.put("a", "external-a").unwrap();
    engine.put("b", "external-b").unwrap();

    // Validation walks the write set in batch order, so the first
    // conflicting key is reported deterministically.
    assert!(matches!(
        transaction.commit(),
        Err(crate::errors::PraxisError::TransactionConflict { cf, key })
            if cf == "default" && key == "a"
    ));

    // Nothing was published: external values stand and the untouched
    // staged key `c` is absent, also after reopen.
    assert_eq!(engine.get("a").unwrap().unwrap().as_ref(), b"external-a");
    assert_eq!(engine.get("b").unwrap().unwrap().as_ref(), b"external-b");
    assert_eq!(engine.get("c").unwrap(), None);
    assert_eq!(engine.snapshot().sequence, 4);
    drop(engine);
    let engine = PraxisEngine::open(config).unwrap();
    assert_eq!(engine.get("a").unwrap().unwrap().as_ref(), b"external-a");
    assert_eq!(engine.get("b").unwrap().unwrap().as_ref(), b"external-b");
    assert_eq!(engine.get("c").unwrap(), None);
}

/// Pins current policy pending D1 owner decision: optimistic validation
/// is write-write OCC only (`validate_transaction_conflicts` checks the
/// staged write set; `OptimisticTransaction::get` records no read set).
/// A transaction that read a key changed externally, but whose write set
/// is disjoint from that key, commits. This test asserts the observed
/// current behavior only; it does NOT assert serializable intent.
#[test]
fn optimistic_disjoint_read_commits_under_current_write_write_policy_pending_d1() {
    let (_dir, _config, engine) = engine();
    engine.put("read-key", "a0").unwrap();
    engine.put("write-key", "b0").unwrap();

    let mut transaction = engine.begin_transaction();
    assert_eq!(
        transaction.get("read-key").unwrap().unwrap().as_ref(),
        b"a0"
    );
    transaction.put("write-key", "b-txn");

    // External change to the read key only (write set stays disjoint).
    engine.put("read-key", "a1").unwrap();

    assert_eq!(transaction.commit().unwrap(), 4);
    assert_eq!(engine.get("write-key").unwrap().unwrap().as_ref(), b"b-txn");
    assert_eq!(engine.get("read-key").unwrap().unwrap().as_ref(), b"a1");
}

#[test]
fn optimistic_conflicts_and_pins_survive_queued_commit() {
    let (_dir, _config, engine) = engine();
    let mut first = engine.begin_transaction();
    let mut second = engine.begin_transaction();
    first.put("key", "first");
    second.put("key", "second");
    let writer = engine.inner.write_serialization.lock();
    let first = std::thread::spawn(move || first.commit());
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 1
    });
    let second = std::thread::spawn(move || second.commit());
    wait_until(|| {
        engine
            .inner
            .metrics
            .write_admissions
            .load(Ordering::Relaxed)
            == 2
    });
    assert_eq!(engine.inner.snapshots.pinned_count(), 2);
    drop(writer);
    assert_eq!(first.join().unwrap().unwrap(), 1);
    assert!(matches!(
        second.join().unwrap(),
        Err(crate::errors::PraxisError::TransactionConflict { .. })
    ));
    assert_eq!(engine.inner.snapshots.pinned_count(), 0);
}

#[test]
fn sync_policies_and_rotation_flush_gc_keep_acknowledged_prefix() {
    for policy in [
        WalSyncPolicy::EveryBatch,
        WalSyncPolicy::GroupCommit,
        WalSyncPolicy::Never,
    ] {
        let _dir = tempfile::tempdir().unwrap();
        let mut config = PraxisConfig::new(_dir.path());
        config.wal_sync_policy = policy;
        config.wal_segment_size = config.page_size;
        let engine = PraxisEngine::open(config.clone()).unwrap();
        for index in 0..20 {
            engine
                .put(format!("key-{index}"), vec![index as u8; 1024])
                .unwrap();
        }
        assert_eq!(
            engine.inner.metrics.commit_syncs.load(Ordering::Relaxed),
            if matches!(policy, WalSyncPolicy::Never) {
                0
            } else {
                20
            }
        );
        engine.flush().unwrap();
        engine.garbage_collect().unwrap();
        drop(engine);
        let engine = PraxisEngine::open(config).unwrap();
        assert_eq!(engine.snapshot().sequence, 20);
        for index in 0..20 {
            assert_eq!(
                engine
                    .get(format!("key-{index}"))
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                vec![index as u8; 1024]
            );
        }
    }
}

#[test]
fn sequence_exhaustion_rejects_before_wal_and_does_not_poison() {
    let (_dir, _config, engine) = engine();
    engine.inner.snapshots.observe(u64::MAX - 1);
    assert_eq!(engine.put("last", "value").unwrap(), u64::MAX);
    assert!(matches!(
        engine.put("overflow", "x"),
        Err(crate::errors::PraxisError::WriteStalled { .. })
    ));
    assert!(engine.inner.group_commit.ensure_writable().is_ok());
    assert_eq!(engine.inner.metrics.commit_syncs.load(Ordering::Relaxed), 1);
    assert_eq!(engine.get("last").unwrap().unwrap().as_ref(), b"value");
}

#[test]
fn oversized_core_request_commits_as_singleton_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = PraxisConfig::new(dir.path());
    config.wal_sync_policy = WalSyncPolicy::GroupCommit;
    config.wal_segment_size = config.page_size;
    config.memtable_flush_threshold_bytes = usize::MAX;
    let engine = PraxisEngine::open(config.clone()).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
    let workers: Vec<_> = [("oversized", config.wal_segment_size * 2), ("small", 1)]
        .into_iter()
        .map(|(key, size)| {
            let engine = engine.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                engine.put(key, vec![42; size]).unwrap();
            })
        })
        .collect();
    barrier.wait();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(
        engine.inner.metrics.commit_groups.load(Ordering::Relaxed),
        2
    );
    assert_eq!(engine.inner.metrics.commit_syncs.load(Ordering::Relaxed), 2);
    assert!(engine.inner.manifest.lock().active_wal_id > 1);
    drop(engine);
    let engine = PraxisEngine::open(config.clone()).unwrap();
    assert_eq!(engine.snapshot().sequence, 2);
    assert_eq!(
        engine.get("oversized").unwrap().unwrap().as_ref(),
        vec![42; config.wal_segment_size * 2]
    );
    assert_eq!(engine.get("small").unwrap().unwrap().as_ref(), &[42]);
}
