//! A permanent failure of the destination is fatal, not retried forever.
//!
//! `run_consumer_loop` is `pub(crate)` (its own unit tests are in consumer.rs), so these go through
//! the public `drain_and_shutdown`: it calls the same `process_commit_queue` that the live loop and
//! its SIGTERM path (`wait_for_producer` -> `drain_and_shutdown`) use.
use async_trait::async_trait;
use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, PreCommitHook};
use pg2any_lib::error::{CdcError, Result};
use pg2any_lib::lsn_tracker::{LsnTracker, SharedLsnFeedback};
use pg2any_lib::transaction_manager::{PendingTransactionFile, TransactionManager};
use pg2any_lib::types::{DestinationType, Lsn};
use pg2any_lib::MetricsCollectorTrait;
use pg2any_lib::{ConsumerSettings, GROUP_COMMIT_MAX_TXNS};
use pg_walstream::{ChangeEvent, ColumnValue, RowData};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// Fails every SQL batch with the error `make` builds; counts the attempts.
struct AlwaysFails {
    attempts: Arc<AtomicUsize>,
    make: fn() -> CdcError,
}

#[async_trait]
impl DestinationHandler for AlwaysFails {
    async fn connect(&mut self, _connection_string: &str) -> Result<()> {
        Ok(())
    }

    fn set_schema_mappings(&mut self, _mappings: HashMap<String, String>) {}

    async fn execute_sql_batch_with_hook(
        &mut self,
        _commands: &[String],
        _pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err((self.make)())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

async fn commit_named(
    manager: &Arc<TransactionManager>,
    tx_id: u32,
    lsn: u64,
    name: &str,
) -> PendingTransactionFile {
    manager
        .begin_transaction(tx_id, Utc::now(), "normal")
        .await
        .unwrap();
    let data = RowData::from_pairs(vec![
        ("id", ColumnValue::text(&tx_id.to_string())),
        ("name", ColumnValue::text(name)),
    ]);
    manager
        .append_event(
            tx_id,
            &ChangeEvent::insert("public", "test", 1, data, Lsn::from(lsn)),
        )
        .await
        .unwrap();
    manager.flush_all_buffers().await.unwrap();
    let (file_path, metadata) = manager
        .commit_transaction(tx_id, Some(Lsn(lsn)))
        .await
        .unwrap();
    PendingTransactionFile {
        file_path,
        metadata,
    }
}

async fn manager(dir: &TempDir) -> Arc<TransactionManager> {
    Arc::new(
        TransactionManager::new(dir.path(), DestinationType::MySQL, None, 64 * 1024 * 1024)
            .await
            .unwrap(),
    )
}

/// How long the drain is given. The backoff is 2 s, 4 s, 8 s, 16 s, then 30 s: in this window a
/// destination that always fails with a retryable error is attempted at t = 0, 2, 6, 14.
const WINDOW: Duration = Duration::from_secs(25);

struct Drained {
    /// `None`: still running when the window ended.
    outcome: Option<Result<()>>,
    attempts: usize,
    elapsed: Duration,
    pending_files: usize,
    flush_lsn: u64,
}

async fn drain_against(make: fn() -> CdcError) -> Drained {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let pending = commit_named(&manager, 1, 1000, "row-1").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut destination: Box<dyn DestinationHandler> = Box::new(AlwaysFails {
        attempts: attempts.clone(),
        make,
    });

    let mut queue = BinaryHeap::new();
    queue.push(Reverse(pending));
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let lsn_file = dir.path().join("lsn");
    let (lsn_tracker, _) = LsnTracker::new_with_load(Some(lsn_file.to_str().unwrap())).await;
    let settings = ConsumerSettings {
        batch_size: 1000,
        group_commit_max_txns: GROUP_COMMIT_MAX_TXNS,
    };

    let started = Instant::now();
    let outcome = tokio::time::timeout(
        WINDOW,
        pg2any_lib::drain_and_shutdown(
            &mut queue,
            &mut receiver,
            &manager,
            &mut destination,
            &lsn_tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            &settings,
            &SharedLsnFeedback::new_shared(),
        ),
    )
    .await
    .ok();
    Drained {
        outcome,
        attempts: attempts.load(Ordering::SeqCst),
        elapsed: started.elapsed(),
        pending_files: manager.list_pending_transactions().await.unwrap().len(),
        flush_lsn: lsn_tracker.get(),
    }
}

/// A destination error that the library itself classifies as permanent: tried once, then the
/// drain ends with that error and the transaction stays for the next start.
#[tokio::test]
async fn shutdown_drain_returns_on_a_permanent_destination_error() {
    let permanent = || CdcError::Config("column `nope` does not exist at the destination".into());
    assert!(permanent().is_permanent() && !permanent().is_transient());

    let drained = drain_against(permanent).await;

    let outcome = drained.outcome.unwrap_or_else(|| {
        panic!(
            "drain_and_shutdown still running after {:?}: {} attempts of a permanent error",
            drained.elapsed, drained.attempts
        )
    });
    let err = outcome.expect_err("a permanent failure must be reported, not swallowed");
    assert!(err.is_permanent(), "{err}");
    assert_eq!(drained.attempts, 1, "a permanent error is not retried");
    assert_eq!(
        drained.pending_files, 1,
        "its files stay for the next start"
    );
    assert_eq!(drained.flush_lsn, 0, "the position never skips it");
}

/// A poison message: a Kafka record the producer or broker refuses for its size is refused again
/// on every attempt.
#[cfg(feature = "kafka")]
#[tokio::test]
async fn shutdown_drain_returns_on_a_poison_message() {
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    let poison = || {
        CdcError::Kafka(KafkaError::MessageProduction(
            RDKafkaErrorCode::MessageSizeTooLarge,
        ))
    };

    let drained = drain_against(poison).await;

    let outcome = drained.outcome.unwrap_or_else(|| {
        panic!(
            "drain_and_shutdown still running after {:?}: {} attempts at a poison message",
            drained.elapsed, drained.attempts
        )
    });
    assert!(outcome.expect_err("reported").is_permanent());
    assert_eq!(drained.attempts, 1);
    assert_eq!(drained.pending_files, 1);
}

/// Control: an error that is not classified stays retryable (the drain keeps going).
#[tokio::test]
async fn an_unclassified_error_is_still_retried() {
    let unknown = || CdcError::generic("something odd at the destination");
    assert!(!unknown().is_permanent());

    let drained = tokio::time::timeout(Duration::from_secs(5), drain_against(unknown)).await;

    assert!(
        drained.is_err(),
        "the drain gave up on an error nobody classified as permanent"
    );
}

/// Applies a batch unless one of its statements mentions "poison", which fails permanently.
struct PoisonAware {
    log: Arc<Mutex<Vec<(usize, bool)>>>,
}

#[async_trait]
impl DestinationHandler for PoisonAware {
    async fn connect(&mut self, _connection_string: &str) -> Result<()> {
        Ok(())
    }

    fn set_schema_mappings(&mut self, _mappings: HashMap<String, String>) {}

    async fn execute_sql_batch_with_hook(
        &mut self,
        commands: &[String],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        let ok = !commands.iter().any(|c| c.contains("poison"));
        self.log.lock().unwrap().push((commands.len(), ok));
        if !ok {
            return Err(CdcError::Config("rejected by the destination".into()));
        }
        if let Some(hook) = pre_commit_hook {
            hook().await?;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Three queued transactions form one group; the middle one is a poison. The group fails, the
/// one-by-one retry applies the first, stops at the poison and never touches the third: the
/// position ends at the first, and the poison and everything after it stay on disk in order.
#[tokio::test]
async fn a_permanent_failure_inside_a_group_stops_after_the_members_before_it() {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let first = commit_named(&manager, 1, 1000, "fine").await;
    let poison = commit_named(&manager, 2, 2000, "poison").await;
    let third = commit_named(&manager, 3, 3000, "fine").await;
    let (first_file, poison_file, third_file) = (
        first.file_path.clone(),
        poison.file_path.clone(),
        third.file_path.clone(),
    );
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut destination: Box<dyn DestinationHandler> = Box::new(PoisonAware { log: log.clone() });

    let mut queue = BinaryHeap::new();
    for tx in [first, poison, third] {
        queue.push(Reverse(tx));
    }
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let lsn_file = dir.path().join("lsn");
    let (lsn_tracker, _) = LsnTracker::new_with_load(Some(lsn_file.to_str().unwrap())).await;

    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        pg2any_lib::drain_and_shutdown(
            &mut queue,
            &mut receiver,
            &manager,
            &mut destination,
            &lsn_tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            &ConsumerSettings {
                batch_size: 1000,
                group_commit_max_txns: GROUP_COMMIT_MAX_TXNS,
            },
            &SharedLsnFeedback::new_shared(),
        ),
    )
    .await
    .expect("the drain must end at the permanent failure");

    assert!(outcome.expect_err("reported").is_permanent());
    assert_eq!(
        *log.lock().unwrap(),
        vec![(3, false), (1, true), (1, false)],
        "the group, the first alone, the poison alone: the third is never attempted"
    );
    assert_eq!(
        lsn_tracker.get(),
        1000,
        "the position stops before the poison"
    );
    assert!(!first_file.exists());
    assert!(poison_file.exists() && third_file.exists());
}

/// Control: a transient error that heals is retried and the drain finishes (the behaviour that
/// must stay).
#[tokio::test]
async fn control_a_transient_error_is_retried_until_it_heals() {
    struct HealsAfter(Arc<AtomicUsize>);
    #[async_trait]
    impl DestinationHandler for HealsAfter {
        async fn connect(&mut self, _c: &str) -> Result<()> {
            Ok(())
        }
        fn set_schema_mappings(&mut self, _m: HashMap<String, String>) {}
        async fn execute_sql_batch_with_hook(
            &mut self,
            _commands: &[String],
            pre_commit_hook: Option<PreCommitHook>,
        ) -> Result<()> {
            if self.0.fetch_add(1, Ordering::SeqCst) < 2 {
                return Err(CdcError::TransientConnection("connection reset".into()));
            }
            if let Some(hook) = pre_commit_hook {
                hook().await?;
            }
            Ok(())
        }
        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let pending = commit_named(&manager, 1, 1000, "row-1").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut destination: Box<dyn DestinationHandler> = Box::new(HealsAfter(attempts.clone()));
    let mut queue = BinaryHeap::new();
    queue.push(Reverse(pending));
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let lsn_file = dir.path().join("lsn");
    let (lsn_tracker, _) = LsnTracker::new_with_load(Some(lsn_file.to_str().unwrap())).await;

    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        pg2any_lib::drain_and_shutdown(
            &mut queue,
            &mut receiver,
            &manager,
            &mut destination,
            &lsn_tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            &ConsumerSettings {
                batch_size: 1000,
                group_commit_max_txns: GROUP_COMMIT_MAX_TXNS,
            },
            &SharedLsnFeedback::new_shared(),
        ),
    )
    .await;

    finished.expect("finished in time").expect("applied");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(lsn_tracker.get(), 1000);
}
