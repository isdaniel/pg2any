//! LSN persistence: transaction files are deleted only after the LSN covering them is durable.
//!
//! * `record_applied_lsn` retries a failing LSN write (never the already committed batch) and,
//!   cancelled meanwhile, gives up with the files still in place.
//! * `LsnTracker::persist_async` syncs the temp file before the rename and the directory after.
use async_trait::async_trait;
use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, PreCommitHook};
use pg2any_lib::error::Result;
use pg2any_lib::lsn_tracker::{LsnTracker, SharedLsnFeedback};
use pg2any_lib::transaction_manager::{PendingTransactionFile, TransactionManager};
use pg2any_lib::types::{DestinationType, Lsn};
use pg2any_lib::MetricsCollectorTrait;
use pg2any_lib::{ConsumerSettings, GROUP_COMMIT_MAX_TXNS};
use pg_walstream::{ChangeEvent, ColumnValue, RowData};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

struct AlwaysOk;

#[async_trait]
impl DestinationHandler for AlwaysOk {
    async fn connect(&mut self, _c: &str) -> Result<()> {
        Ok(())
    }
    fn set_schema_mappings(&mut self, _m: HashMap<String, String>) {}
    async fn execute_sql_batch_with_hook(
        &mut self,
        _commands: &[String],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        if let Some(hook) = pre_commit_hook {
            hook().await?;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

async fn committed_tx(
    manager: &Arc<TransactionManager>,
    tx_id: u32,
    lsn: u64,
) -> PendingTransactionFile {
    manager
        .begin_transaction(tx_id, Utc::now(), "normal")
        .await
        .unwrap();
    let data = RowData::from_pairs(vec![
        ("id", ColumnValue::text(&tx_id.to_string())),
        ("name", ColumnValue::text("row")),
    ]);
    manager
        .append_event(
            tx_id,
            &ChangeEvent::insert("public", "t", 1, data, Lsn::from(lsn)),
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

async fn drain_one(
    manager: &Arc<TransactionManager>,
    tx: PendingTransactionFile,
    tracker: &Arc<LsnTracker>,
    feedback: &Arc<SharedLsnFeedback>,
    group: usize,
) {
    let mut queue = BinaryHeap::new();
    queue.push(Reverse(tx));
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let mut dest: Box<dyn DestinationHandler> = Box::new(AlwaysOk);
    pg2any_lib::drain_and_shutdown(
        &mut queue,
        &mut receiver,
        manager,
        &mut dest,
        tracker,
        &Arc::new(pg2any_lib::MetricsCollector::new()),
        &ConsumerSettings {
            batch_size: 1000,
            group_commit_max_txns: group,
        },
        feedback,
    )
    .await
    .unwrap();
}

/// The LSN file cannot be written: `<lsn>.tmp` is a directory, so `fs::write` fails with EISDIR
/// (works as root too, unlike a read-only directory). `heal` removes it.
async fn tracker_that_cannot_persist(dir: &TempDir) -> (Arc<LsnTracker>, String) {
    let lsn_path = dir
        .path()
        .join("lsn.metadata")
        .to_str()
        .unwrap()
        .to_string();
    std::fs::create_dir(format!("{lsn_path}.tmp")).unwrap();
    let (tracker, _) = LsnTracker::new_with_load(Some(lsn_path.as_str())).await;
    (tracker, lsn_path)
}

fn heal(lsn_path: &str) {
    std::fs::remove_dir(format!("{lsn_path}.tmp")).unwrap();
}

async fn manager(dir: &TempDir) -> Arc<TransactionManager> {
    Arc::new(
        TransactionManager::new(
            dir.path().join("tx"),
            DestinationType::MySQL,
            None,
            64 * 1024 * 1024,
        )
        .await
        .unwrap(),
    )
}

/// Single transaction path: while the LSN write fails the file stays, the apply is not repeated,
/// and once the disk heals the retry persists the LSN and only then deletes the file.
#[tokio::test]
async fn applied_files_are_kept_while_the_lsn_is_not_durable() {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let (tracker, lsn_path) = tracker_that_cannot_persist(&dir).await;
    let feedback = SharedLsnFeedback::new_shared();
    let tx = committed_tx(&manager, 1, 7_000).await;
    let file = tx.file_path.clone();

    let driver = async {
        // The first retry is after 2 s: heal after 0.7 s, look at 1.5 s.
        tokio::time::sleep(Duration::from_millis(700)).await;
        heal(&lsn_path);
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert!(
            file.exists(),
            "the pending file was deleted before the LSN was durable"
        );
        assert_eq!(tracker.get(), 7_000, "the position advanced in memory");
    };
    tokio::join!(drain_one(&manager, tx, &tracker, &feedback, 1), driver);

    let (_, on_disk) = LsnTracker::new_with_load(Some(lsn_path.as_str())).await;
    assert_eq!(on_disk, Some(Lsn(7_000)), "the retry persisted the LSN");
    assert!(
        !file.exists(),
        "the file is removed once the LSN is durable"
    );
}

/// Group commit path: same contract for every file of the group.
#[tokio::test]
async fn group_commit_keeps_the_files_while_the_lsn_is_not_durable() {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let (tracker, lsn_path) = tracker_that_cannot_persist(&dir).await;
    let feedback = SharedLsnFeedback::new_shared();
    let a = committed_tx(&manager, 1, 7_001).await;
    let b = committed_tx(&manager, 2, 7_002).await;
    let files = [a.file_path.clone(), b.file_path.clone()];

    let mut queue = BinaryHeap::new();
    queue.push(Reverse(a));
    queue.push(Reverse(b));
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let mut dest: Box<dyn DestinationHandler> = Box::new(AlwaysOk);
    let metrics = Arc::new(pg2any_lib::MetricsCollector::new());
    let drain = pg2any_lib::drain_and_shutdown(
        &mut queue,
        &mut receiver,
        &manager,
        &mut dest,
        &tracker,
        &metrics,
        &ConsumerSettings {
            batch_size: 1000,
            group_commit_max_txns: GROUP_COMMIT_MAX_TXNS,
        },
        &feedback,
    );
    let driver = async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        heal(&lsn_path);
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert!(
            files.iter().all(|f| f.exists()),
            "group files must stay while the group's LSN is not durable: {:?}",
            files.iter().map(|f| f.exists()).collect::<Vec<_>>()
        );
    };
    let (drained, ()) = tokio::join!(drain, driver);
    drained.unwrap();

    let (_, on_disk) = LsnTracker::new_with_load(Some(lsn_path.as_str())).await;
    assert_eq!(on_disk, Some(Lsn(7_002)));
    assert!(files.iter().all(|f| !f.exists()));
}

/// A shutdown while the LSN cannot be written: `process_transaction_file` gives up with a
/// cancellation (the batch is NOT repeated: the destination already has it), the file stays, and
/// the consumer's later pass over the same transaction (the final drain) must not delete it either.
#[tokio::test]
async fn a_shutdown_while_the_lsn_is_not_durable_leaves_the_files() {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let (tracker, _lsn_path) = tracker_that_cannot_persist(&dir).await;
    let feedback = SharedLsnFeedback::new_shared();
    let metrics = Arc::new(pg2any_lib::MetricsCollector::new());
    let tx = committed_tx(&manager, 1, 7_000).await;
    let mut dest: Box<dyn DestinationHandler> = Box::new(AlwaysOk);

    let token = CancellationToken::new();
    let canceller = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        canceller.cancel();
    });
    let first = manager
        .clone()
        .process_transaction_file(&tx, &mut dest, &token, &tracker, &metrics, 1000, &feedback)
        .await;
    assert!(
        matches!(&first, Err(e) if e.is_cancelled()),
        "expected a cancellation, got {first:?}"
    );
    assert!(tx.file_path.exists(), "the file must stay");

    let second = manager
        .clone()
        .process_transaction_file(
            &tx,
            &mut dest,
            &CancellationToken::new(),
            &tracker,
            &metrics,
            1000,
            &feedback,
        )
        .await;
    assert!(second.is_ok(), "{second:?}");
    assert!(
        tx.file_path.exists(),
        "the final drain deleted the file of an applied transaction whose LSN is still not durable"
    );
}

/// The final drain must not report success while applied transactions have no durable position:
/// the process would exit 0 although the checkpoint of the last transactions is missing (their
/// files are kept, so nothing is lost, but the operator has to be told).
#[tokio::test]
async fn a_drain_reports_a_position_that_is_not_durable() {
    let dir = TempDir::new().unwrap();
    let manager = manager(&dir).await;
    let (tracker, lsn_path) = tracker_that_cannot_persist(&dir).await;
    let feedback = SharedLsnFeedback::new_shared();
    let metrics = Arc::new(pg2any_lib::MetricsCollector::new());
    let tx = committed_tx(&manager, 1, 7_000).await;
    let file = tx.file_path.clone();
    let mut dest: Box<dyn DestinationHandler> = Box::new(AlwaysOk);

    // The live loop: applied, the LSN write keeps failing, shutdown -> cancelled and requeued.
    let token = CancellationToken::new();
    let canceller = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        canceller.cancel();
    });
    let first = manager
        .clone()
        .process_transaction_file(&tx, &mut dest, &token, &tracker, &metrics, 1000, &feedback)
        .await;
    assert!(matches!(&first, Err(e) if e.is_cancelled()), "{first:?}");

    let mut queue = BinaryHeap::new();
    queue.push(Reverse(tx));
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    let drained = pg2any_lib::drain_and_shutdown(
        &mut queue,
        &mut receiver,
        &manager,
        &mut dest,
        &tracker,
        &metrics,
        &ConsumerSettings {
            batch_size: 1000,
            group_commit_max_txns: 1,
        },
        &feedback,
    )
    .await;
    assert!(tracker.persisted_lsn() < tracker.get(), "precondition");
    assert!(file.exists(), "the file of the applied transaction stays");
    assert!(
        drained.is_err(),
        "the drain reported success with a position that is not durable"
    );

    // Once the disk heals the next start-up persists the position and the drain is clean.
    heal(&lsn_path);
    let mut queue = BinaryHeap::new();
    let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
    drop(sender);
    pg2any_lib::drain_and_shutdown(
        &mut queue,
        &mut receiver,
        &manager,
        &mut dest,
        &tracker,
        &metrics,
        &ConsumerSettings {
            batch_size: 1000,
            group_commit_max_txns: 1,
        },
        &feedback,
    )
    .await
    .expect("a healed disk persists the position");
    assert_eq!(tracker.persisted_lsn(), 7_000);
}

/// Run this under `strace -f -e trace=openat,write,rename,renameat,renameat2,fsync,fdatasync,sync_file_range`
/// (see the report): the `.tmp` is synced before the rename and the directory after it.
#[tokio::test]
#[ignore = "strace helper, always passes"]
async fn lsn_persist_for_strace() {
    let dir = TempDir::new().unwrap();
    let lsn_path = dir.path().join("lsn-strace-marker.metadata");
    let (tracker, _) = LsnTracker::new_with_load(Some(lsn_path.to_str().unwrap())).await;
    tracker.commit_lsn(42);
    tracker.persist_async().await.unwrap();
    assert!(lsn_path.exists());
}
