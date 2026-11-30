//! repro (claim 3): group commit applies the same transaction twice when it is queued twice.
//!
//! `process_transaction_group` filters with `discard_if_already_applied` BEFORE anything of the
//! group is applied (transaction_manager.rs:2326), so two queued copies of one commit_lsn both
//! pass and both land in the same destination batch. Applied one at a time the second copy is
//! discarded (its commit_lsn is then <= flush_lsn).
//!
//! Reachability is not tested here (needs a PostgreSQL reconnect while a backlog is queued): see
//! the report; this file shows what the consumer does once two copies are in its queue.
#![cfg(feature = "sqlite")]

use async_trait::async_trait;
use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, PreCommitHook, SQLiteDestination};
use pg2any_lib::error::Result;
use pg2any_lib::lsn_tracker::{LsnTracker, SharedLsnFeedback};
use pg2any_lib::transaction_manager::{PendingTransactionFile, TransactionManager};
use pg2any_lib::types::{DestinationType, Lsn};
use pg2any_lib::MetricsCollectorTrait;
use pg2any_lib::{ConsumerSettings, GROUP_COMMIT_MAX_TXNS};
use pg_walstream::{ChangeEvent, ColumnValue, RowData};
use sqlx::SqlitePool;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const LSN: u64 = 9_000;

/// Delegates to SQLite and records `(statements, succeeded)` of every SQL batch.
struct Spy {
    inner: Box<dyn DestinationHandler>,
    log: Arc<Mutex<Vec<(usize, bool)>>>,
}

#[async_trait]
impl DestinationHandler for Spy {
    async fn connect(&mut self, connection_string: &str) -> Result<()> {
        self.inner.connect(connection_string).await
    }

    fn set_schema_mappings(&mut self, mappings: HashMap<String, String>) {
        self.inner.set_schema_mappings(mappings);
    }

    async fn execute_sql_batch_with_hook(
        &mut self,
        commands: &[String],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        let result = self
            .inner
            .execute_sql_batch_with_hook(commands, pre_commit_hook)
            .await;
        self.log
            .lock()
            .unwrap()
            .push((commands.len(), result.is_ok()));
        result
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().await
    }
}

fn insert(id: i64) -> ChangeEvent {
    let data = RowData::from_pairs(vec![
        ("id", ColumnValue::text(&id.to_string())),
        ("name", ColumnValue::text(&format!("row-{id}"))),
    ]);
    ChangeEvent::insert("public", "items", 1, data, Lsn::from(LSN))
}

/// Commits tx `tx_id` (rows 1..=3) with commit LSN `LSN`, like the producer does on a COMMIT.
async fn commit(manager: &Arc<TransactionManager>, tx_id: u32) -> PendingTransactionFile {
    manager
        .begin_transaction(tx_id, Utc::now(), "normal")
        .await
        .unwrap();
    for id in 1..=3 {
        manager.append_event(tx_id, &insert(id)).await.unwrap();
    }
    manager.flush_all_buffers().await.unwrap();
    let (file_path, metadata) = manager
        .commit_transaction(tx_id, Some(Lsn(LSN)))
        .await
        .unwrap();
    PendingTransactionFile {
        file_path,
        metadata,
    }
}

struct Setup {
    dir: TempDir,
    manager: Arc<TransactionManager>,
    pool: SqlitePool,
    dest: Box<dyn DestinationHandler>,
    log: Arc<Mutex<Vec<(usize, bool)>>>,
}

async fn setup(ddl: &'static str, memory_fast_path: bool) -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let mut manager = TransactionManager::new(
        dir.path().join("tx"),
        DestinationType::SQLite,
        None,
        64 * 1024 * 1024,
    )
    .await
    .unwrap();
    if memory_fast_path {
        manager.set_memory_fast_path(64 * 1024 * 1024, 1000);
    }
    let manager = Arc::new(manager);
    let db = dir.path().join("dest.db");
    let mut inner: Box<dyn DestinationHandler> = Box::new(SQLiteDestination::new());
    inner.connect(db.to_str().unwrap()).await.unwrap();
    let pool = SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    sqlx::query(ddl).execute(&pool).await.unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let dest: Box<dyn DestinationHandler> = Box::new(Spy {
        inner,
        log: log.clone(),
    });
    Setup {
        dir,
        manager,
        pool,
        dest,
        log,
    }
}

impl Setup {
    /// The consumer's shutdown drain over `queued`, with the given group cap.
    async fn drain(&mut self, queued: Vec<PendingTransactionFile>, group: usize) -> u64 {
        let mut queue = BinaryHeap::new();
        for tx in queued {
            queue.push(Reverse(tx));
        }
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<PendingTransactionFile>(1);
        drop(sender);
        let lsn_file = self.dir.path().join("lsn");
        let (tracker, _) = LsnTracker::new_with_load(Some(lsn_file.to_str().unwrap())).await;
        pg2any_lib::drain_and_shutdown(
            &mut queue,
            &mut receiver,
            &self.manager,
            &mut self.dest,
            &tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            &ConsumerSettings {
                batch_size: 1000,
                group_commit_max_txns: group,
            },
            &SharedLsnFeedback::new_shared(),
        )
        .await
        .unwrap();
        tracker.get()
    }

    /// No pending file, no in-memory payload, and the monitoring counter is back to zero.
    fn assert_nothing_left(&self) {
        let pending = std::fs::read_dir(self.dir.path().join("tx").join("sql_pending_tx"))
            .map(|d| d.count())
            .unwrap_or(0);
        assert_eq!(pending, 0, "pending files left behind");
        assert_eq!(
            self.manager.memory_in_use(),
            0,
            "memory budget not returned"
        );
        assert_eq!(self.manager.pending_count(), 0, "pending counter drifted");
    }

    async fn count(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM items")
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
}

const NO_KEY: &str = "CREATE TABLE items (id INTEGER, name TEXT)";
const PK: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)";

/// Two copies of the same source transaction (same commit_lsn) under different tx ids, in a table
/// without a unique key.
#[tokio::test]
async fn a_duplicate_queued_transaction_is_applied_once_in_a_group() {
    let mut s = setup(NO_KEY, false).await;
    let queued = vec![commit(&s.manager, 1).await, commit(&s.manager, 2).await];

    let flush = s.drain(queued, GROUP_COMMIT_MAX_TXNS).await;

    assert_eq!(flush, LSN);
    assert_eq!(
        s.count().await,
        3,
        "the same commit_lsn was applied twice in one batch; destination batches: {:?}",
        s.log.lock().unwrap()
    );
    s.assert_nothing_left();
}

/// The redelivery the real producer would make: PostgreSQL re-sends the SAME xid with the same
/// commit LSN, so the file manager commits tx 1 again.
#[tokio::test]
async fn a_resent_xid_is_applied_once_in_a_group() {
    let mut s = setup(NO_KEY, false).await;
    let first = commit(&s.manager, 1).await;
    let second = commit(&s.manager, 1).await;
    assert_eq!(
        first.file_path, second.file_path,
        "same xid, same pending file"
    );

    let flush = s.drain(vec![first, second], GROUP_COMMIT_MAX_TXNS).await;

    assert_eq!(flush, LSN);
    assert_eq!(
        s.count().await,
        3,
        "the re-sent transaction was applied twice; destination batches: {:?}",
        s.log.lock().unwrap()
    );
    s.assert_nothing_left();
}

/// Control: applied one at a time (the v0.11.3 behaviour, `group_commit_max_txns = 1`) the second
/// copy is discarded by the flush_lsn check.
#[tokio::test]
async fn control_one_by_one_discards_the_duplicate() {
    let mut s = setup(NO_KEY, false).await;
    let queued = vec![commit(&s.manager, 1).await, commit(&s.manager, 2).await];

    s.drain(queued, 1).await;

    assert_eq!(s.count().await, 3);
    assert_eq!(*s.log.lock().unwrap(), vec![(3, true)]);
}

/// Control: with a primary key the result was always right (the doubled batch failed on the
/// duplicate key and fell back to one by one); now the duplicate is not even attempted.
#[tokio::test]
async fn control_with_a_primary_key_the_group_falls_back_correctly() {
    let mut s = setup(PK, false).await;
    let queued = vec![commit(&s.manager, 1).await, commit(&s.manager, 2).await];

    let flush = s.drain(queued, GROUP_COMMIT_MAX_TXNS).await;

    assert_eq!(flush, LSN);
    assert_eq!(s.count().await, 3);
    assert_eq!(
        *s.log.lock().unwrap(),
        vec![(3, true)],
        "the first copy alone, no failed doubled batch first"
    );
}

/// The in-memory fast path shares one `mem-<xid>-<lsn>` payload between the two copies of a
/// re-sent xid: dropping the duplicate must not free the payload twice (budget, counter).
#[tokio::test]
async fn a_resent_xid_in_memory_is_applied_once_in_a_group() {
    let mut s = setup(NO_KEY, true).await;
    let first = commit(&s.manager, 1).await;
    let second = commit(&s.manager, 1).await;
    assert_eq!(
        first.file_path, second.file_path,
        "same xid, same payload key"
    );

    let flush = s.drain(vec![first, second], GROUP_COMMIT_MAX_TXNS).await;

    assert_eq!(flush, LSN);
    assert_eq!(s.count().await, 3, "batches: {:?}", s.log.lock().unwrap());
    s.assert_nothing_left();
}

/// Two in-memory payloads under different xids with one commit_lsn: the duplicate owns its own
/// payload, which must be released too.
#[tokio::test]
async fn a_duplicate_queued_transaction_in_memory_is_applied_once_in_a_group() {
    let mut s = setup(NO_KEY, true).await;
    let queued = vec![commit(&s.manager, 1).await, commit(&s.manager, 2).await];

    let flush = s.drain(queued, GROUP_COMMIT_MAX_TXNS).await;

    assert_eq!(flush, LSN);
    assert_eq!(s.count().await, 3, "batches: {:?}", s.log.lock().unwrap());
    s.assert_nothing_left();
}
