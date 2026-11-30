//! repro (claim 2): "the destination committed, the LSN was not recorded" replays.
//!
//! (a) a committed batch of INSERT + UPDATE/DELETE fails to replay for good (duplicate key on its
//!     inserts, and the grace only covers insert-only batches);
//! (b) a committed insert batch into a table WITHOUT a unique key is applied a second time with no
//!     error at all;
//! (c) with group commit the in-doubt window is the whole group, not one transaction.
//!
//! The crash is simulated like `recovery_replay_tests.rs`: apply, then restore the pending files
//! to their pre-apply state and replay with a tracker that persisted nothing.
#![cfg(feature = "sqlite")]

use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, SQLiteDestination};
use pg2any_lib::lsn_tracker::{LsnTracker, SharedLsnFeedback};
use pg2any_lib::transaction_manager::{PendingTransactionFile, TransactionManager};
use pg2any_lib::types::{DestinationType, Lsn};
use pg2any_lib::MetricsCollectorTrait;
use pg_walstream::{ChangeEvent, ColumnValue, ReplicaIdentity, RowData};
use sqlx::SqlitePool;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

const BASE_LSN: u64 = 5_000;

const PK_TABLE: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)";
const NO_KEY_TABLE: &str = "CREATE TABLE items (id INTEGER, name TEXT)";

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

fn row(id: i64, name: &str) -> RowData {
    RowData::from_pairs(vec![
        ("id", ColumnValue::text(&id.to_string())),
        ("name", ColumnValue::text(name)),
    ])
}

fn insert(id: i64) -> ChangeEvent {
    ChangeEvent::insert(
        "public",
        "items",
        1,
        row(id, &format!("row-{id}")),
        Lsn::from(BASE_LSN),
    )
}

fn rename(id: i64, new_name: &str) -> ChangeEvent {
    ChangeEvent::update(
        "public",
        "items",
        1,
        Some(row(id, &format!("row-{id}"))),
        row(id, new_name),
        ReplicaIdentity::Default,
        vec![Arc::<str>::from("id")],
        Lsn::from(BASE_LSN),
    )
}

struct World {
    dir: TempDir,
    manager: Arc<TransactionManager>,
    files: Vec<PendingTransactionFile>,
    dest: Box<dyn DestinationHandler>,
    pool: SqlitePool,
}

/// Committed transactions `txs` (tx id i+1, commit LSN BASE_LSN+i+1) in a manager and an empty
/// destination table created by `ddl`. The pending files are backed up for `crash`.
async fn world(ddl: &'static str, txs: Vec<Vec<ChangeEvent>>) -> World {
    let dir = tempfile::tempdir().unwrap();
    let manager = Arc::new(
        TransactionManager::new(
            dir.path().join("tx"),
            DestinationType::SQLite,
            None,
            64 * 1024 * 1024,
        )
        .await
        .unwrap(),
    );
    let mut files = Vec::new();
    for (i, events) in txs.iter().enumerate() {
        let tx_id = i as u32 + 1;
        manager
            .begin_transaction(tx_id, Utc::now(), "normal")
            .await
            .unwrap();
        for event in events {
            manager.append_event(tx_id, event).await.unwrap();
        }
        manager.flush_all_buffers().await.unwrap();
        let (file_path, metadata) = manager
            .commit_transaction(tx_id, Some(Lsn(BASE_LSN + u64::from(tx_id))))
            .await
            .unwrap();
        files.push(PendingTransactionFile {
            file_path,
            metadata,
        });
    }

    let db = dir.path().join("dest.db");
    let mut dest: Box<dyn DestinationHandler> = Box::new(SQLiteDestination::new());
    dest.connect(db.to_str().unwrap()).await.unwrap();
    let pool = SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    sqlx::query(ddl).execute(&pool).await.unwrap();

    let backup = dir.path().join("backup");
    copy_dir(
        &dir.path().join("tx/sql_pending_tx"),
        &backup.join("pending"),
    );
    copy_dir(&dir.path().join("tx/sql_data_tx"), &backup.join("data"));

    World {
        dir,
        manager,
        files,
        dest,
        pool,
    }
}

impl World {
    async fn tracker(&self, flush_lsn: u64) -> Arc<LsnTracker> {
        let path = self
            .dir
            .path()
            .join(format!("lsn-{}", Utc::now().timestamp_nanos_opt().unwrap()));
        let (tracker, _) = LsnTracker::new_with_load(Some(path.to_str().unwrap())).await;
        if flush_lsn > 0 {
            tracker.commit_lsn(flush_lsn);
        }
        tracker
    }

    /// Applies each file on its own, in order (what the consumer does with group commit off).
    async fn apply_each(&mut self, flush_lsn: u64) -> Vec<pg2any_lib::error::Result<()>> {
        let tracker = self.tracker(flush_lsn).await;
        let mut out = Vec::new();
        for file in &self.files {
            out.push(
                self.manager
                    .clone()
                    .process_transaction_file(
                        file,
                        &mut self.dest,
                        &CancellationToken::new(),
                        &tracker,
                        &Arc::new(pg2any_lib::MetricsCollector::new()),
                        1000,
                        &SharedLsnFeedback::new_shared(),
                    )
                    .await,
            );
        }
        out
    }

    /// Applies every file as ONE destination transaction (group commit).
    async fn apply_group(&mut self) {
        let tracker = self.tracker(0).await;
        self.manager
            .clone()
            .process_transaction_group(
                &self.files,
                &mut self.dest,
                &CancellationToken::new(),
                &tracker,
                &Arc::new(pg2any_lib::MetricsCollector::new()),
                &SharedLsnFeedback::new_shared(),
            )
            .await
            .expect("group commit");
    }

    /// The process died after the destination committed and before the checkpoint / LSN / file
    /// removal were persisted: the pending files are back in their pre-apply state.
    fn crash(&self) {
        let backup = self.dir.path().join("backup");
        copy_dir(
            &backup.join("pending"),
            &self.dir.path().join("tx/sql_pending_tx"),
        );
        copy_dir(
            &backup.join("data"),
            &self.dir.path().join("tx/sql_data_tx"),
        );
    }

    async fn count(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM items")
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
}

/// (a) INSERT + UPDATE in one transaction, committed by the destination, then replayed by the
/// startup recovery (grace = GROUP_COMMIT_MAX_TXNS there; any positive grace behaves the same).
#[tokio::test]
#[ignore = "known gap, NOT fixed (replay grace covers only insert-only batches; planned fix: record the applied commit_lsn in the destination); remove ignore once fixed"]
async fn a_committed_insert_plus_update_batch_replays_after_a_crash() {
    let mut w = world(
        PK_TABLE,
        vec![vec![insert(1), insert(2), rename(1, "row-1-v2")]],
    )
    .await;
    assert_eq!(w.apply_each(0).await.pop().unwrap().ok(), Some(()));
    assert_eq!(w.count().await, 2);

    // Five "restarts": each one replays the same file with a fresh grace.
    let mut failures = Vec::new();
    for restart in 1..=5 {
        w.crash();
        w.manager.set_replay_grace(128);
        let replay = w.apply_each(0).await.pop().unwrap();
        w.manager.set_replay_grace(0);
        if let Err(e) = replay {
            failures.push(format!("restart {restart}: {e}"));
        }
    }

    assert!(
        failures.is_empty(),
        "the recovery of a committed INSERT+UPDATE transaction fails on every restart (client.rs \
         returns the error from start-up, there is no skip switch):\n{}",
        failures.join("\n")
    );
}

/// Control for (a): a batch without inserts replays cleanly (UPDATE/DELETE are re-applicable here),
/// so the permanent failure needs an INSERT next to a non-INSERT.
#[tokio::test]
#[ignore = "repro: control, an update-only batch replays fine"]
async fn control_an_update_only_batch_replays() {
    let mut w = world(PK_TABLE, vec![vec![insert(1)], vec![rename(1, "row-1-v2")]]).await;
    // Seed the destination as if tx 1 had long been applied, replay only the update.
    sqlx::query("INSERT INTO items VALUES (1, 'row-1')")
        .execute(&w.pool)
        .await
        .unwrap();
    let tracker = w.tracker(BASE_LSN + 1).await;
    w.manager.set_replay_grace(128);
    let file = &w.files[1];
    let first = w
        .manager
        .clone()
        .process_transaction_file(
            file,
            &mut w.dest,
            &CancellationToken::new(),
            &tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            1000,
            &SharedLsnFeedback::new_shared(),
        )
        .await;
    assert!(first.is_ok(), "{first:?}");
    w.crash();
    let tracker = w.tracker(BASE_LSN + 1).await;
    let again = w
        .manager
        .clone()
        .process_transaction_file(
            &w.files[1],
            &mut w.dest,
            &CancellationToken::new(),
            &tracker,
            &Arc::new(pg2any_lib::MetricsCollector::new()),
            1000,
            &SharedLsnFeedback::new_shared(),
        )
        .await;
    assert!(again.is_ok(), "{again:?}");
}

/// (b) pure INSERT batch, table with no unique key: the replay hits no duplicate-key error, so
/// nothing is skipped and the rows are inserted a second time.
#[tokio::test]
#[ignore = "known gap, NOT fixed (a replayed insert batch duplicates rows of a table without a unique key); remove ignore once fixed"]
async fn a_replayed_insert_batch_must_not_duplicate_rows_without_a_unique_key() {
    let mut w = world(NO_KEY_TABLE, vec![vec![insert(1), insert(2), insert(3)]]).await;
    assert!(w.apply_each(0).await.pop().unwrap().is_ok());
    assert_eq!(w.count().await, 3);

    w.crash();
    w.manager.set_replay_grace(128);
    let replay = w.apply_each(0).await.pop().unwrap();
    w.manager.set_replay_grace(0);

    assert!(replay.is_ok(), "{replay:?}");
    assert_eq!(
        w.count().await,
        3,
        "replay applied the committed batch a second time without any error"
    );
}

const TXNS: usize = 3;

fn three_txs_of_two_rows() -> Vec<Vec<ChangeEvent>> {
    (0..TXNS as i64)
        .map(|t| vec![insert(t * 2 + 1), insert(t * 2 + 2)])
        .collect()
}

/// (c) the group is committed by the destination in ONE transaction, the process dies before the
/// LSN is recorded: every transaction of the group replays.
#[tokio::test]
#[ignore = "known gap, NOT fixed (a crash after a group commit re-applies the whole group); remove ignore once fixed"]
async fn a_crash_after_a_group_commit_replays_at_most_one_transaction() {
    let mut w = world(NO_KEY_TABLE, three_txs_of_two_rows()).await;
    w.apply_group().await;
    assert_eq!(w.count().await, 6);

    w.crash();
    w.manager.set_replay_grace(128);
    for r in w.apply_each(0).await {
        r.unwrap();
    }
    w.manager.set_replay_grace(0);

    let duplicated = w.count().await - 6;
    assert!(
        duplicated <= 2,
        "{duplicated} rows were applied twice: all {TXNS} transactions of the group replayed \
         (window = GROUP_COMMIT_MAX_TXNS = 128 transactions at most)"
    );
}

/// Control for (c): with per-transaction commits the disk LSN is the previous transaction, so a
/// crash leaves exactly one transaction (the last) in doubt.
#[tokio::test]
#[ignore = "repro: control, one-by-one apply leaves a window of one transaction"]
async fn control_one_by_one_apply_leaves_a_window_of_one_transaction() {
    let mut w = world(NO_KEY_TABLE, three_txs_of_two_rows()).await;
    assert!(w.apply_each(0).await.into_iter().all(|r| r.is_ok()));
    assert_eq!(w.count().await, 6);

    // The crash hit between tx 3's COMMIT and its LSN write: the disk LSN is tx 2's.
    w.crash();
    w.manager.set_replay_grace(128);
    for r in w.apply_each(BASE_LSN + 2).await {
        r.unwrap();
    }
    w.manager.set_replay_grace(0);

    assert_eq!(w.count().await - 6, 2, "only tx 3's two rows were replayed");
}
