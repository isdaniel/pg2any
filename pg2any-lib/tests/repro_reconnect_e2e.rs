//! Repro tests for two review findings, against a REAL PostgreSQL (SQLite destination):
//!
//! (B) back-pressure: a blocked consumer fills the channel, the producer waits in `send().await`
//!     and stops polling the replication stream, so nothing answers the walsender's keepalives and
//!     PostgreSQL terminates the walsender after `wal_sender_timeout`.
//! (D) reconnect duplicates: a reconnect restarts the stream from the consumer's APPLIED position,
//!     so everything queued but not yet applied is delivered a second time; group commit then
//!     applies both copies in one batch (the per-transaction de-dup only compares against the
//!     flush LSN from BEFORE the group).
//!
//! Needs a PostgreSQL with `wal_level=logical`; point `PG2ANY_TEST_PG_URL` at it. Run with
//! `cargo test --test repro_reconnect_e2e -- --ignored --test-threads=1 --nocapture`.
//! `REPRO_RC_WST` (default `5s`, or `default` for the server's own value) is the
//! `wal_sender_timeout` the back-pressure test sets.
#![cfg(feature = "sqlite")]

#[allow(dead_code)]
mod snapshot_common;

use async_trait::async_trait;
use pg2any_lib::destinations::dialect::SqlDialect;
use pg2any_lib::destinations::{DestinationHandler, PreCommitHook, SQLiteDestination};
use pg2any_lib::{CdcError, CdcResult, Config};
use snapshot_common::snapshot_harness::{start_client, PgFixture, RunningClient, ServerSetting};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::{AssertSqlSafe, SqlitePool};
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// Makes the destination as slow as a stuck one: every batch waits while the gate is closed.
struct Gate {
    failing: AtomicBool,
    closed: AtomicBool,
    entered: AtomicUsize,
    batch_sizes: Mutex<Vec<usize>>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            failing: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            entered: AtomicUsize::new(0),
            batch_sizes: Mutex::new(Vec::new()),
        })
    }

    async fn pass(&self, commands: usize) {
        self.batch_sizes.lock().unwrap().push(commands);
        self.entered.fetch_add(1, Ordering::SeqCst);
        while self.closed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

struct GatedSqlite {
    inner: SQLiteDestination,
    gate: Arc<Gate>,
}

#[async_trait]
impl DestinationHandler for GatedSqlite {
    async fn connect(&mut self, connection_string: &str) -> CdcResult<()> {
        self.inner.connect(connection_string).await
    }

    fn set_schema_mappings(&mut self, mappings: HashMap<String, String>) {
        self.inner.set_schema_mappings(mappings)
    }

    fn set_max_rows_per_insert(&mut self, max_rows: usize) {
        self.inner.set_max_rows_per_insert(max_rows)
    }

    fn dialect(&self) -> &'static dyn SqlDialect {
        self.inner.dialect()
    }

    async fn execute_sql_batch_with_hook(
        &mut self,
        commands: &[String],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> CdcResult<()> {
        if self.gate.failing.load(Ordering::SeqCst) {
            return Err(CdcError::generic(
                "repro: destination unavailable".to_string(),
            ));
        }
        self.gate.pass(commands.len()).await;
        self.inner
            .execute_sql_batch_with_hook(commands, pre_commit_hook)
            .await
    }

    async fn close(&mut self) -> CdcResult<()> {
        self.inner.close().await
    }

    fn supports_bulk_insert(&self) -> bool {
        self.inner.supports_bulk_insert()
    }

    async fn execute_bulk_insert_with_hook(
        &mut self,
        table: &str,
        columns: &[String],
        rows: &[Vec<String>],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> CdcResult<()> {
        self.gate.pass(rows.len()).await;
        self.inner
            .execute_bulk_insert_with_hook(table, columns, rows, pre_commit_hook)
            .await
    }
}

struct Dest {
    path: PathBuf,
    pool: SqlitePool,
}

impl Dest {
    fn new(dir: &std::path::Path) -> Self {
        let path = dir.join("destination.db");
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(30));
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(options);
        Self { path, pool }
    }

    async fn run(&self, sql: &str) {
        sqlx::query(AssertSqlSafe(sql.to_string()))
            .execute(&self.pool)
            .await
            .unwrap_or_else(|e| panic!("SQLite statement failed: {e}\n  SQL: {sql}"));
    }

    /// Every `id` in `table`, duplicates included, sorted.
    async fn ids(&self, table: &str) -> Vec<i64> {
        let sql = format!("SELECT id FROM \"{table}\" ORDER BY id");
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_all(&self.pool)
            .await
            .expect("SQLite ids")
    }
}

async fn insert_row(pg: &PgFixture, schema: &str, table: &str, id: i64) {
    pg.exec(&format!(
        "INSERT INTO {schema}.{table} VALUES ({id}, 'row-{id}')"
    ))
    .await;
}

/// One transaction per row, many per statement string (explicit BEGIN/COMMIT keep them apart).
async fn insert_range(
    pg: &PgFixture,
    schema: &str,
    table: &str,
    ids: std::ops::RangeInclusive<i64>,
) {
    let ids: Vec<i64> = ids.collect();
    for chunk in ids.chunks(500) {
        let sql: String = chunk
            .iter()
            .map(|id| {
                format!("BEGIN; INSERT INTO {schema}.{table} VALUES ({id}, 'row-{id}'); COMMIT; ")
            })
            .collect();
        pg.exec(&sql).await;
    }
}

async fn walsender_pid(pg: &PgFixture, slot: &str) -> Option<i64> {
    pg.query(&format!(
        "SELECT active_pid FROM pg_replication_slots WHERE slot_name = '{slot}'"
    ))
    .await
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .and_then(|pid| pid.parse().ok())
}

/// `RunningClient::wait_until` for a plain bool condition (fails at once if the client ends).
async fn until<F, Fut>(client: &mut RunningClient, what: &str, timeout: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    client
        .wait_until(what, timeout, || {
            let fut = cond();
            async move { (!fut.await).then(|| "still waiting".to_string()) }
        })
        .await
}

fn config(
    pg: &PgFixture,
    slot: &str,
    publication: &str,
    data_dir: &std::path::Path,
    dest: &Dest,
    gate: &Arc<Gate>,
    buffer_size: usize,
    batch_size: Option<usize>,
) -> Config {
    let gate = gate.clone();
    let mut builder = Config::builder()
        .source_connection_string(pg.url())
        .destination_connection_string(dest.path.display().to_string())
        .replication_slot_name(slot)
        .publication_name(publication)
        .transaction_file_base_path(data_dir.to_string_lossy().into_owned())
        .buffer_size(buffer_size)
        .custom_destination(move || GatedSqlite {
            inner: SQLiteDestination::new(),
            gate: gate.clone(),
        });
    if let Some(size) = batch_size {
        builder = builder.batch_size(size);
    }
    builder.build().expect("valid config")
}

struct Outcome {
    expected: Vec<i64>,
    actual: Vec<i64>,
    pid_before: i64,
    pid_after: i64,
    batch_sizes: Vec<usize>,
    client_alive: bool,
    stop_result: Result<(), String>,
}

/// D: a consumer blocked in its destination holds a backlog of unapplied transactions, the
/// walsender is terminated, the stream reconnects and PostgreSQL re-sends the backlog.
async fn reconnect_with_backlog(
    tag: &str,
    table: &str,
    primary_key: bool,
    batch_size: Option<usize>,
) -> Outcome {
    let pg = PgFixture::connect().await;
    let s = pg.reset(tag).await;
    let key = if primary_key { " PRIMARY KEY" } else { "" };
    pg.exec(&format!(
        "CREATE TABLE {}.{table} (id bigint{key}, v text)",
        s.schema
    ))
    .await;
    let dest = Dest::new(s.data_dir.path());
    dest.run(&format!(
        "CREATE TABLE \"{table}\" (id INTEGER{key}, v TEXT)"
    ))
    .await;

    let gate = Gate::new();
    let cfg = config(
        &pg,
        &s.slot,
        &s.publication,
        s.data_dir.path(),
        &dest,
        &gate,
        1000,
        batch_size,
    );
    let lsn_file = s.data_dir.path().join("lsn.metadata");
    let mut client = start_client(cfg, &lsn_file).await;

    until(
        &mut client,
        "the walsender to attach",
        Duration::from_secs(60),
        || async { walsender_pid(&pg, &s.slot).await.is_some() },
    )
    .await;

    // Warm-up: one applied transaction, so the consumer has an applied position.
    insert_row(&pg, &s.schema, table, 0).await;
    until(
        &mut client,
        "the warm-up row",
        Duration::from_secs(60),
        || async { dest.ids(table).await.len() == 1 },
    )
    .await;

    // The consumer now blocks inside the destination on row 1; rows 2..=6 queue up behind it.
    let base = gate.entered.load(Ordering::SeqCst);
    gate.closed.store(true, Ordering::SeqCst);
    insert_row(&pg, &s.schema, table, 1).await;
    until(
        &mut client,
        "the consumer to block on row 1",
        Duration::from_secs(30),
        || async { gate.entered.load(Ordering::SeqCst) > base },
    )
    .await;
    for id in 2..=6 {
        insert_row(&pg, &s.schema, table, id).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;

    let pid_before = walsender_pid(&pg, &s.slot).await.expect("walsender");
    pg.exec(&format!("SELECT pg_terminate_backend({pid_before})"))
        .await;
    until(
        &mut client,
        "the stream to reconnect",
        Duration::from_secs(60),
        || async { matches!(walsender_pid(&pg, &s.slot).await, Some(pid) if pid != pid_before) },
    )
    .await;
    let pid_after = walsender_pid(&pg, &s.slot).await.expect("new walsender");
    tokio::time::sleep(Duration::from_secs(4)).await;
    gate.closed.store(false, Ordering::SeqCst);

    // Settle: the row count has not changed for 5 s (and covers every expected row).
    let expected: Vec<i64> = (0..=6).collect();
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last = (usize::MAX, Instant::now());
    loop {
        let count = dest.ids(table).await.len();
        if count != last.0 {
            last = (count, Instant::now());
        }
        let settled = count >= expected.len() && last.1.elapsed() > Duration::from_secs(5);
        if settled || Instant::now() > deadline || client.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let client_alive = !client.is_finished();
    let stop_result = client.stop().await.map_err(|e| e.to_string());
    let batch_sizes = gate.batch_sizes.lock().unwrap().clone();
    Outcome {
        actual: dest.ids(table).await,
        expected,
        pid_before,
        pid_after,
        batch_sizes,
        client_alive,
        stop_result,
    }
}

fn report(name: &str, o: &Outcome) {
    eprintln!(
        "[{name}] walsender {} -> {}; destination batches (statements each): {:?}\n\
         [{name}] expected ids {:?}\n[{name}] actual ids   {:?}\n\
         [{name}] client alive at the end: {}, stop(): {:?}",
        o.pid_before,
        o.pid_after,
        o.batch_sizes,
        o.expected,
        o.actual,
        o.client_alive,
        o.stop_result
    );
}

fn assert_exactly_once(o: &Outcome) {
    assert!(
        o.client_alive,
        "the client ended on its own: {:?}",
        o.stop_result
    );
    assert_eq!(
        o.actual, o.expected,
        "rows applied more than once (or lost) after the reconnect"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical): a re-sent copy of a queued transaction is applied once in a group"]
async fn repro_rc_dup_no_key_table() {
    let o = reconnect_with_backlog("rc_dup_nokey", "rc_nokey", false, None).await;
    report("no key, group commit", &o);
    assert_exactly_once(&o);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical): control, a primary-key table stays correct after the reconnect"]
async fn repro_rc_dup_pk_table_control() {
    let o = reconnect_with_backlog("rc_dup_pk", "rc_pk", true, None).await;
    report("primary key, group commit", &o);
    assert_exactly_once(&o);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical): control, batch_size=1 keeps transactions out of a group"]
async fn repro_rc_dup_no_key_table_without_grouping() {
    let o = reconnect_with_backlog("rc_dup_single", "rc_nokey", false, Some(1)).await;
    report("no key, batch_size=1 (no group)", &o);
    assert_exactly_once(&o);
}

fn seconds(setting: &str) -> u64 {
    match setting {
        "default" => 60,
        other => other.trim_end_matches('s').parse().unwrap_or(60),
    }
}

struct Backpressure {
    pid0: i64,
    effective: String,
    terminated_after: Option<Duration>,
    ids: Vec<i64>,
    alive: bool,
    stop: Result<(), String>,
}

/// B: the consumer blocks, the channel (capacity 1) fills, the producer stops reading the stream.
/// The walsender is NOT terminated by the test: only PostgreSQL's own `wal_sender_timeout` acts.
async fn backpressure_run(tag: &str, table: &str, primary_key: bool) -> Backpressure {
    let setting = std::env::var("REPRO_RC_WST").unwrap_or_else(|_| "5s".to_string());
    let pg = PgFixture::connect().await;
    let _guard = if setting == "default" {
        None
    } else {
        Some(ServerSetting::set(&pg, "wal_sender_timeout", &setting).await)
    };
    let effective = pg.query("SHOW wal_sender_timeout").await[0][0]
        .clone()
        .unwrap_or_default();

    let s = pg.reset(tag).await;
    let key = if primary_key { " PRIMARY KEY" } else { "" };
    pg.exec(&format!(
        "CREATE TABLE {}.{table} (id bigint{key}, v text)",
        s.schema
    ))
    .await;
    let dest = Dest::new(s.data_dir.path());
    dest.run(&format!(
        "CREATE TABLE \"{table}\" (id INTEGER{key}, v TEXT)"
    ))
    .await;
    let gate = Gate::new();
    let cfg = config(
        &pg,
        &s.slot,
        &s.publication,
        s.data_dir.path(),
        &dest,
        &gate,
        1,
        None,
    );
    let lsn_file = s.data_dir.path().join("lsn.metadata");
    let mut client = start_client(cfg, &lsn_file).await;

    until(
        &mut client,
        "the walsender to attach",
        Duration::from_secs(60),
        || async { walsender_pid(&pg, &s.slot).await.is_some() },
    )
    .await;
    let pid0 = walsender_pid(&pg, &s.slot).await.expect("walsender");

    insert_row(&pg, &s.schema, table, 0).await;
    until(
        &mut client,
        "the warm-up row",
        Duration::from_secs(60),
        || async { dest.ids(table).await.len() == 1 },
    )
    .await;

    // Block the consumer, then write more transactions than the channel and the consumer hold.
    let base = gate.entered.load(Ordering::SeqCst);
    gate.closed.store(true, Ordering::SeqCst);
    insert_row(&pg, &s.schema, table, 1).await;
    until(
        &mut client,
        "the consumer to block on row 1",
        Duration::from_secs(30),
        || async { gate.entered.load(Ordering::SeqCst) > base },
    )
    .await;
    for id in 2..=8 {
        insert_row(&pg, &s.schema, table, id).await;
    }
    let t0 = Instant::now();

    let limit = Duration::from_secs(seconds(&setting) + 30);
    let mut terminated_after = None;
    while t0.elapsed() < limit {
        if walsender_pid(&pg, &s.slot).await != Some(pid0) {
            terminated_after = Some(t0.elapsed());
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    eprintln!(
        "[backpressure {table}] wal_sender_timeout={effective}; consumer blocked, channel capacity 1; \
         walsender {pid0} terminated after {terminated_after:?} of back-pressure"
    );

    // Unblock: does the client survive and catch up, and with what rows?
    gate.closed.store(false, Ordering::SeqCst);
    until(
        &mut client,
        "all rows after unblocking",
        Duration::from_secs(90),
        || async { dest.ids(table).await.len() >= 9 },
    )
    .await;
    let mut last = (usize::MAX, Instant::now());
    while last.1.elapsed() < Duration::from_secs(5) && !client.is_finished() {
        let count = dest.ids(table).await.len();
        if count != last.0 {
            last = (count, Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let alive = !client.is_finished();
    let stop = client.stop().await.map_err(|e| e.to_string());
    let ids = dest.ids(table).await;
    let batch_sizes = gate.batch_sizes.lock().unwrap().clone();
    eprintln!(
        "[backpressure {table}] after unblocking: client alive: {alive}, stop(): {stop:?}\n\
         [backpressure {table}] destination batches (statements each): {batch_sizes:?}\n\
         [backpressure {table}] ids {ids:?}"
    );

    if let Ok(logs) = std::process::Command::new("docker")
        .args(["logs", "--since", "15m", "repro_pg_wst"])
        .output()
    {
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&logs.stdout),
            String::from_utf8_lossy(&logs.stderr)
        );
        for line in text
            .lines()
            .filter(|l| l.contains("replication timeout") || l.contains("walsender"))
        {
            eprintln!("[postgres log] {line}");
        }
    }

    Backpressure {
        pid0,
        effective,
        terminated_after,
        ids,
        alive,
        stop,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical); REPRO_RC_WST sets wal_sender_timeout (default 5s)"]
async fn repro_rc_backpressure_walsender_timeout() {
    let o = backpressure_run("rc_bp", "rc_pk", true).await;
    assert!(
        o.terminated_after.is_none(),
        "PostgreSQL terminated walsender {} after {:?} while the client was alive \
         but back-pressured (wal_sender_timeout={})",
        o.pid0,
        o.terminated_after,
        o.effective
    );
}

/// B feeding D: nobody terminates the walsender, PostgreSQL's timeout does; the reconnect that
/// follows re-sends what was queued, and group commit applies both copies.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical; REPRO_RC_WST sets wal_sender_timeout): back-pressure timeout then reconnect, no duplicates"]
async fn repro_rc_backpressure_then_duplicates_no_key_table() {
    let o = backpressure_run("rc_bp_dup", "rc_nokey", false).await;
    assert!(o.alive, "the client ended on its own: {:?}", o.stop);
    assert_eq!(
        o.ids,
        (0..=8).collect::<Vec<i64>>(),
        "rows applied more than once (or lost) after the back-pressure reconnect"
    );
}

/// B feeding D, the realistic way: the destination is down, the consumer backs off and stops
/// reading its queue at 10,000 transactions, the channel fills, the producer blocks and
/// PostgreSQL's `wal_sender_timeout` terminates the walsender. When the destination returns, the
/// stream reconnects from the applied position and re-sends the whole backlog that is still
/// queued; group commit then applies both copies of each transaction.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL, wal_level=logical): destination outage and reconnect, no duplicates in a table without a unique key"]
async fn repro_rc_destination_outage_then_duplicates_no_key_table() {
    let last: i64 = std::env::var("REPRO_RC_OUTAGE_LAST")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_600);
    let buffer: usize = std::env::var("REPRO_RC_OUTAGE_BUFFER")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);
    let timeouts_in_log = || {
        std::process::Command::new("docker")
            .args(["logs", "--since", "30m", "repro_pg_wst"])
            .output()
            .map(|o| {
                String::from_utf8_lossy(&o.stderr)
                    .lines()
                    .chain(String::from_utf8_lossy(&o.stdout).lines())
                    .filter(|l| l.contains("replication timeout"))
                    .count()
            })
            .unwrap_or(0)
    };
    let timeouts_before = timeouts_in_log();
    let pg = PgFixture::connect().await;
    let _guard = ServerSetting::set(&pg, "wal_sender_timeout", "5s").await;
    let s = pg.reset("rc_outage").await;
    pg.exec(&format!(
        "CREATE TABLE {}.rc_nokey (id bigint, v text)",
        s.schema
    ))
    .await;
    let dest = Dest::new(s.data_dir.path());
    dest.run("CREATE TABLE \"rc_nokey\" (id INTEGER, v TEXT)")
        .await;
    let gate = Gate::new();
    let cfg = config(
        &pg,
        &s.slot,
        &s.publication,
        s.data_dir.path(),
        &dest,
        &gate,
        buffer,
        None,
    );
    let lsn_file = s.data_dir.path().join("lsn.metadata");
    let mut client = start_client(cfg, &lsn_file).await;

    until(
        &mut client,
        "the walsender to attach",
        Duration::from_secs(60),
        || async { walsender_pid(&pg, &s.slot).await.is_some() },
    )
    .await;
    let pid0 = walsender_pid(&pg, &s.slot).await.expect("walsender");
    insert_row(&pg, &s.schema, "rc_nokey", 0).await;
    until(
        &mut client,
        "the warm-up row",
        Duration::from_secs(60),
        || async { dest.ids("rc_nokey").await.len() == 1 },
    )
    .await;

    gate.failing.store(true, Ordering::SeqCst);
    insert_range(&pg, &s.schema, "rc_nokey", 1..=last).await;
    // The walsender is usually already gone while the rows are still being written (the channel
    // fills long before the last one); the PostgreSQL log count printed below is the evidence.
    tokio::time::sleep(Duration::from_secs(8)).await;
    eprintln!(
        "[outage] buffer {buffer}; destination down, {last} transactions written; walsender {pid0} -> {:?}",
        walsender_pid(&pg, &s.slot).await
    );

    gate.failing.store(false, Ordering::SeqCst);
    let expected = (0..=last).collect::<Vec<i64>>();
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut last = (usize::MAX, Instant::now());
    loop {
        let count = dest.ids("rc_nokey").await.len();
        if count != last.0 {
            last = (count, Instant::now());
        }
        if (count >= expected.len() && last.1.elapsed() > Duration::from_secs(8))
            || Instant::now() > deadline
            || client.is_finished()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let alive = !client.is_finished();
    let stop = client.stop().await.map_err(|e| e.to_string());
    eprintln!(
        "[outage] 'replication timeout' terminations in the PostgreSQL log during this test: {}",
        timeouts_in_log() - timeouts_before
    );
    let ids = dest.ids("rc_nokey").await;
    let mut duplicated: Vec<i64> = ids
        .windows(2)
        .filter(|w| w[0] == w[1])
        .map(|w| w[0])
        .collect();
    duplicated.dedup();
    let batch_sizes = gate.batch_sizes.lock().unwrap().clone();
    eprintln!(
        "[outage] client alive: {alive}, stop(): {stop:?}; rows {} (expected {}), {} ids applied twice, first few {:?}\n\
         [outage] destination batches (statements each): {:?}",
        ids.len(),
        expected.len(),
        duplicated.len(),
        &duplicated[..duplicated.len().min(8)],
        &batch_sizes[..batch_sizes.len().min(40)]
    );
    assert!(alive, "the client ended on its own: {stop:?}");
    assert_eq!(
        ids.len(),
        expected.len(),
        "rows applied more than once after the outage reconnect"
    );
}
