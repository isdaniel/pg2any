//! Repro tests for the initial-snapshot review finding S3 (foreign keys), live PostgreSQL + MySQL.
//!
//! The assertions describe the wanted behaviour (regression tests for the S3 fix); run
//! with `PG2ANY_TEST_PG_URL=... PG2ANY_TEST_MYSQL_URL=... cargo test --test repro_snapshot_mysql
//! -- --ignored --nocapture --test-threads=1`.
#![cfg(feature = "mysql")]

#[allow(dead_code)]
mod repro_snapshot_common;
#[allow(dead_code)]
#[path = "snapshot_common/snapshot_harness.rs"]
mod snapshot_harness;

use mysql_async::prelude::*;
use mysql_async::{Opts, Pool};
use pg2any_lib::{Config, DestinationType, SnapshotTargetPolicy};
use repro_snapshot_common::{init_logs, short};
use snapshot_harness::{start_client, PgFixture, Scenario};
use std::time::{Duration, Instant};

const DEFAULT_MYSQL_URL: &str = "mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db";
const TIMEOUT: Duration = Duration::from_secs(120);

struct Mysql {
    pool: Pool,
    url: String,
    database: String,
}

impl Mysql {
    fn new() -> Self {
        let url =
            std::env::var("PG2ANY_TEST_MYSQL_URL").unwrap_or_else(|_| DEFAULT_MYSQL_URL.into());
        let opts = Opts::from_url(&url).expect("MySQL URL");
        let database = opts
            .db_name()
            .expect("the URL names a database")
            .to_string();
        Self {
            pool: Pool::new(opts),
            url,
            database,
        }
    }

    async fn run(&self, sql: &str) {
        let mut conn = self.pool.get_conn().await.expect("MySQL connection");
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("MySQL statement failed: {e}\n  SQL: {sql}"));
    }

    async fn count(&self, table: &str) -> i64 {
        let mut conn = self.pool.get_conn().await.expect("MySQL connection");
        conn.query_first::<i64, _>(format!("SELECT count(*) FROM `{table}`"))
            .await
            .expect("count")
            .expect("one row")
    }

    fn config(&self, pg: &PgFixture, sc: &Scenario) -> Config {
        self.config_with(pg, sc, SnapshotTargetPolicy::FailIfNotEmpty)
    }

    fn config_with(&self, pg: &PgFixture, sc: &Scenario, policy: SnapshotTargetPolicy) -> Config {
        Config::builder()
            .source_connection_string(pg.url())
            .destination_type(DestinationType::MySQL)
            .destination_connection_string(self.url.clone())
            .replication_slot_name(&sc.slot)
            .publication_name(&sc.publication)
            .transaction_file_base_path(sc.data_dir.path().to_string_lossy().into_owned())
            .initial_snapshot(true)
            .snapshot_target_policy(policy)
            .snapshot_buffer_bytes(4 * 1024 * 1024)
            .snapshot_batch_rows(200)
            .schema_mapping(sc.schema.clone(), self.database.clone())
            .build()
            .expect("valid config")
    }
}

/// One snapshot of parent+child; `Ok` when the copy completed, else the client's error.
async fn one_round(
    pg: &PgFixture,
    my: &Mysql,
    tag: &str,
    parent: &str,
    child: &str,
    rows: i64,
) -> Result<Duration, String> {
    let sc = pg.reset(tag).await;
    my.run(&format!("DROP TABLE IF EXISTS `{child}`")).await;
    my.run(&format!("DROP TABLE IF EXISTS `{parent}`")).await;
    my.run(&format!(
        "CREATE TABLE `{parent}` (id BIGINT PRIMARY KEY) ENGINE=InnoDB"
    ))
    .await;
    my.run(&format!(
        "CREATE TABLE `{child}` (id BIGINT PRIMARY KEY, parent_id BIGINT, \
         FOREIGN KEY (parent_id) REFERENCES `{parent}`(id)) ENGINE=InnoDB"
    ))
    .await;
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{parent} (id bigint PRIMARY KEY)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{child} (id bigint PRIMARY KEY, parent_id bigint)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{parent} SELECT g FROM generate_series(1, {rows}) g",
        sc.schema
    ))
    .await;
    // The first child rows point at the LAST parent rows, i.e. at the batches written last.
    pg.exec(&format!(
        "INSERT INTO \"{}\".{child} SELECT g, {rows} - g + 1 FROM generate_series(1, {rows}) g",
        sc.schema
    ))
    .await;

    let t0 = Instant::now();
    let mut client =
        start_client(my.config(pg, &sc), &sc.data_dir.path().join("lsn.metadata")).await;
    let outcome = loop {
        if let Some(e) = client.wait_err(Duration::from_millis(100)).await {
            break Err(e.to_string());
        }
        if sc.marker_state().as_deref() == Some("completed")
            && my.count(child).await == rows
            && my.count(parent).await == rows
        {
            break Ok(t0.elapsed());
        }
        assert!(
            !client.is_finished(),
            "the client ended cleanly before completing"
        );
        assert!(t0.elapsed() < TIMEOUT, "the round timed out");
    };
    if outcome.is_ok() {
        client.stop().await.expect("clean shutdown");
    }
    outcome
}

async fn race(tag: &str, rounds: usize, rows: i64) {
    init_logs();
    let pg = PgFixture::connect().await;
    let my = Mysql::new();
    let mut failures = Vec::new();
    for round in 1..=rounds {
        let outcome = one_round(
            &pg,
            &my,
            tag,
            "repro_snap_a_parent",
            "repro_snap_z_child",
            rows,
        )
        .await;
        println!(
            "S3 mysql race ({rows} rows) round {round}/{rounds}: {}",
            match &outcome {
                Ok(took) => format!("completed in {took:.1?}"),
                Err(e) => format!("FAILED: {}", short(e, 240)),
            }
        );
        if let Err(e) = outcome {
            failures.push(e);
        }
    }
    println!(
        "=== S3 mysql race ({rows} rows): {} of {rounds} rounds failed",
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} of {rounds} identical snapshots failed on the foreign key; first: {}",
        failures.len(),
        failures.first().map(|e| short(e, 300)).unwrap_or_default()
    );
}

/// Parent sorts first, so a single writer would be safe; with 4 writers on a shared channel and no
/// per-table barrier, the first child batch can be written while the last parent batches are not.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL + MySQL (PG2ANY_TEST_PG_URL, PG2ANY_TEST_MYSQL_URL): S3 a child batch must not hit the FK while 4 writers copy"]
async fn repro_s3_mysql_parent_first_four_writers_can_race() {
    race("repro_snap_s3_mysql_race", 8, 30_000).await;
}

/// Same, with a parent of 2 batches so the last parent batch and the first child batch go out together.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL + MySQL (PG2ANY_TEST_PG_URL, PG2ANY_TEST_MYSQL_URL): S3 small parent, 4 writers, 25 rounds"]
async fn repro_s3_mysql_small_parent_four_writers_can_race() {
    race("repro_snap_s3_mysql_small", 25, 400).await;
}

/// Child sorts before its parent: deterministic on every destination.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL + MySQL (PG2ANY_TEST_PG_URL, PG2ANY_TEST_MYSQL_URL): S3 a child that sorts before its parent copies fine"]
async fn repro_s3_mysql_child_sorts_before_parent_fails() {
    init_logs();
    let pg = PgFixture::connect().await;
    let my = Mysql::new();
    let outcome = one_round(
        &pg,
        &my,
        "repro_snap_s3_mysql_order",
        "repro_snap_z_parent",
        "repro_snap_a_child",
        1_000,
    )
    .await;
    println!("=== S3 mysql child-first: {outcome:?}");
    assert!(
        outcome.is_ok(),
        "the snapshot failed on the destination's foreign key: {outcome:?}"
    );
}

/// `truncate` empties a table that a foreign key references: MySQL refuses TRUNCATE on it unless
/// the checks are off, and the tables are truncated before the snapshot writers exist.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL + MySQL (PG2ANY_TEST_PG_URL, PG2ANY_TEST_MYSQL_URL): S3 truncate policy on tables linked by a foreign key"]
async fn repro_s3_mysql_truncate_policy_clears_tables_linked_by_a_foreign_key() {
    init_logs();
    let pg = PgFixture::connect().await;
    let my = Mysql::new();
    let sc = pg.reset("repro_snap_s3_mysql_trunc").await;
    let (parent, child) = ("repro_snap_a_parent", "repro_snap_z_child");
    my.run(&format!("DROP TABLE IF EXISTS `{child}`")).await;
    my.run(&format!("DROP TABLE IF EXISTS `{parent}`")).await;
    my.run(&format!(
        "CREATE TABLE `{parent}` (id BIGINT PRIMARY KEY) ENGINE=InnoDB"
    ))
    .await;
    my.run(&format!(
        "CREATE TABLE `{child}` (id BIGINT PRIMARY KEY, parent_id BIGINT, \
         FOREIGN KEY (parent_id) REFERENCES `{parent}`(id)) ENGINE=InnoDB"
    ))
    .await;
    my.run(&format!("INSERT INTO `{parent}` VALUES (900001)"))
        .await;
    my.run(&format!("INSERT INTO `{child}` VALUES (1, 900001)"))
        .await;
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{parent} (id bigint PRIMARY KEY)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{child} (id bigint PRIMARY KEY, parent_id bigint)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{parent} SELECT g FROM generate_series(1, 50) g",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{child} SELECT g, g FROM generate_series(1, 50) g",
        sc.schema
    ))
    .await;

    let t0 = Instant::now();
    let mut client = start_client(
        my.config_with(&pg, &sc, SnapshotTargetPolicy::Truncate),
        &sc.data_dir.path().join("lsn.metadata"),
    )
    .await;
    let outcome = loop {
        if let Some(e) = client.wait_err(Duration::from_millis(100)).await {
            break Err(e.to_string());
        }
        if sc.marker_state().as_deref() == Some("completed")
            && my.count(child).await == 50
            && my.count(parent).await == 50
        {
            break Ok(());
        }
        assert!(t0.elapsed() < TIMEOUT, "timed out");
    };
    println!("=== S3 mysql truncate policy with FK tables: {outcome:?}");
    if outcome.is_ok() {
        client.stop().await.expect("clean shutdown");
    }
    assert!(
        outcome.is_ok(),
        "truncate policy failed on FK-linked tables: {outcome:?}"
    );
}
