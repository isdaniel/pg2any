//! The snapshot writers must keep `foreign_key_checks` off for every batch, not just the first
//! one of a connection: the pool resets a returned connection, which restores the server default
//! unless the setting is a `setup` command (an `init` command runs only once per connection).
//! Needs MySQL 8 with `--local-infile=1` (`docker-compose.snapshot-test.yml`, profile `mysql`); run
//! with `PG2ANY_TEST_MYSQL_URL=... cargo test --test mysql_snapshot_fk_tests -- --ignored --nocapture --test-threads=1`.
#![cfg(feature = "mysql")]

use mysql_async::prelude::*;
use mysql_async::{Opts, Pool};
use pg2any_lib::destinations::bulk_insert::detect_bulk_insert_batch;
use pg2any_lib::destinations::dialects::MySqlDialect;
use pg2any_lib::destinations::{DestinationHandler, MySQLDestination};
use pg2any_lib::sql_renderer::{generate_insert_sql, RenderContext};
use pg_walstream::{ColumnValue, RowData};
use std::collections::HashMap;

const DEFAULT_URL: &str = "mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db";

fn url() -> String {
    std::env::var("PG2ANY_TEST_MYSQL_URL").unwrap_or_else(|_| DEFAULT_URL.to_string())
}

/// The database of the URL: the tables of these tests are created there, so the rendered INSERT
/// statements must name it too.
fn db() -> String {
    Opts::from_url(&url())
        .unwrap()
        .db_name()
        .expect("PG2ANY_TEST_MYSQL_URL must name a database")
        .to_string()
}

async fn exec(pool: &Pool, sql: &str) {
    let mut conn = pool.get_conn().await.expect("connection");
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn child_insert(id: i32) -> String {
    let mappings = HashMap::from([("public".to_string(), db())]);
    let ctx = RenderContext {
        dialect: &MySqlDialect,
        schema_mappings: &mappings,
    };
    let data = RowData::from_pairs(vec![
        ("id", ColumnValue::text(&id.to_string())),
        ("pid", ColumnValue::text("999")),
    ]);
    generate_insert_sql(&ctx, "public", "snap_fk_child", &data).expect("render")
}

/// A snapshot writer writes child rows whose parent row is not copied yet; returns the errors.
async fn child_writer(base_id: i32, batches: i32, bulk: bool) -> Vec<String> {
    let mut dest = MySQLDestination::new();
    dest.connect(&url()).await.expect("connect");
    dest.begin_snapshot_writes();
    let mut errors = Vec::new();
    for i in 0..batches {
        let sqls = vec![child_insert(base_id + i)];
        let result = if bulk {
            let parsed = detect_bulk_insert_batch(&sqls).expect("homogeneous insert");
            dest.execute_bulk_insert_with_hook(&parsed.table, &parsed.columns, &parsed.rows, None)
                .await
        } else {
            dest.execute_sql_batch_with_hook(&sqls, None).await
        };
        if let Err(e) = result {
            errors.push(e.to_string());
        }
    }
    dest.close().await.ok();
    errors
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn snapshot_writers_keep_foreign_key_checks_off_for_every_batch() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "SET FOREIGN_KEY_CHECKS=0").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_child").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_parent").await;
    exec(&admin, "SET FOREIGN_KEY_CHECKS=1").await;
    exec(&admin, "CREATE TABLE snap_fk_parent (id INT PRIMARY KEY)").await;
    exec(
        &admin,
        "CREATE TABLE snap_fk_child (id INT PRIMARY KEY, pid INT NOT NULL, \
         FOREIGN KEY (pid) REFERENCES snap_fk_parent(id))",
    )
    .await;

    let errors = child_writer(1000, 40, false).await;
    assert!(errors.is_empty(), "single writer, SQL batches: {errors:?}");

    let errors = child_writer(2000, 40, true).await;
    assert!(errors.is_empty(), "single writer, LOAD DATA: {errors:?}");

    let tasks: Vec<_> = (0..4)
        .map(|w| tokio::spawn(child_writer(10_000 * (w + 1), 20, false)))
        .collect();
    for task in tasks {
        let errors = task.await.unwrap();
        assert!(errors.is_empty(), "4 concurrent writers: {errors:?}");
    }

    exec(&admin, "SET FOREIGN_KEY_CHECKS=0").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_child").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_parent").await;
    admin.disconnect().await.ok();
}

/// The live handler keeps enforcing foreign keys (the setting is snapshot-only).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn live_handler_still_enforces_foreign_keys() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "SET FOREIGN_KEY_CHECKS=0").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_child").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_parent").await;
    exec(&admin, "SET FOREIGN_KEY_CHECKS=1").await;
    exec(&admin, "CREATE TABLE snap_fk_parent (id INT PRIMARY KEY)").await;
    exec(
        &admin,
        "CREATE TABLE snap_fk_child (id INT PRIMARY KEY, pid INT NOT NULL, \
         FOREIGN KEY (pid) REFERENCES snap_fk_parent(id))",
    )
    .await;

    let mut dest = MySQLDestination::new();
    dest.connect(&url()).await.expect("connect");
    for i in 0..5 {
        let result = dest
            .execute_sql_batch_with_hook(&[child_insert(i)], None)
            .await;
        let err = result.expect_err("the live path must enforce the FK");
        assert!(err.to_string().contains("1452"), "batch {i}: {err}");
    }
    dest.close().await.ok();

    exec(&admin, "SET FOREIGN_KEY_CHECKS=0").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_child").await;
    exec(&admin, "DROP TABLE IF EXISTS snap_fk_parent").await;
    admin.disconnect().await.ok();
}
