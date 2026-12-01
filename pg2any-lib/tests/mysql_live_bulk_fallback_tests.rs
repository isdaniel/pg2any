//! The live `LOAD DATA LOCAL` path re-runs a batch as multi-value INSERT only when LOAD DATA lost
//! or changed something a plain INSERT would report (1062, 1406). Rounding notes must not cost
//! the batch a rollback and a second statement, and a rollback that cannot undo the load
//! (MyISAM) must not insert the rows a second time.
//! Needs MySQL 8 with `--local-infile=1` (`docker-compose.snapshot-test.yml`, profile `mysql`); run
//! with `PG2ANY_TEST_MYSQL_URL=... cargo test --test mysql_live_bulk_fallback_tests -- --ignored --nocapture --test-threads=1`
//! (serially: the statement counters are server-wide).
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

async fn counter(pool: &Pool, name: &str) -> i64 {
    let mut conn = pool.get_conn().await.expect("connection");
    let (_, value): (String, String) = conn
        .query_first(format!("SHOW GLOBAL STATUS LIKE '{name}'"))
        .await
        .expect("status")
        .expect("row");
    value.parse().expect("number")
}

async fn column<T: FromValue + Send + 'static>(pool: &Pool, sql: &str) -> Vec<T> {
    let mut conn = pool.get_conn().await.expect("connection");
    conn.query(sql).await.expect("select")
}

/// `rows` are (id, value of the second column); the table is `<table>(id, v)`.
async fn live_bulk(
    dest: &mut MySQLDestination,
    table: &str,
    rows: &[(i32, String)],
) -> Result<(), String> {
    let mappings = HashMap::from([("public".to_string(), db())]);
    let ctx = RenderContext {
        dialect: &MySqlDialect,
        schema_mappings: &mappings,
    };
    let sqls: Vec<String> = rows
        .iter()
        .map(|(id, v)| {
            let data = RowData::from_pairs(vec![
                ("id", ColumnValue::text(&id.to_string())),
                ("v", ColumnValue::text(v)),
            ]);
            generate_insert_sql(&ctx, "public", table, &data).expect("render")
        })
        .collect();
    let parsed = detect_bulk_insert_batch(&sqls).expect("homogeneous insert");
    dest.execute_bulk_insert_with_hook(&parsed.table, &parsed.columns, &parsed.rows, None)
        .await
        .map_err(|e| e.to_string())
}

async fn destination() -> MySQLDestination {
    let mut dest = MySQLDestination::new();
    dest.connect(&url()).await.expect("connect");
    assert!(dest.supports_bulk_insert(), "no local_infile");
    dest
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn rounding_notes_do_not_trigger_the_insert_fallback() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "DROP TABLE IF EXISTS live_notes").await;
    exec(
        &admin,
        "CREATE TABLE live_notes (id INT PRIMARY KEY, v DECIMAL(10,2))",
    )
    .await;
    let mut dest = destination().await;
    let rows: Vec<(i32, String)> = (0..600)
        .map(|i| (i, format!("{}.{:03}", i % 90, 7 * i % 1000)))
        .collect();

    let (loads, inserts) = (
        counter(&admin, "Com_load").await,
        counter(&admin, "Com_insert").await,
    );
    live_bulk(&mut dest, "live_notes", &rows)
        .await
        .expect("batch");
    let (loads2, inserts2) = (
        counter(&admin, "Com_load").await,
        counter(&admin, "Com_insert").await,
    );

    assert_eq!(
        column::<i64>(&admin, "SELECT COUNT(*) FROM live_notes").await,
        vec![600]
    );
    assert_eq!(loads2 - loads, 1, "one LOAD DATA");
    assert_eq!(
        inserts2 - inserts,
        0,
        "no multi-value INSERT re-run for rounding notes"
    );

    dest.close().await.ok();
    exec(&admin, "DROP TABLE IF EXISTS live_notes").await;
    admin.disconnect().await.ok();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn a_truncated_value_still_surfaces_the_real_error() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "DROP TABLE IF EXISTS live_notes").await;
    exec(
        &admin,
        "CREATE TABLE live_notes (id INT PRIMARY KEY, v VARCHAR(5))",
    )
    .await;
    let mut dest = destination().await;
    let err = live_bulk(&mut dest, "live_notes", &[(1, "toolong_value".to_string())])
        .await
        .expect_err("a Warning (not a Note) must still fail the live batch");
    assert!(err.contains("1406"), "{err}");
    assert!(column::<i32>(&admin, "SELECT id FROM live_notes")
        .await
        .is_empty());
    dest.close().await.ok();
    exec(&admin, "DROP TABLE IF EXISTS live_notes").await;
    admin.disconnect().await.ok();
}

/// A rollback cannot undo LOAD DATA on a non-transactional engine, so the INSERT re-run would
/// store the rows a second time: the batch is kept as loaded, as before the fallback existed.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn a_non_transactional_table_is_not_loaded_twice() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "DROP TABLE IF EXISTS live_myisam").await;
    exec(
        &admin,
        "CREATE TABLE live_myisam (id INT, v VARCHAR(5)) ENGINE=MyISAM",
    )
    .await;
    let mut dest = destination().await;
    let rows = [
        (1, "ab".to_string()),
        (2, "toolong_value".to_string()),
        (3, "cd".to_string()),
    ];
    let result = live_bulk(&mut dest, "live_myisam", &rows).await;
    let stored = column::<i32>(&admin, "SELECT id FROM live_myisam ORDER BY id").await;
    eprintln!("[myisam, no key] result {result:?}, ids stored {stored:?}");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(stored, vec![1, 2, 3], "each row exactly once");

    dest.close().await.ok();
    exec(&admin, "DROP TABLE IF EXISTS live_myisam").await;
    admin.disconnect().await.ok();
}

/// The engine is the table option, not text inside a COMMENT: reading `ENGINE=InnoDB` out of this
/// MyISAM table's comment would roll back (a no-op) and insert the three rows a second time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn engine_text_in_a_table_comment_does_not_fool_the_engine_check() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "DROP TABLE IF EXISTS live_myisam_comment").await;
    exec(
        &admin,
        "CREATE TABLE live_myisam_comment (id INT, v VARCHAR(5)) ENGINE=MyISAM COMMENT='x ENGINE=InnoDB'",
    )
    .await;
    let mut dest = destination().await;
    let rows = [
        (1, "ab".to_string()),
        (2, "toolong_value".to_string()),
        (3, "cd".to_string()),
    ];
    let result = live_bulk(&mut dest, "live_myisam_comment", &rows).await;
    let stored = column::<i32>(&admin, "SELECT id FROM live_myisam_comment ORDER BY id").await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(stored, vec![1, 2, 3], "each row exactly once");

    dest.close().await.ok();
    exec(&admin, "DROP TABLE IF EXISTS live_myisam_comment").await;
    admin.disconnect().await.ok();
}

/// Control: InnoDB rolls the load back, so the INSERT re-run reports the real duplicate key.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn a_transactional_table_still_rolls_back_and_reports_the_duplicate() {
    let admin = Pool::new(Opts::from_url(&url()).unwrap());
    exec(&admin, "DROP TABLE IF EXISTS live_innodb").await;
    exec(
        &admin,
        "CREATE TABLE live_innodb (id INT PRIMARY KEY, v VARCHAR(5)) ENGINE=InnoDB",
    )
    .await;
    exec(&admin, "INSERT INTO live_innodb VALUES (1, 'orig')").await;
    let mut dest = destination().await;
    let rows = [(1, "dup".to_string()), (2, "new".to_string())];
    let err = live_bulk(&mut dest, "live_innodb", &rows)
        .await
        .expect_err("the duplicate must fail the batch");
    assert!(err.contains("1062"), "{err}");
    assert_eq!(
        column::<i32>(&admin, "SELECT id FROM live_innodb ORDER BY id").await,
        vec![1],
        "the failed batch is rolled back as a whole"
    );

    dest.close().await.ok();
    exec(&admin, "DROP TABLE IF EXISTS live_innodb").await;
    admin.disconnect().await.ok();
}
