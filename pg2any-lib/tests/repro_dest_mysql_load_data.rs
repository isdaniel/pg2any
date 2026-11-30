//! Regression: the live bulk path of the MySQL destination (`LOAD DATA LOCAL INFILE`) used to lose
//! rows and truncate values without an error. Needs MySQL 8 with `--local-infile=1`
//! (`docker-compose.snapshot-test.yml`, profile `mysql`); run with
//! `PG2ANY_TEST_MYSQL_URL=... cargo test --test repro_dest_mysql_load_data -- --ignored --nocapture --test-threads=1`.
//!
//! A batch the table cannot take must fail and leave the table unchanged.
#![cfg(feature = "mysql")]

use mysql_async::prelude::*;
use mysql_async::{Opts, Pool};
use pg2any_lib::destinations::bulk_insert::{
    build_chunked_multi_value_inserts, detect_bulk_insert_batch,
};
use pg2any_lib::destinations::dialects::MySqlDialect;
use pg2any_lib::destinations::{DestinationHandler, MySQLDestination};
use pg2any_lib::sql_renderer::{generate_insert_sql, RenderContext};
use pg_walstream::{ColumnValue, RowData};
use std::collections::HashMap;

const DEFAULT_URL: &str = "mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db";

type Row = (i32, Option<String>, Option<i32>);

struct Fixture {
    pool: Pool,
    url: String,
    db: String,
    table: String,
}

impl Fixture {
    async fn new(table: &str) -> Self {
        let url =
            std::env::var("PG2ANY_TEST_MYSQL_URL").unwrap_or_else(|_| DEFAULT_URL.to_string());
        let opts = Opts::from_url(&url).expect("MySQL URL");
        let db = opts.db_name().expect("URL names a database").to_string();
        let pool = Pool::new(opts);
        let f = Self {
            pool,
            url,
            db,
            table: table.to_string(),
        };
        f.exec(&format!("DROP TABLE IF EXISTS `{}`.`{}`", f.db, f.table))
            .await;
        f.exec(&format!(
            "CREATE TABLE `{}`.`{}` (id INT PRIMARY KEY, v VARCHAR(5), n INT)",
            f.db, f.table
        ))
        .await;
        f
    }

    async fn exec(&self, sql: &str) {
        let mut conn = self.pool.get_conn().await.expect("connection");
        conn.query_drop(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn rows(&self) -> Vec<Row> {
        let mut conn = self.pool.get_conn().await.expect("connection");
        conn.query(format!(
            "SELECT id, v, n FROM `{}`.`{}` ORDER BY id",
            self.db, self.table
        ))
        .await
        .expect("select")
    }

    async fn show_server(&self) {
        let mut conn = self.pool.get_conn().await.expect("connection");
        let r: Option<(String, i64)> = conn
            .query_first("SELECT @@GLOBAL.sql_mode, @@GLOBAL.local_infile")
            .await
            .expect("sql_mode");
        eprintln!("[server] global sql_mode / local_infile = {r:?}");
    }

    /// INSERT statements rendered exactly as the live path renders them (the real renderer and dialect).
    fn insert_sqls(&self, rows: &[(i32, &str, i32)]) -> Vec<String> {
        let mappings = HashMap::from([("public".to_string(), self.db.clone())]);
        let ctx = RenderContext {
            dialect: &MySqlDialect,
            schema_mappings: &mappings,
        };
        rows.iter()
            .map(|(id, v, n)| {
                let data = RowData::from_pairs(vec![
                    ("id", ColumnValue::text(&id.to_string())),
                    ("v", ColumnValue::text(*v)),
                    ("n", ColumnValue::text(&n.to_string())),
                ]);
                generate_insert_sql(&ctx, "public", &self.table, &data).expect("render")
            })
            .collect()
    }

    async fn destination(&self) -> MySQLDestination {
        let mut dest = MySQLDestination::new();
        dest.connect(&self.url).await.expect("connect");
        assert!(
            dest.supports_bulk_insert(),
            "server has no local_infile: LOAD DATA path not taken"
        );
        dest
    }
}

async fn run_bulk(dest: &mut MySQLDestination, sqls: &[String]) -> pg2any_lib::error::Result<()> {
    let parsed = detect_bulk_insert_batch(sqls).expect("the batch is a homogeneous INSERT batch");
    dest.execute_bulk_insert_with_hook(&parsed.table, &parsed.columns, &parsed.rows, None)
        .await
}

fn show(label: &str, result: &pg2any_lib::error::Result<()>, rows: &[Row]) {
    eprintln!(
        "[{label}] result = {:?}",
        result.as_ref().map(|_| "Ok").map_err(|e| e.to_string())
    );
    for r in rows {
        eprintln!("[{label}]   row {r:?}");
    }
}

#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn live_bulk_load_must_not_skip_a_duplicate_key_silently() {
    let f = Fixture::new("repro_dest_load_dup").await;
    f.show_server().await;
    f.exec(&format!(
        "INSERT INTO `{}`.`{}` VALUES (1, 'orig', 10)",
        f.db, f.table
    ))
    .await;
    let mut dest = f.destination().await;

    // id 1 exists already: INSERT would fail with 1062, LOAD DATA LOCAL skips the row.
    let sqls = f.insert_sqls(&[(1, "dup01", 11), (2, "ok", 12), (3, "fine", 13)]);
    let result = run_bulk(&mut dest, &sqls).await;
    let rows = f.rows().await;
    show("dup", &result, &rows);

    assert!(
        result.is_err(),
        "the batch returned Ok although row id=1 was not inserted; table = {rows:?}"
    );
    // the replay grace of a re-applied batch recognises this server error by its text
    assert!(result.unwrap_err().to_string().contains("ERROR 1062"));
    assert_eq!(
        rows,
        vec![(1, Some("orig".into()), Some(10))],
        "a failed batch must leave the table unchanged"
    );
}

#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn live_bulk_load_must_not_truncate_a_value_silently() {
    let f = Fixture::new("repro_dest_load_trunc").await;
    let mut dest = f.destination().await;

    // v is VARCHAR(5): an INSERT in strict mode fails with 1406, LOAD DATA LOCAL stores 'toolo'.
    let sqls = f.insert_sqls(&[(2, "toolong_value", 12)]);
    let result = run_bulk(&mut dest, &sqls).await;
    let rows = f.rows().await;
    show("trunc", &result, &rows);

    assert!(
        result.is_err(),
        "the batch returned Ok and stored {rows:?} for 'toolong_value'"
    );
    assert!(
        rows.is_empty(),
        "a failed batch must leave the table unchanged, got {rows:?}"
    );
}

#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn threshold_sized_batch_with_a_duplicate_loses_the_row_and_reports_ok() {
    let f = Fixture::new("repro_dest_load_threshold").await;
    f.exec(&format!(
        "INSERT INTO `{}`.`{}` VALUES (1, 'orig', 10)",
        f.db, f.table
    ))
    .await;
    let mut dest = f.destination().await;

    // CDC_BULK_INSERT_THRESHOLD defaults to 500: this is a batch the consumer routes to the bulk path.
    let mut batch: Vec<(i32, &str, i32)> = vec![(1, "dup01", 11)];
    batch.extend((2..=600).map(|i| (i, "ok", i)));
    let sqls = f.insert_sqls(&batch);
    assert!(sqls.len() >= 500);
    let result = run_bulk(&mut dest, &sqls).await;
    let rows = f.rows().await;
    eprintln!(
        "[threshold] result = {:?}, rows in table = {}, sent = {}",
        result.as_ref().map(|_| "Ok").map_err(|e| e.to_string()),
        rows.len(),
        batch.len()
    );
    eprintln!(
        "[threshold] row id=1 = {:?} (the update 'dup01'/11 was lost)",
        rows.iter().find(|r| r.0 == 1)
    );

    assert!(
        result.is_err(),
        "Ok returned, but only {} of {} rows (+1 pre-existing) are in the table",
        rows.len() - 1,
        batch.len()
    );
}

/// The success path is unchanged: a clean batch above the routing threshold still loads all rows.
#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn clean_threshold_sized_batch_loads_every_row() {
    let f = Fixture::new("repro_dest_load_clean").await;
    let mut dest = f.destination().await;

    let batch: Vec<(i32, &str, i32)> = (1..=600).map(|i| (i, "ok", i)).collect();
    let result = run_bulk(&mut dest, &f.insert_sqls(&batch)).await;
    let rows = f.rows().await;
    show("clean", &result, &[]);

    assert!(result.is_ok(), "{result:?}");
    assert_eq!(rows.len(), 600);
}

/// Control: the same duplicate through the multi-value INSERT path is a real error (1062).
#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn control_multi_value_insert_rejects_the_duplicate() {
    let f = Fixture::new("repro_dest_load_control").await;
    f.exec(&format!(
        "INSERT INTO `{}`.`{}` VALUES (1, 'orig', 10)",
        f.db, f.table
    ))
    .await;
    let mut dest = f.destination().await;

    let sqls = f.insert_sqls(&[(1, "dup01", 11), (2, "ok", 12)]);
    let parsed = detect_bulk_insert_batch(&sqls).unwrap();
    let multi =
        build_chunked_multi_value_inserts(&parsed.table, &parsed.columns, &parsed.rows, None, None);
    let result = dest.execute_sql_batch_with_hook(&multi, None).await;
    let rows = f.rows().await;
    show("control", &result, &rows);

    assert!(result.is_err());
    assert_eq!(rows, vec![(1, Some("orig".into()), Some(10))]);
}
