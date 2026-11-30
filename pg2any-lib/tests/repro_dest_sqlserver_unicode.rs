//! Regression: the SQL Server destination used to render text as `'...'` (no `N` prefix), so non-ASCII text
//! written through an INSERT (the regular batch path and the multi-value fallback of the bulk
//! path) is converted to the database's code page and becomes `?` in NVARCHAR columns.
//! Needs SQL Server 2022 (`docker-compose.snapshot-test.yml`, profile `sqlserver`); run with
//! `cargo test --test repro_dest_sqlserver_unicode -- --ignored --nocapture --test-threads=1`.
#![cfg(feature = "sqlserver")]

use bytes::Bytes;
use pg2any_lib::destinations::bulk_insert::detect_bulk_insert_batch;
use pg2any_lib::destinations::dialects::SqlServerDialect;
use pg2any_lib::destinations::{DestinationHandler, SqlServerDestination};
use pg2any_lib::sql_renderer::{generate_insert_sql, RenderContext};
use pg_walstream::{ColumnValue, RowData};
use std::collections::HashMap;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const DEFAULT_URL: &str = "Server=tcp:127.0.0.1,1433;Database=cdc_db;User Id=sa;\
                           Password=Test.123!;TrustServerCertificate=true";
const TEXT: &str = "héllo 你好";

type Tds = Client<Compat<TcpStream>>;

fn url() -> String {
    std::env::var("PG2ANY_TEST_SQLSERVER_URL").unwrap_or_else(|_| DEFAULT_URL.to_string())
}

async fn open(config: Config) -> Tds {
    let tcp = TcpStream::connect(config.get_addr()).await.expect("tcp");
    tcp.set_nodelay(true).unwrap();
    Client::connect(config, tcp.compat_write())
        .await
        .expect("tds connect")
}

/// Admin connection; creates the test database first when the container is fresh.
async fn admin() -> Tds {
    let config = Config::from_ado_string(&url()).expect("ADO string");
    let db = url()
        .split(';')
        .filter_map(|p| p.split_once('='))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("database"))
        .map(|(_, v)| v.trim().to_string())
        .expect("Database=");
    let mut master = config.clone();
    master.database("master");
    let mut c = open(master).await;
    c.simple_query(format!("IF DB_ID(N'{db}') IS NULL CREATE DATABASE [{db}]"))
        .await
        .expect("create db")
        .into_results()
        .await
        .unwrap();
    drop(c);
    open(config).await
}

async fn run(c: &mut Tds, sql: &str) {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_results()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn read_txt(c: &mut Tds, table: &str) -> Option<String> {
    let row = c
        .query(format!("SELECT txt FROM [dbo].[{table}] WHERE id = 1"), &[])
        .await
        .expect("select")
        .into_row()
        .await
        .expect("row");
    row.and_then(|r| r.get::<&str, _>(0).map(str::to_string))
}

fn render(table: &str, c_value: Option<ColumnValue>) -> Vec<String> {
    let mappings = HashMap::from([("public".to_string(), "dbo".to_string())]);
    let ctx = RenderContext {
        dialect: &SqlServerDialect,
        schema_mappings: &mappings,
    };
    let mut pairs = vec![
        ("id", ColumnValue::text("1")),
        ("txt", ColumnValue::text(TEXT)),
    ];
    if let Some(v) = c_value {
        pairs.push(("c", v));
    }
    vec![generate_insert_sql(&ctx, "public", table, &RowData::from_pairs(pairs)).expect("render")]
}

#[test]
fn rendered_insert_marks_non_ascii_text_as_unicode() {
    let sql = render("t", None).remove(0);
    eprintln!("[render] {sql}");
    assert!(
        sql.contains(&format!("N'{TEXT}'")),
        "no N prefix on the text literal: {sql}"
    );
}

#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn regular_batch_path_keeps_unicode_in_nvarchar() {
    let mut c = admin().await;
    run(&mut c, "DROP TABLE IF EXISTS [dbo].[repro_dest_u_batch]; CREATE TABLE [dbo].[repro_dest_u_batch] (id INT PRIMARY KEY, txt NVARCHAR(50))").await;

    let mut dest = SqlServerDestination::new();
    dest.connect(&url()).await.expect("connect");
    let sqls = render("repro_dest_u_batch", None);
    dest.execute_sql_batch_with_hook(&sqls, None)
        .await
        .expect("insert");

    let back = read_txt(&mut c, "repro_dest_u_batch").await;
    eprintln!("[batch] wrote {TEXT:?} read back {back:?}");
    assert_eq!(back.as_deref(), Some(TEXT));
}

/// Control: a text + integer table goes through TDS Bulk Load, which sends UTF-16 and survives.
#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn control_bulk_path_keeps_unicode_for_text_and_int_tables() {
    let mut c = admin().await;
    run(&mut c, "DROP TABLE IF EXISTS [dbo].[repro_dest_u_ctl]; CREATE TABLE [dbo].[repro_dest_u_ctl] (id INT PRIMARY KEY, txt NVARCHAR(50))").await;

    let mut dest = SqlServerDestination::new();
    dest.connect(&url()).await.expect("connect");
    let parsed = detect_bulk_insert_batch(&render("repro_dest_u_ctl", None)).expect("detect");
    dest.execute_bulk_insert_with_hook(&parsed.table, &parsed.columns, &parsed.rows, None)
        .await
        .expect("bulk");

    let back = read_txt(&mut c, "repro_dest_u_ctl").await;
    eprintln!("[control] wrote {TEXT:?} read back {back:?}");
    assert_eq!(back.as_deref(), Some(TEXT));
}

/// The regular INSERT path (no bulk load) must convert an `N'..'` literal into every column type
/// that used to receive a plain `'..'` one, and keep the NVARCHAR text next to it.
#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn regular_batch_path_converts_n_literals_into_every_column_type() {
    let cases: Vec<(&str, ColumnValue)> = vec![
        ("bit", ColumnValue::text("t")),
        ("tinyint", ColumnValue::text("5")),
        ("bigint", ColumnValue::text("5")),
        ("float", ColumnValue::text("1.5")),
        ("decimal(10,2)", ColumnValue::text("12.50")),
        ("money", ColumnValue::text("12.50")),
        ("date", ColumnValue::text("2024-01-02")),
        ("time", ColumnValue::text("03:04:05")),
        ("datetime", ColumnValue::text("2024-01-02 03:04:05")),
        ("datetime2", ColumnValue::text("2024-01-02 03:04:05.123456")),
        (
            "datetimeoffset",
            ColumnValue::text("2024-01-02 03:04:05+00:00"),
        ),
        (
            "uniqueidentifier",
            ColumnValue::text("6f9619ff-8b86-d011-b42d-00c04fc964ff"),
        ),
        ("varchar(50)", ColumnValue::text("abc")),
        ("char(5)", ColumnValue::text("abc")),
    ];
    let mut c = admin().await;
    let mut bad = Vec::new();
    for (i, (ty, value)) in cases.into_iter().enumerate() {
        let table = format!("repro_dest_u_reg{i}");
        run(&mut c, &format!("DROP TABLE IF EXISTS [dbo].[{table}]; CREATE TABLE [dbo].[{table}] (id INT PRIMARY KEY, txt NVARCHAR(50), c {ty})")).await;
        let mut dest = SqlServerDestination::new();
        dest.connect(&url()).await.expect("connect");
        let result = dest
            .execute_sql_batch_with_hook(&render(&table, Some(value)), None)
            .await;
        let back = read_txt(&mut c, &table).await;
        eprintln!("[regular] {ty:<18} {result:?} text={back:?}");
        if result.is_err() || back.as_deref() != Some(TEXT) {
            bad.push(ty);
        }
    }
    assert!(
        bad.is_empty(),
        "N'..' literal rejected or text corrupted for: {bad:?}"
    );
}

/// For each column type next to an NVARCHAR column: does a bulk-loaded row keep its Unicode text?
/// A table whose bulk load is rejected by tiberius falls back to a multi-value INSERT, which
/// corrupts the text today, so `?` in `txt` marks the fallback.
#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn bulk_path_keeps_unicode_whatever_the_neighbour_column_type() {
    let cases: Vec<(&str, ColumnValue)> = vec![
        ("bit", ColumnValue::text("t")),
        ("tinyint", ColumnValue::text("5")),
        ("smallint", ColumnValue::text("5")),
        ("int", ColumnValue::text("5")),
        ("bigint", ColumnValue::text("5")),
        ("float", ColumnValue::text("1.5")),
        ("real", ColumnValue::text("1.5")),
        ("decimal(10,2)", ColumnValue::text("12.50")),
        ("numeric(10,2)", ColumnValue::text("12.50")),
        ("money", ColumnValue::text("12.50")),
        ("date", ColumnValue::text("2024-01-02")),
        ("time", ColumnValue::text("03:04:05")),
        ("datetime", ColumnValue::text("2024-01-02 03:04:05")),
        ("datetime2", ColumnValue::text("2024-01-02 03:04:05.123456")),
        (
            "datetimeoffset",
            ColumnValue::text("2024-01-02 03:04:05+00:00"),
        ),
        (
            "uniqueidentifier",
            ColumnValue::text("6f9619ff-8b86-d011-b42d-00c04fc964ff"),
        ),
        (
            "varbinary(50)",
            ColumnValue::Binary(Bytes::from_static(&[1, 2, 3])),
        ),
        ("varchar(50)", ColumnValue::text("abc")),
        ("nvarchar(50)", ColumnValue::text("abc")),
        ("char(5)", ColumnValue::text("abc")),
    ];

    let mut c = admin().await;
    let mut bad = Vec::new();
    for (i, (ty, value)) in cases.into_iter().enumerate() {
        let table = format!("repro_dest_u_ty{i}");
        run(&mut c, &format!("DROP TABLE IF EXISTS [dbo].[{table}]; CREATE TABLE [dbo].[{table}] (id INT PRIMARY KEY, txt NVARCHAR(50), c {ty})")).await;
        let mut dest = SqlServerDestination::new();
        dest.connect(&url()).await.expect("connect");
        let parsed = detect_bulk_insert_batch(&render(&table, Some(value))).expect("detect");
        let result = dest
            .execute_bulk_insert_with_hook(&parsed.table, &parsed.columns, &parsed.rows, None)
            .await;
        let back = read_txt(&mut c, &table).await;
        let verdict = match (&result, back.as_deref()) {
            (Err(e), _) => format!("ERROR {e}"),
            (Ok(()), Some(t)) if t == TEXT => "bulk load, Unicode kept".to_string(),
            (Ok(()), other) => format!("FALLBACK to INSERT, Unicode lost: {other:?}"),
        };
        eprintln!("[matrix] {ty:<18} {verdict}");
        if !verdict.starts_with("bulk") {
            bad.push(ty);
        }
    }
    assert!(
        bad.is_empty(),
        "column types whose neighbour NVARCHAR text is corrupted or rejected: {bad:?}"
    );
}
