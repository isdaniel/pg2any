//! An UPDATE/DELETE keyed on an ASCII value of an indexed VARCHAR column must stay an index seek:
//! an `N'..'` literal converts the column under a SQL collation (the SQL Server default for
//! `en-US`) and makes it a scan. Non-ASCII text still needs the `N` prefix to survive.
//! Needs SQL Server 2022 (`docker-compose.snapshot-test.yml`, profile `sqlserver`); run with
//! `cargo test --test sqlserver_predicate_plan_tests -- --ignored --nocapture --test-threads=1`.
#![cfg(feature = "sqlserver")]

use pg2any_lib::destinations::dialects::SqlServerDialect;
use pg2any_lib::sql_renderer::{generate_delete_sql, generate_update_sql, RenderContext};
use pg_walstream::{ColumnValue, ReplicaIdentity, RowData};
use std::collections::HashMap;
use std::sync::Arc;
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const DEFAULT_URL: &str = "Server=tcp:127.0.0.1,1433;Database=master;User Id=sa;\
                           Password=Test.123!;TrustServerCertificate=true";
const DB: &str = "pg2any_predicate_plan";
type Tds = Client<Compat<TcpStream>>;

async fn open(db: &str) -> Tds {
    let url = std::env::var("PG2ANY_TEST_SQLSERVER_URL").unwrap_or_else(|_| DEFAULT_URL.into());
    let mut config = Config::from_ado_string(&url).expect("ADO string");
    config.database(db);
    let tcp = TcpStream::connect(config.get_addr()).await.expect("tcp");
    tcp.set_nodelay(true).unwrap();
    Client::connect(config, tcp.compat_write())
        .await
        .expect("tds connect")
}

async fn run(c: &mut Tds, sql: &str) {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_results()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn first_i64(c: &mut Tds, sql: &str) -> i64 {
    let rows = c
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_first_result()
        .await
        .unwrap();
    rows[0].get::<i64, _>(0).unwrap_or(-1)
}

fn render(key: &str, delete: bool) -> String {
    let mappings = HashMap::from([("public".to_string(), "dbo".to_string())]);
    let ctx = RenderContext {
        dialect: &SqlServerDialect,
        schema_mappings: &mappings,
    };
    let keys: Vec<Arc<str>> = vec![Arc::from("code")];
    let old = RowData::from_pairs(vec![("code", ColumnValue::text(key))]);
    if delete {
        generate_delete_sql(&ctx, "public", "kv", &old, &ReplicaIdentity::Default, &keys).unwrap()
    } else {
        let new = RowData::from_pairs(vec![
            ("code", ColumnValue::text(key)),
            ("v", ColumnValue::text("1")),
        ]);
        generate_update_sql(
            &ctx,
            "public",
            "kv",
            &new,
            Some(&old),
            &ReplicaIdentity::Default,
            &keys,
        )
        .unwrap()
    }
}

#[test]
fn ascii_key_predicates_are_plain_literals_and_non_ascii_ones_keep_the_n_prefix() {
    let ascii = render("k123456", true);
    assert!(ascii.ends_with("WHERE [code] = 'k123456';"), "{ascii}");
    let update = render("k123456", false);
    assert!(update.contains("WHERE [code] = 'k123456'"), "{update}");
    let unicode = render("ключ", true);
    assert!(unicode.contains("[code] = N'ключ'"), "{unicode}");
}

#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn update_by_ascii_varchar_key_is_an_index_seek() {
    let mut master = open("master").await;
    run(
        &mut master,
        &format!("IF DB_ID(N'{DB}') IS NULL CREATE DATABASE [{DB}]"),
    )
    .await;
    drop(master);

    let mut c = open(DB).await;
    run(
        &mut c,
        "IF OBJECT_ID(N'dbo.kv') IS NULL BEGIN \
         CREATE TABLE dbo.kv (id INT IDENTITY PRIMARY KEY, code VARCHAR(50) NOT NULL, v INT NOT NULL DEFAULT 0); \
         CREATE INDEX ix_kv_code ON dbo.kv(code); \
         INSERT INTO dbo.kv(code) SELECT TOP (100000) 'k' + CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS VARCHAR(12)) \
         FROM sys.all_objects a CROSS JOIN sys.all_objects b; END",
    )
    .await;

    run(&mut c, "DBCC FREEPROCCACHE").await;
    run(&mut c, &render("k12345", false)).await;
    let reads = first_i64(
        &mut c,
        "SELECT ISNULL(MAX(qs.last_logical_reads), -1) FROM sys.dm_exec_query_stats qs \
         CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st \
         WHERE st.text LIKE N'%k12345%' AND st.text NOT LIKE N'%dm_exec_query_stats%'",
    )
    .await;
    eprintln!("[predicate plan] logical reads of the rendered UPDATE: {reads}");
    // A seek on 100k rows is about 16 reads, a scan of the index several hundred.
    assert!(
        (0..100).contains(&reads),
        "the key predicate scanned the index: {reads} logical reads"
    );
}
