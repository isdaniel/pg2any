//! The snapshot's destination column probe (`snapshot_check_columns`) against the real MySQL and
//! SQL Server services. Needs `PG2ANY_TEST_MYSQL_URL` / `PG2ANY_TEST_SQLSERVER_URL` (defaults are
//! the docker-compose.snapshot-test.yml services); no PostgreSQL.

use pg2any_lib::destinations::destination_factory::DestinationHandler;

const MYSQL_URL: &str = "mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db";
const SQLSERVER_URL: &str =
    "Server=tcp:127.0.0.1,1433;Database=cdc_db;User Id=sa;Password=Test.123!;TrustServerCertificate=true";

fn cols(names: &[&str]) -> Vec<String> {
    names.iter().map(|c| c.to_string()).collect()
}

async fn check_columns(
    dest: &mut dyn DestinationHandler,
    schema: &str,
    ddl: Vec<String>,
    engine: &str,
) {
    dest.execute_sql_batch_with_hook(&ddl, None).await.unwrap();
    dest.snapshot_check_columns(schema, "repro_snap_cols", &cols(&["id", "name"]))
        .await
        .unwrap_or_else(|e| panic!("{engine}: existing columns must pass: {e}"));
    let err = dest
        .snapshot_check_columns(schema, "repro_snap_cols", &cols(&["id", "extra"]))
        .await
        .expect_err(&format!("{engine}: a missing column must fail"))
        .to_string();
    assert!(
        err.contains("extra"),
        "{engine}: the error names the column: {err}"
    );
    assert!(
        dest.snapshot_check_columns(schema, "repro_snap_no_table", &cols(&["id"]))
            .await
            .is_err(),
        "{engine}: a missing table must fail"
    );
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "needs MySQL (PG2ANY_TEST_MYSQL_URL): S2 column probe"]
async fn mysql_snapshot_check_columns_names_the_missing_column() {
    let url = std::env::var("PG2ANY_TEST_MYSQL_URL").unwrap_or_else(|_| MYSQL_URL.into());
    let mut dest = pg2any_lib::destinations::MySQLDestination::new();
    dest.connect(&url).await.unwrap();
    check_columns(
        &mut dest,
        "cdc_db",
        vec![
            "DROP TABLE IF EXISTS `cdc_db`.`repro_snap_cols`".into(),
            "CREATE TABLE `cdc_db`.`repro_snap_cols` (id BIGINT PRIMARY KEY, name TEXT)".into(),
        ],
        "MySQL",
    )
    .await;
    dest.close().await.unwrap();
}

#[cfg(feature = "sqlserver")]
#[tokio::test]
#[ignore = "needs SQL Server (PG2ANY_TEST_SQLSERVER_URL): S2 column probe"]
async fn sqlserver_snapshot_check_columns_names_the_missing_column() {
    let url = std::env::var("PG2ANY_TEST_SQLSERVER_URL").unwrap_or_else(|_| SQLSERVER_URL.into());
    let mut dest = pg2any_lib::destinations::SqlServerDestination::new();
    dest.connect(&url).await.unwrap();
    check_columns(
        &mut dest,
        "dbo",
        vec![
            "IF OBJECT_ID('dbo.repro_snap_cols') IS NOT NULL DROP TABLE dbo.repro_snap_cols".into(),
            "CREATE TABLE dbo.repro_snap_cols (id BIGINT PRIMARY KEY, name NVARCHAR(50))".into(),
        ],
        "SQL Server",
    )
    .await;
    dest.close().await.unwrap();
}
