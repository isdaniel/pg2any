use super::coalescing::{coalesce_commands, QuoteStyle};
use super::destination_factory::{DestinationHandler, PreCommitHook};
use crate::destinations::dialect::SqlDialect;
use crate::error::{CdcError, Result};
use async_trait::async_trait;
use sqlx::{
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    SqlitePool,
};
use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use tracing::{debug, info};

// ============================================================================
// SQLite Destination Implementation
// ============================================================================

/// SQLite's default `SQLITE_MAX_COMPOUND_SELECT`: the coalesced UPDATE statements join their rows
/// with `UNION ALL`, so a group is never larger than this.
const MAX_ROWS_PER_INSERT: usize = 500;

/// SQLite destination implementation with batch INSERT/UPDATE/DELETE support
///
/// This implementation uses sqlx for database operations with async support.
/// SQLite connections are managed through sqlx's connection pool.
pub struct SQLiteDestination {
    pool: Option<SqlitePool>,
    /// What `connect` used, so `begin_snapshot_writes` can open a snapshot-only pool.
    connect_options: Option<SqliteConnectOptions>,
    database_path: Option<String>,
    max_rows_per_insert: usize,
}

impl SQLiteDestination {
    /// Create a new SQLite destination instance
    pub fn new() -> Self {
        Self {
            pool: None,
            connect_options: None,
            database_path: None,
            max_rows_per_insert: MAX_ROWS_PER_INSERT,
        }
    }
}

impl SQLiteDestination {
    /// The identifiers go through the dialect's quoting, which doubles an embedded quote.
    fn snapshot_probe_sql(&self, schema: &str, table: &str) -> String {
        let mut qualified = String::new();
        self.dialect().qualify_table(schema, table, &mut qualified);
        format!("SELECT 1 FROM {qualified} LIMIT 1")
    }
}

impl Default for SQLiteDestination {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DestinationHandler for SQLiteDestination {
    async fn connect(&mut self, connection_string: &str) -> Result<()> {
        // Parse connection string - for SQLite, this is typically just a file path
        // Support formats like:
        // - "file:///path/to/database.db"
        // - "sqlite:///path/to/database.db"
        // - "/path/to/database.db"
        // - "database.db"
        let db_path = if connection_string.starts_with("file://") {
            connection_string
                .strip_prefix("file://")
                .unwrap_or(connection_string)
        } else if connection_string.starts_with("sqlite://") {
            connection_string
                .strip_prefix("sqlite://")
                .unwrap_or(connection_string)
        } else {
            connection_string
        };

        // Create parent directory if it doesn't exist
        if let Some(parent) = Path::new(db_path).parent() {
            if tokio::fs::metadata(parent).await.is_err() {
                tokio::fs::create_dir_all(parent).await.map_err(|e| {
                    CdcError::generic(format!(
                        "Failed to create directory for SQLite database: {e}"
                    ))
                })?;
            }
        }

        // Create connection options
        let mut options =
            SqliteConnectOptions::from_str(&format!("sqlite://{db_path}")).map_err(|e| {
                CdcError::generic(format!(
                    "Failed to parse SQLite connection string '{db_path}': {e}"
                ))
            })?;

        // Configure options
        options = options
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .foreign_keys(true);

        self.connect_options = Some(options.clone());

        // Create connection pool
        let pool = SqlitePool::connect_with(options).await.map_err(|e| {
            CdcError::generic(format!(
                "Failed to connect to SQLite database '{db_path}': {e}"
            ))
        })?;

        self.pool = Some(pool);
        self.database_path = Some(db_path.to_string());

        info!("Connected to SQLite database: {}", db_path);
        Ok(())
    }

    // SQLite does not use schema/database namespacing like MySQL, so schema mappings are not needed
    fn set_schema_mappings(&mut self, _mappings: HashMap<String, String>) {}

    fn set_max_rows_per_insert(&mut self, max_rows: usize) {
        if max_rows > 0 {
            self.max_rows_per_insert = max_rows.min(MAX_ROWS_PER_INSERT);
        }
    }

    fn dialect(&self) -> &'static dyn SqlDialect {
        use crate::destinations::dialects::SqliteDialect;
        static D: SqliteDialect = SqliteDialect;
        &D
    }

    async fn execute_sql_batch_with_hook(
        &mut self,
        commands: &[String],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        if commands.is_empty() {
            return Ok(());
        }

        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| CdcError::generic("SQLite pool not initialized"))?;

        // Coalesce consecutive DML statements before executing:
        // - INSERT → multi-value INSERT
        // - UPDATE → CASE-WHEN batch UPDATE
        // - DELETE → OR-combined WHERE clause
        let coalesced = coalesce_commands(
            commands,
            u64::MAX,
            QuoteStyle::DoubleQuote,
            self.max_rows_per_insert,
        );

        if coalesced.len() < commands.len() {
            debug!(
                "Coalesced {} commands into {} statements (reduction: {:.1}%)",
                commands.len(),
                coalesced.len(),
                (1.0 - coalesced.len() as f64 / commands.len() as f64) * 100.0
            );
        }

        super::common::execute_sqlx_batch_with_hook(pool, coalesced, pre_commit_hook, "SQLite")
            .await
    }

    async fn execute_bulk_insert_with_hook(
        &mut self,
        table: &str,
        columns: &[String],
        rows: &[Vec<String>],
        pre_commit_hook: Option<PreCommitHook>,
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let sqls = super::bulk_insert::build_chunked_multi_value_inserts(
            table,
            columns,
            rows,
            None,
            Some(self.max_rows_per_insert),
        );
        // Already chunked by `max_rows_per_insert`: coalescing would only copy each statement.
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| CdcError::generic("SQLite pool not initialized"))?;
        let statements = sqls.into_iter().map(std::borrow::Cow::Owned).collect();
        super::common::execute_sqlx_batch_with_hook(pool, statements, pre_commit_hook, "SQLite")
            .await
    }

    async fn snapshot_table_is_empty(&mut self, schema: &str, table: &str) -> Result<bool> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| CdcError::generic("SQLite pool not initialized"))?;
        let sql = self.snapshot_probe_sql(schema, table);
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_optional(pool)
            .await
            .map_err(|e| {
                CdcError::generic(format!("SQLite snapshot emptiness probe failed: {e}"))
            })?;
        Ok(row.is_none())
    }

    /// Reads the column names from the catalog: SQLite reads a double-quoted name that matches no
    /// column as a string literal, so a `SELECT "missing" FROM t` probe would succeed.
    async fn snapshot_check_columns(
        &mut self,
        _schema: &str,
        table: &str,
        columns: &[String],
    ) -> Result<()> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| CdcError::generic("SQLite pool not initialized"))?;
        let sql = format!(
            "SELECT name FROM pragma_table_info('{}')",
            table.replace('\'', "''")
        );
        let existing: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(pool)
            .await
            .map_err(|e| CdcError::generic(format!("SQLite snapshot column probe failed: {e}")))?;
        let mut missing: Vec<&str> = Vec::new();
        for column in columns
            .iter()
            .map(String::as_str)
            .filter(|c| !existing.iter().any(|e| e.eq_ignore_ascii_case(c)))
        {
            // `rowid`, `_rowid_` and `oid` are writable but not in the catalog; a table-qualified
            // name that matches no column is an error (a bare double-quoted one reads as a string).
            let (mut table_sql, mut column_sql) = (String::new(), String::new());
            self.dialect().quote_identifier(table, &mut table_sql);
            self.dialect().quote_identifier(column, &mut column_sql);
            let probe = format!("SELECT {table_sql}.{column_sql} FROM {table_sql} LIMIT 0");
            if sqlx::query(sqlx::AssertSqlSafe(probe))
                .fetch_all(pool)
                .await
                .is_err()
            {
                missing.push(column);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        Err(CdcError::generic(format!(
            "SQLite snapshot column probe failed: no such column: {}",
            missing.join(", ")
        )))
    }

    /// The `truncate` policy and the clean-up of an interrupted snapshot clear the tables in name
    /// order, before any writer exists, so the handler's own pool (foreign keys enforced) would
    /// refuse to delete a parent whose children are still there. Like the writers, this runs on a
    /// connection with enforcement off; the live handler's pool is untouched.
    async fn snapshot_truncate_table(&mut self, schema: &str, table: &str) -> Result<()> {
        let Some(sql) = self.dialect().truncate_table_sql(schema, table) else {
            return Ok(());
        };
        let options = self
            .connect_options
            .clone()
            .ok_or_else(|| CdcError::generic("SQLite pool not initialized"))?;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options.foreign_keys(false));
        let result = super::common::execute_sqlx_batch_with_hook(
            &pool,
            vec![std::borrow::Cow::Owned(sql)],
            None,
            "SQLite",
        )
        .await;
        pool.close().await;
        result
    }

    /// The copy order is not the foreign-key order, and `PRAGMA foreign_keys` is per connection
    /// and ignored inside a transaction, so the snapshot writes through its own single-connection
    /// pool with enforcement off. The live path has its own handler and keeps enforcement on.
    fn begin_snapshot_writes(&mut self) {
        if let Some(options) = &self.connect_options {
            self.pool = Some(
                SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect_lazy_with(options.clone().foreign_keys(false)),
            );
        }
    }

    fn max_snapshot_writers(&self) -> usize {
        1
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(pool) = &self.pool {
            pool.close().await;
        }
        self.pool = None;
        self.connect_options = None;
        self.database_path = None;
        info!("SQLite connection closed successfully");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_probe_quotes_hostile_identifiers() {
        let destination = SQLiteDestination::new();
        assert_eq!(
            destination.snapshot_probe_sql("main", "Snap\"Mixed"),
            "SELECT 1 FROM \"Snap\"\"Mixed\" LIMIT 1"
        );
        assert_eq!(
            destination.snapshot_probe_sql("main", "x\"; DROP TABLE users; --"),
            "SELECT 1 FROM \"x\"\"; DROP TABLE users; --\" LIMIT 1"
        );
    }

    async fn connected(dir: &tempfile::TempDir) -> SQLiteDestination {
        let mut dest = SQLiteDestination::new();
        let path = dir.path().join("snap.db");
        dest.connect(path.to_str().unwrap()).await.unwrap();
        dest
    }

    #[tokio::test]
    async fn snapshot_table_is_empty_true_then_false() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        dest.execute_sql_batch_with_hook(
            &["CREATE TABLE \"users\" (id INTEGER PRIMARY KEY);".to_string()],
            None,
        )
        .await
        .unwrap();

        assert!(dest
            .snapshot_table_is_empty("public", "users")
            .await
            .unwrap());

        dest.execute_sql_batch_with_hook(
            &["INSERT INTO \"users\" (id) VALUES (1);".to_string()],
            None,
        )
        .await
        .unwrap();

        assert!(!dest
            .snapshot_table_is_empty("public", "users")
            .await
            .unwrap());
    }

    // Each batch inlines its values, so its text is unique; a cached statement per batch would
    // keep up to 100 batches (megabytes each) alive per connection.
    #[tokio::test]
    async fn batches_do_not_fill_the_statement_cache() {
        use sqlx::Connection;
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        dest.execute_sql_batch_with_hook(
            &["CREATE TABLE \"users\" (id INTEGER PRIMARY KEY);".to_string()],
            None,
        )
        .await
        .unwrap();
        for id in 1..=3 {
            dest.execute_bulk_insert_with_hook(
                "\"users\"",
                &["id".to_string()],
                &[vec![id.to_string()]],
                None,
            )
            .await
            .unwrap();
        }

        let conn = dest.pool.as_ref().unwrap().acquire().await.unwrap();
        assert_eq!(conn.cached_statements_size(), 0);
    }

    async fn foreign_keys(dest: &SQLiteDestination) -> i64 {
        sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(dest.pool.as_ref().unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn snapshot_writers_copy_without_foreign_keys_and_the_live_handler_keeps_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut live = connected(&dir).await;
        live.execute_sql_batch_with_hook(
            &[
                "CREATE TABLE \"parent\" (id INTEGER PRIMARY KEY);".to_string(),
                "CREATE TABLE \"child\" (id INTEGER PRIMARY KEY, \
                 parent_id INTEGER REFERENCES \"parent\"(id));"
                    .to_string(),
            ],
            None,
        )
        .await
        .unwrap();
        let orphan = ["INSERT INTO \"child\" (id, parent_id) VALUES (1, 7);".to_string()];

        let mut writer = connected(&dir).await;
        assert_eq!(foreign_keys(&writer).await, 1);
        writer.begin_snapshot_writes();
        assert_eq!(foreign_keys(&writer).await, 0);
        writer
            .execute_sql_batch_with_hook(&orphan, None)
            .await
            .expect("a child row may precede its parent during the snapshot");
        writer
            .execute_sql_batch_with_hook(
                &["INSERT INTO \"parent\" (id) VALUES (7);".to_string()],
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            foreign_keys(&live).await,
            1,
            "the live handler is untouched"
        );
        live.execute_sql_batch_with_hook(
            &["INSERT INTO \"child\" (id, parent_id) VALUES (2, 99);".to_string()],
            None,
        )
        .await
        .expect_err("the live path still enforces foreign keys");
    }

    #[tokio::test]
    async fn snapshot_check_columns_names_the_missing_column() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        dest.execute_sql_batch_with_hook(
            &["CREATE TABLE \"users\" (id INTEGER PRIMARY KEY, name TEXT);".to_string()],
            None,
        )
        .await
        .unwrap();
        let cols = |names: &[&str]| names.iter().map(|c| c.to_string()).collect::<Vec<_>>();

        dest.snapshot_check_columns("public", "users", &cols(&["id", "name"]))
            .await
            .unwrap();
        let err = dest
            .snapshot_check_columns("public", "users", &cols(&["id", "extra"]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("extra"), "{err}");
        assert!(dest
            .snapshot_check_columns("public", "no_such_table", &cols(&["id"]))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn snapshot_check_columns_accepts_the_rowid_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        for ddl in [
            "CREATE TABLE \"plain\" (v TEXT);",
            "CREATE TABLE \"nowid\" (id INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID;",
        ] {
            dest.execute_sql_batch_with_hook(&[ddl.to_string()], None)
                .await
                .unwrap();
        }
        let cols = |names: &[&str]| names.iter().map(|c| c.to_string()).collect::<Vec<_>>();

        // SQLite writes `oid`, `rowid` and `_rowid_` into the implicit rowid although the catalog
        // does not list them.
        for alias in ["oid", "rowid", "_rowid_"] {
            dest.snapshot_check_columns("public", "plain", &cols(&[alias, "v"]))
                .await
                .unwrap_or_else(|e| panic!("{alias}: {e}"));
        }
        // A really missing column, and an alias of a table that has no rowid, are still rejected.
        assert!(dest
            .snapshot_check_columns("public", "plain", &cols(&["v", "nope"]))
            .await
            .is_err());
        assert!(dest
            .snapshot_check_columns("public", "nowid", &cols(&["oid"]))
            .await
            .is_err());
    }

    /// `truncate` clears the published tables in name order: a parent sorting before its child
    /// must not be refused because the child rows are still there, and the live pool keeps
    /// enforcing foreign keys afterwards.
    #[tokio::test]
    async fn snapshot_truncate_table_ignores_foreign_keys_but_the_live_pool_keeps_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        dest.execute_sql_batch_with_hook(
            &[
                "CREATE TABLE \"a_parent\" (id INTEGER PRIMARY KEY);".to_string(),
                "CREATE TABLE \"b_child\" (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES \"a_parent\"(id));".to_string(),
                "INSERT INTO \"a_parent\" (id) VALUES (1), (2);".to_string(),
                "INSERT INTO \"b_child\" (id, pid) VALUES (10, 1), (11, 2);".to_string(),
            ],
            None,
        )
        .await
        .unwrap();

        dest.snapshot_truncate_table("main", "a_parent")
            .await
            .unwrap();
        dest.snapshot_truncate_table("main", "b_child")
            .await
            .unwrap();
        assert!(dest
            .snapshot_table_is_empty("main", "a_parent")
            .await
            .unwrap());
        assert!(dest
            .snapshot_table_is_empty("main", "b_child")
            .await
            .unwrap());

        dest.execute_sql_batch_with_hook(
            &["INSERT INTO \"b_child\" (id, pid) VALUES (12, 99);".to_string()],
            None,
        )
        .await
        .expect_err("the live pool still enforces foreign keys");
    }

    #[tokio::test]
    async fn snapshot_table_is_empty_errors_for_missing_table() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;

        assert!(dest
            .snapshot_table_is_empty("public", "no_such_table")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn snapshot_truncate_table_removes_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut dest = connected(&dir).await;
        dest.execute_sql_batch_with_hook(
            &[
                "CREATE TABLE \"users\" (id INTEGER PRIMARY KEY);".to_string(),
                "INSERT INTO \"users\" (id) VALUES (1), (2);".to_string(),
            ],
            None,
        )
        .await
        .unwrap();
        assert!(!dest
            .snapshot_table_is_empty("public", "users")
            .await
            .unwrap());

        dest.snapshot_truncate_table("public", "users")
            .await
            .unwrap();

        assert!(dest
            .snapshot_table_is_empty("public", "users")
            .await
            .unwrap());
    }

    #[test]
    fn max_snapshot_writers_is_one() {
        assert_eq!(SQLiteDestination::new().max_snapshot_writers(), 1);
    }

    #[test]
    fn max_rows_per_insert_is_capped_at_the_compound_select_limit() {
        let mut destination = SQLiteDestination::new();
        destination.set_max_rows_per_insert(5000);
        assert_eq!(destination.max_rows_per_insert, 500);
        destination.set_max_rows_per_insert(10);
        assert_eq!(destination.max_rows_per_insert, 10);
        destination.set_max_rows_per_insert(0);
        assert_eq!(destination.max_rows_per_insert, 10);
    }
}
