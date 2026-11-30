#[cfg(feature = "sqlite")]
pub(crate) async fn execute_sqlx_batch_with_hook(
    pool: &sqlx::SqlitePool,
    commands: Vec<std::borrow::Cow<'_, str>>,
    pre_commit_hook: Option<super::destination_factory::PreCommitHook>,
    db_name: &str,
) -> crate::error::Result<()> {
    let mut tx = pool.begin().await.map_err(|e| {
        crate::error::CdcError::generic(format!("{db_name} BEGIN transaction failed: {e}"))
    })?;

    let total = commands.len();
    for (idx, sql) in commands.into_iter().enumerate() {
        let owned = sql.into_owned();
        // The values are inlined, so a statement is never run twice. Caching it would keep up to
        // a connection's statement-cache capacity (100) of megabyte-sized batches alive.
        if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(owned))
            .persistent(false)
            .execute(&mut *tx)
            .await
        {
            if let Err(rollback_err) = tx.rollback().await {
                tracing::error!(
                    "{db_name} ROLLBACK failed after execution error: {}",
                    rollback_err
                );
            }
            return Err(crate::error::CdcError::generic(format!(
                "{db_name} execute_sql_batch failed at command {}/{}: {}",
                idx + 1,
                total,
                e
            )));
        }
    }

    if let Some(hook) = pre_commit_hook {
        if let Err(e) = hook().await {
            if let Err(rollback_err) = tx.rollback().await {
                tracing::error!(
                    "{db_name} ROLLBACK failed after pre-commit hook error: {}",
                    rollback_err
                );
            }
            return Err(crate::error::CdcError::generic(format!(
                "{db_name} pre-commit hook failed, transaction rolled back: {}",
                e
            )));
        }
    }

    tx.commit().await.map_err(|e| {
        crate::error::CdcError::generic(format!("{db_name} COMMIT transaction failed: {e}"))
    })?;

    Ok(())
}

#[cfg(any(feature = "mysql", feature = "sqlserver"))]
/// `SELECT <columns> FROM <table> WHERE 1 = 0`: reads no row, but fails when the table or a column
/// is missing. Identifiers go through the dialect's quoting.
pub(crate) fn column_probe_sql(
    dialect: &dyn super::dialect::SqlDialect,
    schema: &str,
    table: &str,
    columns: &[String],
) -> String {
    let mut sql = String::from("SELECT ");
    for (i, column) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        dialect.quote_identifier(column, &mut sql);
    }
    sql.push_str(" FROM ");
    dialect.qualify_table(schema, table, &mut sql);
    sql.push_str(" WHERE 1 = 0");
    sql
}

#[cfg(all(test, any(feature = "mysql", feature = "sqlserver")))]
mod column_probe_tests {
    use super::column_probe_sql;
    use crate::destinations::dialects::{MySqlDialect, SqlServerDialect};

    #[test]
    fn the_probe_quotes_every_identifier_per_dialect() {
        let cols = vec!["id".to_string(), "we`ird".to_string()];
        assert_eq!(
            column_probe_sql(&MySqlDialect, "db", "t", &cols),
            "SELECT `id`, `we``ird` FROM `db`.`t` WHERE 1 = 0"
        );
        assert_eq!(
            column_probe_sql(&SqlServerDialect, "dbo", "t", &["id".to_string()]),
            "SELECT [id] FROM [dbo].[t] WHERE 1 = 0"
        );
    }
}
