//! Differential: `execute_sql_batch_with_hook` coalesces consecutive DML (CASE-WHEN UPDATE,
//! OR-combined DELETE, multi-value INSERT). The result of one batch must equal applying the same
//! statements one at a time. The unit tests of `coalescing.rs` only compare the group index with
//! its own pairwise implementation; here every destination engine runs both variants on random
//! INSERT/UPDATE/DELETE histories (REPLICA IDENTITY DEFAULT and FULL, repeated updates of a row,
//! key changes, NULLs, delete + re-insert of an id) rendered by the real renderer.
//!
//! `coalesce_commands` is `pub(crate)`, so the batch is applied through the destinations.
//! The SQLite test runs by default; the MySQL and SQL Server ones need their services:
//! `cargo test --test repro_dest_coalescing_diff -- --ignored --nocapture --test-threads=1`.
use pg2any_lib::destinations::dialect::SqlDialect;
use pg2any_lib::destinations::DestinationHandler;
use pg2any_lib::sql_renderer::{
    generate_delete_sql, generate_insert_sql, generate_update_sql, RenderContext,
};
use pg_walstream::{ColumnValue, ReplicaIdentity, RowData};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

type Vals = [Option<String>; 3];
type Dump = BTreeMap<i64, Vals>;

const TABLE: &str = "repro_dest_diff";
const MAX_ID: i64 = 6;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Identity {
    Default,
    Full,
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

fn cv(v: &Option<String>) -> ColumnValue {
    match v {
        Some(s) => ColumnValue::text(s),
        None => ColumnValue::Null,
    }
}

fn full_row(id: i64, v: &Vals) -> RowData {
    RowData::from_pairs(vec![
        ("id", ColumnValue::text(&id.to_string())),
        ("a", cv(&v[0])),
        ("b", cv(&v[1])),
        ("c", cv(&v[2])),
    ])
}

fn key_only(id: i64) -> RowData {
    RowData::from_pairs(vec![("id", ColumnValue::text(&id.to_string()))])
}

fn rand_val(rng: &mut Rng) -> Option<String> {
    if rng.below(6) == 0 {
        None
    } else {
        Some(format!("v{}", rng.below(3)))
    }
}

/// A random history as the statements the live path would render, plus the source's final state.
fn generate(
    seed: u64,
    identity: Identity,
    max_len: u64,
    ctx: &RenderContext,
) -> (Vec<String>, Dump) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut state: Dump = BTreeMap::new();
    let mut stmts = Vec::new();
    let target = 6 + rng.below(max_len - 5);
    let (ri, keys): (ReplicaIdentity, Vec<Arc<str>>) = match identity {
        Identity::Default => (ReplicaIdentity::Default, vec![Arc::from("id")]),
        Identity::Full => (ReplicaIdentity::Full, vec![]),
    };
    while (stmts.len() as u64) < target {
        let free: Vec<i64> = (1..=MAX_ID).filter(|i| !state.contains_key(i)).collect();
        let roll = rng.below(10);
        if state.is_empty() || (roll < 3 && !free.is_empty()) {
            let Some(&id) = free.get(rng.below(free.len().max(1) as u64) as usize) else {
                continue;
            };
            let v: Vals = [rand_val(&mut rng), rand_val(&mut rng), rand_val(&mut rng)];
            stmts.push(generate_insert_sql(ctx, "public", TABLE, &full_row(id, &v)).unwrap());
            state.insert(id, v);
        } else if roll < 8 {
            let ids: Vec<i64> = state.keys().copied().collect();
            let old_id = ids[rng.below(ids.len() as u64) as usize];
            let old = state[&old_id].clone();
            let mut new = old.clone();
            for slot in new.iter_mut() {
                if rng.below(2) == 0 {
                    *slot = rand_val(&mut rng);
                }
            }
            let mut new_id = old_id;
            if rng.below(5) == 0 && !free.is_empty() {
                new_id = free[rng.below(free.len() as u64) as usize];
            }
            let old_data = match identity {
                Identity::Full => Some(full_row(old_id, &old)),
                Identity::Default if new_id != old_id => Some(key_only(old_id)),
                Identity::Default => None,
            };
            let sql = generate_update_sql(
                ctx,
                "public",
                TABLE,
                &full_row(new_id, &new),
                old_data.as_ref(),
                &ri,
                &keys,
            )
            .unwrap();
            stmts.push(sql);
            state.remove(&old_id);
            state.insert(new_id, new);
        } else {
            let ids: Vec<i64> = state.keys().copied().collect();
            let id = ids[rng.below(ids.len() as u64) as usize];
            let old = state.remove(&id).unwrap();
            let old_data = match identity {
                Identity::Full => full_row(id, &old),
                Identity::Default => key_only(id),
            };
            stmts.push(generate_delete_sql(ctx, "public", TABLE, &old_data, &ri, &keys).unwrap());
        }
    }
    (stmts, state)
}

// ---------------------------------------------------------------- backends

enum Db {
    Sqlite {
        dest: pg2any_lib::destinations::SQLiteDestination,
        pool: sqlx::SqlitePool,
        _dir: tempfile::TempDir,
    },
    #[cfg(feature = "mysql")]
    MySql {
        dest: pg2any_lib::destinations::MySQLDestination,
        pool: mysql_async::Pool,
        db: String,
    },
    #[cfg(feature = "sqlserver")]
    SqlServer {
        dest: pg2any_lib::destinations::SqlServerDestination,
        client: SqlServerClient,
    },
}

#[cfg(feature = "sqlserver")]
type SqlServerClient = tiberius::Client<tokio_util::compat::Compat<tokio::net::TcpStream>>;

impl Db {
    fn name(&self) -> &'static str {
        match self {
            Db::Sqlite { .. } => "SQLite",
            #[cfg(feature = "mysql")]
            Db::MySql { .. } => "MySQL",
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { .. } => "SQL Server",
        }
    }

    fn dialect(&self) -> &'static dyn SqlDialect {
        match self {
            Db::Sqlite { dest, .. } => dest.dialect(),
            #[cfg(feature = "mysql")]
            Db::MySql { dest, .. } => dest.dialect(),
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { dest, .. } => dest.dialect(),
        }
    }

    fn mapped_schema(&self) -> String {
        match self {
            Db::Sqlite { .. } => "main".into(),
            #[cfg(feature = "mysql")]
            Db::MySql { db, .. } => db.clone(),
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { .. } => "dbo".into(),
        }
    }

    async fn sqlite() -> Db {
        use sqlx::sqlite::SqliteConnectOptions;
        // tmpfs when there is one: a file-backed database fsyncs every one-statement transaction
        let dir = tempfile::tempdir_in("/dev/shm")
            .or_else(|_| tempfile::tempdir())
            .unwrap();
        let path = dir.path().join("diff.db");
        let opts = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();
        sqlx::query(
            "CREATE TABLE repro_dest_diff (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut dest = pg2any_lib::destinations::SQLiteDestination::new();
        dest.connect(path.to_str().unwrap()).await.unwrap();
        Db::Sqlite {
            dest,
            pool,
            _dir: dir,
        }
    }

    #[cfg(feature = "mysql")]
    async fn mysql() -> Db {
        use mysql_async::prelude::*;
        let url = std::env::var("PG2ANY_TEST_MYSQL_URL")
            .unwrap_or_else(|_| "mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db".into());
        let opts = mysql_async::Opts::from_url(&url).unwrap();
        let db = opts.db_name().unwrap().to_string();
        let pool = mysql_async::Pool::new(opts);
        let mut conn = pool.get_conn().await.unwrap();
        conn.query_drop(format!("DROP TABLE IF EXISTS `{db}`.`{TABLE}`"))
            .await
            .unwrap();
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`{TABLE}` (id BIGINT PRIMARY KEY, a VARCHAR(8), b VARCHAR(8), c VARCHAR(8))"
        ))
        .await
        .unwrap();
        drop(conn);
        let mut dest = pg2any_lib::destinations::MySQLDestination::new();
        dest.connect(&url).await.unwrap();
        dest.set_schema_mappings(HashMap::from([("public".to_string(), db.clone())]));
        Db::MySql { dest, pool, db }
    }

    #[cfg(feature = "sqlserver")]
    async fn sqlserver() -> Db {
        use tokio_util::compat::TokioAsyncWriteCompatExt;
        let url = std::env::var("PG2ANY_TEST_SQLSERVER_URL").unwrap_or_else(|_| {
            "Server=tcp:127.0.0.1,1433;Database=cdc_db;User Id=sa;Password=Test.123!;TrustServerCertificate=true".into()
        });
        let config = tiberius::Config::from_ado_string(&url).unwrap();
        let open = |config: tiberius::Config| async move {
            let tcp = tokio::net::TcpStream::connect(config.get_addr())
                .await
                .unwrap();
            tcp.set_nodelay(true).unwrap();
            tiberius::Client::connect(config, tcp.compat_write())
                .await
                .unwrap()
        };
        let mut master = config.clone();
        master.database("master");
        let mut c = open(master).await;
        c.simple_query("IF DB_ID(N'cdc_db') IS NULL CREATE DATABASE [cdc_db]")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        drop(c);
        let mut client = open(config).await;
        client
            .simple_query(format!(
                "DROP TABLE IF EXISTS [dbo].[{TABLE}]; CREATE TABLE [dbo].[{TABLE}] (id BIGINT PRIMARY KEY, a VARCHAR(8), b VARCHAR(8), c VARCHAR(8))"
            ))
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        let mut dest = pg2any_lib::destinations::SqlServerDestination::new();
        dest.connect(&url).await.unwrap();
        Db::SqlServer { dest, client }
    }

    async fn reset(&mut self) {
        match self {
            Db::Sqlite { pool, .. } => {
                sqlx::query("DELETE FROM repro_dest_diff")
                    .execute(&*pool)
                    .await
                    .unwrap();
            }
            #[cfg(feature = "mysql")]
            Db::MySql { pool, db, .. } => {
                use mysql_async::prelude::*;
                let mut conn = pool.get_conn().await.unwrap();
                conn.query_drop(format!("DELETE FROM `{db}`.`{TABLE}`"))
                    .await
                    .unwrap();
            }
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { client, .. } => {
                client
                    .simple_query(format!("DELETE FROM [dbo].[{TABLE}]"))
                    .await
                    .unwrap()
                    .into_results()
                    .await
                    .unwrap();
            }
        }
    }

    async fn apply(&mut self, stmts: &[String]) -> Result<(), String> {
        let r = match self {
            Db::Sqlite { dest, .. } => dest.execute_sql_batch_with_hook(stmts, None).await,
            #[cfg(feature = "mysql")]
            Db::MySql { dest, .. } => dest.execute_sql_batch_with_hook(stmts, None).await,
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { dest, .. } => dest.execute_sql_batch_with_hook(stmts, None).await,
        };
        r.map_err(|e| e.to_string())
    }

    async fn dump(&mut self) -> Dump {
        let mut out = Dump::new();
        match self {
            Db::Sqlite { pool, .. } => {
                let rows: Vec<(i64, Option<String>, Option<String>, Option<String>)> =
                    sqlx::query_as("SELECT id, a, b, c FROM repro_dest_diff ORDER BY id")
                        .fetch_all(&*pool)
                        .await
                        .unwrap();
                for (id, a, b, c) in rows {
                    out.insert(id, [a, b, c]);
                }
            }
            #[cfg(feature = "mysql")]
            Db::MySql { pool, db, .. } => {
                use mysql_async::prelude::*;
                let mut conn = pool.get_conn().await.unwrap();
                let rows: Vec<(i64, Option<String>, Option<String>, Option<String>)> = conn
                    .query(format!(
                        "SELECT id, a, b, c FROM `{db}`.`{TABLE}` ORDER BY id"
                    ))
                    .await
                    .unwrap();
                for (id, a, b, c) in rows {
                    out.insert(id, [a, b, c]);
                }
            }
            #[cfg(feature = "sqlserver")]
            Db::SqlServer { client, .. } => {
                let rows = client
                    .query(
                        format!("SELECT id, a, b, c FROM [dbo].[{TABLE}] ORDER BY id"),
                        &[],
                    )
                    .await
                    .unwrap()
                    .into_first_result()
                    .await
                    .unwrap();
                for r in rows {
                    let s = |i: usize| r.get::<&str, _>(i).map(str::to_string);
                    out.insert(r.get::<i64, _>(0).unwrap(), [s(1), s(2), s(3)]);
                }
            }
        }
        out
    }
}

// ---------------------------------------------------------------- differential check

enum Outcome {
    Same,
    /// The one-by-one run itself failed: not a coalescing question.
    Invalid,
    Differ {
        one_by_one: Dump,
        batched: Result<Dump, String>,
    },
}

async fn check(db: &mut Db, stmts: &[String]) -> Outcome {
    db.reset().await;
    for s in stmts {
        if db.apply(std::slice::from_ref(s)).await.is_err() {
            return Outcome::Invalid;
        }
    }
    let one_by_one = db.dump().await;
    db.reset().await;
    match db.apply(stmts).await {
        Err(e) => Outcome::Differ {
            one_by_one,
            batched: Err(e),
        },
        Ok(()) => {
            let batched = db.dump().await;
            if batched == one_by_one {
                Outcome::Same
            } else {
                Outcome::Differ {
                    one_by_one,
                    batched: Ok(batched),
                }
            }
        }
    }
}

async fn shrink(db: &mut Db, mut stmts: Vec<String>) -> Vec<String> {
    'again: loop {
        for i in 0..stmts.len() {
            let mut candidate = stmts.clone();
            candidate.remove(i);
            if matches!(check(db, &candidate).await, Outcome::Differ { .. }) {
                stmts = candidate;
                continue 'again;
            }
        }
        return stmts;
    }
}

async fn run_differential(mut db: Db, sequences: u64, max_len: u64) {
    let (mut same, mut invalid, mut differ) = (0u32, 0u32, 0u32);
    let mut harness_bad = 0u32;
    let mut reports = Vec::new();
    let mut kinds: BTreeMap<String, u32> = BTreeMap::new();
    let mut shown: BTreeMap<String, u32> = BTreeMap::new();
    let schema = db.mapped_schema();
    let mappings = HashMap::from([("public".to_string(), schema)]);
    let dialect = db.dialect();
    for identity in [Identity::Default, Identity::Full] {
        for seed in 1..=sequences {
            let ctx = RenderContext {
                dialect,
                schema_mappings: &mappings,
            };
            let (stmts, model) = generate(seed, identity, max_len, &ctx);
            match check(&mut db, &stmts).await {
                Outcome::Same => {
                    same += 1;
                    // sanity: the sequential result is the source's final state
                    db.reset().await;
                    for s in &stmts {
                        db.apply(std::slice::from_ref(s)).await.unwrap();
                    }
                    if db.dump().await != model {
                        harness_bad += 1;
                    }
                }
                Outcome::Invalid => invalid += 1,
                Outcome::Differ { batched, .. } => {
                    differ += 1;
                    let kind = match &batched {
                        Err(e) => format!(
                            "{identity:?}: the batch fails where one-by-one succeeds ({})",
                            e.rsplit(':')
                                .next()
                                .unwrap_or("")
                                .trim()
                                .chars()
                                .take(60)
                                .collect::<String>()
                        ),
                        Ok(_) => {
                            format!("{identity:?}: the batch succeeds with DIFFERENT DATA (silent)")
                        }
                    };
                    *kinds.entry(kind.clone()).or_default() += 1;
                    let n = shown.entry(kind).or_default();
                    if *n < 2 {
                        *n += 1;
                        let min = shrink(&mut db, stmts.clone()).await;
                        let Outcome::Differ {
                            one_by_one,
                            batched,
                        } = check(&mut db, &min).await
                        else {
                            unreachable!()
                        };
                        let mut text = format!(
                            "{identity:?} seed {seed}: {} statements shrunk to {}\n",
                            stmts.len(),
                            min.len()
                        );
                        for s in &min {
                            text.push_str(&format!("    {s}\n"));
                        }
                        text.push_str(&format!(
                            "  one at a time: {one_by_one:?}\n  one batch:     {batched:?}\n"
                        ));
                        reports.push(text);
                    }
                }
            }
        }
    }
    for (kind, n) in &kinds {
        eprintln!("[{}] {n} x {kind}", db.name());
    }
    eprintln!(
        "[{}] sequences: {} identical, {} differ, {} invalid (one-by-one failed), {} where the sequential result != the source model (harness check)",
        db.name(), same, differ, invalid, harness_bad
    );
    for r in &reports {
        eprintln!("[{}] MISMATCH {r}", db.name());
    }
    assert_eq!(
        harness_bad, 0,
        "harness bug: sequential apply does not reproduce the source model"
    );
    assert_eq!(
        differ, 0,
        "batched (coalesced) apply differs from one-by-one apply in {differ} sequences"
    );
}

#[tokio::test]
async fn sqlite_batch_equals_one_by_one() {
    run_differential(Db::sqlite().await, 150, 30).await;
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "needs the MySQL service (docker-compose.snapshot-test.yml, profile mysql)"]
async fn mysql_batch_equals_one_by_one() {
    run_differential(Db::mysql().await, 100, 30).await;
}

#[cfg(feature = "sqlserver")]
#[tokio::test]
#[ignore = "needs the SQL Server service (docker-compose.snapshot-test.yml, profile sqlserver)"]
async fn sqlserver_batch_equals_one_by_one() {
    run_differential(Db::sqlserver().await, 100, 30).await;
}
