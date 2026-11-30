//! Support for the `repro_snapshot_*` tests: an in-process capture of `tracing` events (the
//! library logs through `tracing`; the tests have no subscriber crate) and a small SQLite handle
//! for tables the standard harness DDL does not know.
#![allow(dead_code)]

use std::sync::{Mutex, Once};
use std::time::{Duration, Instant};
use tracing::field::{Field, Visit};
use tracing::{span, Event, Level, Metadata, Subscriber};

static LOGS: Mutex<Vec<(Instant, Level, String)>> = Mutex::new(Vec::new());
static INIT: Once = Once::new();

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

struct Capture;

impl Subscriber for Capture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::INFO
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        LOGS.lock()
            .unwrap()
            .push((Instant::now(), *event.metadata().level(), message.0));
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

/// Call first in every test: callsites registered before a subscriber exists stay disabled.
pub fn init_logs() {
    INIT.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Capture);
    });
}

pub fn log_mark() -> usize {
    LOGS.lock().unwrap().len()
}

/// `(seconds since `t0`, level, message)` of every captured event after `mark`.
pub fn logs_since(mark: usize, t0: Instant) -> Vec<(f64, Level, String)> {
    LOGS.lock().unwrap()[mark..]
        .iter()
        .map(|(at, level, msg)| {
            (
                at.saturating_duration_since(t0).as_secs_f64(),
                *level,
                msg.clone(),
            )
        })
        .collect()
}

pub fn warnings_since(mark: usize) -> Vec<String> {
    LOGS.lock().unwrap()[mark..]
        .iter()
        .filter(|(_, level, _)| *level <= Level::WARN)
        .map(|(_, level, msg)| format!("{level} {msg}"))
        .collect()
}

pub fn lines_containing(mark: usize, needle: &str) -> Vec<String> {
    LOGS.lock().unwrap()[mark..]
        .iter()
        .filter(|(_, _, msg)| msg.contains(needle))
        .map(|(_, level, msg)| format!("{level} {msg}"))
        .collect()
}

pub fn short(text: &str, max: usize) -> String {
    let mut out: String = text.chars().take(max).collect();
    if text.chars().count() > max {
        out.push_str("...");
    }
    out
}

pub fn secs(d: Option<Duration>) -> String {
    d.map_or_else(|| "never".into(), |d| format!("{:.2}s", d.as_secs_f64()))
}

#[cfg(feature = "sqlite")]
#[allow(unused_imports)]
pub use lite::LiteDb;

#[cfg(feature = "sqlite")]
mod lite {
    use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
    use sqlx::{AssertSqlSafe, SqlitePool};
    use std::time::Duration;

    /// A second handle on a destination file (WAL, so it never blocks the client's writer).
    pub struct LiteDb {
        pool: SqlitePool,
    }

    impl LiteDb {
        pub fn open(path: &str) -> Self {
            let options = SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .busy_timeout(Duration::from_secs(30));
            Self {
                pool: SqlitePoolOptions::new()
                    .max_connections(2)
                    .connect_lazy_with(options),
            }
        }

        pub async fn exec(&self, sql: &str) {
            sqlx::query(AssertSqlSafe(sql.to_string()))
                .execute(&self.pool)
                .await
                .unwrap_or_else(|e| panic!("SQLite statement failed: {e}\n  SQL: {sql}"));
        }

        pub async fn count(&self, table: &str) -> i64 {
            self.scalar(&format!("SELECT count(*) FROM \"{table}\""))
                .await
        }

        pub async fn scalar(&self, sql: &str) -> i64 {
            sqlx::query_scalar(AssertSqlSafe(sql.to_string()))
                .fetch_one(&self.pool)
                .await
                .unwrap_or_else(|e| panic!("SQLite query failed: {e}\n  SQL: {sql}"))
        }
    }
}
