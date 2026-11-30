//! Repro tests for the initial-snapshot review findings (S1-S5), live PostgreSQL + SQLite.
//!
//! Regression tests for the snapshot review findings S1-S5 (they started as repros of them); the
//! output (`--nocapture`) carries the evidence. Run one with
//! `PG2ANY_TEST_PG_URL=... cargo test --test repro_snapshot_sqlite <name> -- --ignored --nocapture`.
#![cfg(feature = "sqlite")]

#[allow(dead_code)]
mod repro_snapshot_common;
#[allow(dead_code)]
#[path = "snapshot_common/snapshot_harness.rs"]
mod snapshot_harness;

use pg2any_lib::{Config, SnapshotTargetPolicy};
use repro_snapshot_common::{
    init_logs, lines_containing, log_mark, logs_since, secs, short, warnings_since, LiteDb,
};
use snapshot_harness::{
    client_config, start_client, PgFixture, RunningClient, Scenario, SqliteTarget, Target,
};
use std::time::{Duration, Instant};

const BIG_TIMEOUT: Duration = Duration::from_secs(300);

fn cfg(
    pg: &PgFixture,
    sc: &Scenario,
    target: &SqliteTarget,
    policy: SnapshotTargetPolicy,
) -> Config {
    client_config(pg, sc, target)
        .snapshot_target_policy(policy)
        .snapshot_batch_rows(1_000)
        .build()
        .expect("valid config")
}

async fn launch(cfg: Config, sc: &Scenario) -> RunningClient {
    start_client(cfg, &sc.data_dir.path().join("lsn.metadata")).await
}

async fn expect_err(client: &mut RunningClient, what: &str) -> String {
    match client.wait_err(BIG_TIMEOUT).await {
        Some(e) => e.to_string(),
        None => panic!("the client should have failed ({what}) but it did not"),
    }
}

async fn pg_count(pg: &PgFixture, sc: &Scenario, table: &str) -> i64 {
    pg.query_i64(&format!(
        "SELECT count(*) FROM \"{}\".\"{table}\"",
        sc.schema
    ))
    .await
}

/// `table (id bigint PRIMARY KEY, name text)` with rows `1..=rows` on the source.
async fn pg_table(pg: &PgFixture, sc: &Scenario, table: &str, rows: i64) {
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{table} (id bigint PRIMARY KEY, name text)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{table} SELECT g, 'name-' || g FROM generate_series(1, {rows}) g",
        sc.schema
    ))
    .await;
}

fn marker_text(sc: &Scenario) -> String {
    std::fs::read_to_string(sc.marker_path()).unwrap_or_else(|e| format!("<no marker: {e}>"))
}

// ---------------------------------------------------------------------------------------------
// S1: a deterministic copy error is retried from scratch on every restart
// ---------------------------------------------------------------------------------------------

const S1_ROWS: i64 = 300_000;
const S1_BAD_ROW: i64 = 280_000;

/// The destination rejects row 280,000 (a CHECK, standing in for an oversize value or a message
/// the broker refuses), so every attempt fails near the end of the copy. Four consecutive starts
/// on the same data directory play `restart: always`: the first three may retry (a dropped
/// connection is worth a retry), the fourth must be refused before it touches the destination.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S1 failure cap of the snapshot recovery"]
async fn repro_s1_deterministic_error_recopies_from_scratch_every_restart() {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset("repro_snap_s1").await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite = LiteDb::open(&target.connection_string());
    pg_table(&pg, &sc, "repro_snap_a_ok", S1_ROWS).await;
    lite.exec(&format!(
        "CREATE TABLE repro_snap_a_ok (id INTEGER PRIMARY KEY, \
         name TEXT CHECK (name <> 'name-{S1_BAD_ROW}'))"
    ))
    .await;

    let mut copied = Vec::new();
    let mut refusal = None;
    for attempt in 1..=4 {
        let (mark, t0) = (log_mark(), Instant::now());
        let before = lite.count("repro_snap_a_ok").await;
        let mut client = launch(
            cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
            &sc,
        )
        .await;
        let (mut min_seen, mut max_seen) = (before, before);
        let mut mid_copy = None;
        let error = loop {
            if let Some(e) = client.wait_err(Duration::from_millis(100)).await {
                break e.to_string();
            }
            assert!(!client.is_finished(), "attempt {attempt} ended cleanly");
            let rows = lite.count("repro_snap_a_ok").await;
            min_seen = min_seen.min(rows);
            max_seen = max_seen.max(rows);
            if mid_copy.is_none() && rows > 5_000 {
                mid_copy = Some((
                    pg.query(&format!(
                        "SELECT slot_name, active, xmin, catalog_xmin FROM pg_replication_slots \
                         WHERE slot_name = '{}'",
                        sc.slot
                    ))
                    .await,
                    pg.query(
                        "SELECT pid, backend_type, state, backend_xmin FROM pg_stat_activity \
                         WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()",
                    )
                    .await,
                ));
            }
            assert!(t0.elapsed() < BIG_TIMEOUT, "attempt {attempt} never ended");
        };
        let took = t0.elapsed();
        let left = lite.count("repro_snap_a_ok").await;
        let pinned_after = pg
            .query(
                "SELECT pid, backend_type, state, backend_xmin FROM pg_stat_activity \
                 WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()",
            )
            .await;
        println!("=== S1 attempt {attempt}: took {took:.1?}");
        println!("  destination rows at start {before}; lowest seen {min_seen}; highest seen {max_seen}; left behind {left}");
        println!(
            "  rows reset (re-truncated) during this attempt: {}",
            min_seen < before
        );
        println!("  error: {}", short(&error, 300));
        println!("  marker: {}", marker_text(&sc));
        println!(
            "  slots after failure: {}; backends pinning an xmin after failure: {pinned_after:?}",
            pg.slot_count(&sc.slot).await
        );
        println!("  mid-copy slot/xmin sample: {mid_copy:?}");
        for line in lines_containing(mark, "Initial snapshot planned") {
            println!("  planned: {line}");
        }
        for (at, level, msg) in logs_since(mark, t0) {
            if msg.contains("truncating") || msg.contains("initial snapshot starting") {
                println!("  log +{at:.2}s {level} {}", short(&msg, 160));
            }
        }
        if attempt == 4 {
            refusal = Some((error, took, before, min_seen, left));
        } else {
            copied.push(left.max(max_seen));
        }
    }

    assert!(
        copied.iter().all(|rows| *rows >= S1_BAD_ROW / 2),
        "the first three attempts are retried from scratch (rows reached per attempt: {copied:?})"
    );
    let (error, took, before, min_seen, left) = refusal.unwrap();
    assert!(
        error.contains("failed 3 time(s)") && error.contains("280000"),
        "the 4th start must be refused with the failure count and the last error: {error}"
    );
    assert!(
        took < Duration::from_secs(30),
        "the refusal must come at startup, not after a copy ({took:.1?})"
    );
    assert!(
        min_seen == before && left == before,
        "the refused start must leave the destination alone (before {before}, lowest {min_seen}, after {left})"
    );
}

// ---------------------------------------------------------------------------------------------
// S2: a destination column mismatch surfaces only after the first table was copied
// ---------------------------------------------------------------------------------------------

const S2_ROWS: i64 = 300_000;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S2 a missing destination column fails before any row is copied"]
async fn repro_s2_missing_destination_column_fails_after_first_table_is_copied() {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset("repro_snap_s2").await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite = LiteDb::open(&target.connection_string());
    let schema = sc.schema.clone();

    // `z_bad` is created FIRST on the source (lower oid): any order other than creation order is
    // the reader's own.
    pg.exec(&format!(
        "CREATE TABLE \"{schema}\".repro_snap_z_bad (id bigint PRIMARY KEY, name text, extra text)"
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{schema}\".repro_snap_z_bad SELECT g, 'z-' || g, 'x' FROM generate_series(1, 10) g"
    ))
    .await;
    pg_table(&pg, &sc, "repro_snap_a_ok", S2_ROWS).await;
    lite.exec("CREATE TABLE repro_snap_a_ok (id INTEGER PRIMARY KEY, name TEXT)")
        .await;
    // The destination copy of z_bad lacks `extra`.
    lite.exec("CREATE TABLE repro_snap_z_bad (id INTEGER PRIMARY KEY, name TEXT)")
        .await;

    let t0 = Instant::now();
    let mark = log_mark();
    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    let (mut first_rows, mut all_rows) = (None, None);
    let error = loop {
        if let Some(e) = client.wait_err(Duration::from_millis(20)).await {
            break e.to_string();
        }
        assert!(!client.is_finished(), "the client ended cleanly");
        let rows = lite.count("repro_snap_a_ok").await;
        if rows > 0 && first_rows.is_none() {
            first_rows = Some(t0.elapsed());
        }
        if rows == S2_ROWS && all_rows.is_none() {
            all_rows = Some(t0.elapsed());
        }
        assert!(t0.elapsed() < BIG_TIMEOUT, "the client never failed");
    };
    let failed_at = t0.elapsed();
    let a_at_failure = lite.count("repro_snap_a_ok").await;
    println!("=== S2 timeline (client start = 0)");
    println!("  first a_ok row at {}", secs(first_rows));
    println!("  a_ok fully copied ({S2_ROWS} rows) at {}", secs(all_rows));
    println!(
        "  client failed at {failed_at:.2?} with a_ok = {a_at_failure} rows, z_bad = {} rows",
        lite.count("repro_snap_z_bad").await
    );
    println!("  error: {}", short(&error, 300));
    println!("  marker: {}", marker_text(&sc));
    for (at, level, msg) in logs_since(mark, t0) {
        println!("  log +{at:.2}s {level} {}", short(&msg, 140));
    }

    // Reader order: repair z_bad and copy again; which table gets rows first?
    lite.exec("DROP TABLE repro_snap_z_bad").await;
    lite.exec("CREATE TABLE repro_snap_z_bad (id INTEGER PRIMARY KEY, name TEXT, extra TEXT)")
        .await;
    lite.exec("DELETE FROM repro_snap_a_ok").await;
    let t1 = Instant::now();
    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    let (mut first_a, mut first_z) = (None, None);
    loop {
        let (a, z) = (
            lite.count("repro_snap_a_ok").await,
            lite.count("repro_snap_z_bad").await,
        );
        if a > 0 && first_a.is_none() {
            first_a = Some(t1.elapsed());
        }
        if z > 0 && first_z.is_none() {
            first_z = Some(t1.elapsed());
        }
        if a == S2_ROWS && z == 10 {
            break;
        }
        assert!(
            !client.is_finished() && t1.elapsed() < BIG_TIMEOUT,
            "the repaired run did not finish: {:?}",
            client.wait_err(Duration::from_secs(1)).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("=== S2 reader order (z_bad created first on the source)");
    println!(
        "  first a_ok row {}, first z_bad row {}",
        secs(first_a),
        secs(first_z)
    );
    client.stop().await.expect("clean shutdown");

    assert_eq!(
        a_at_failure, 0,
        "z_bad's missing column was only found after a_ok had {a_at_failure} rows copied \
         (failure after {failed_at:.2?}); prepare_targets should have caught it before the copy"
    );
}

// ---------------------------------------------------------------------------------------------
// S3: tables are copied in name order, foreign keys in the destination are enforced
// ---------------------------------------------------------------------------------------------

async fn fk_scenario(tag: &str, parent: &str, child: &str) -> Result<(), String> {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset(tag).await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite = LiteDb::open(&target.connection_string());
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{parent} (id bigint PRIMARY KEY)",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "CREATE TABLE \"{}\".{child} (id bigint PRIMARY KEY, parent_id bigint REFERENCES \"{}\".{parent}(id))",
        sc.schema, sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{parent} SELECT g FROM generate_series(1, 1000) g",
        sc.schema
    ))
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".{child} SELECT g, g FROM generate_series(1, 1000) g",
        sc.schema
    ))
    .await;
    lite.exec(&format!("CREATE TABLE {parent} (id INTEGER PRIMARY KEY)"))
        .await;
    lite.exec(&format!(
        "CREATE TABLE {child} (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES {parent}(id))"
    ))
    .await;

    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    let outcome = loop {
        if let Some(e) = client.wait_err(Duration::from_millis(100)).await {
            break Err(e.to_string());
        }
        if sc.marker_state().as_deref() == Some("completed")
            && lite.count(child).await == 1000
            && lite.count(parent).await == 1000
        {
            break Ok(());
        }
        assert!(
            !client.is_finished(),
            "the client ended cleanly before completing"
        );
    };
    println!(
        "FK scenario {tag}: parent {parent} (rows {}), child {child} (rows {}) -> {outcome:?}",
        lite.count(parent).await,
        lite.count(child).await
    );
    println!("  marker: {}", marker_text(&sc));
    if outcome.is_ok() {
        client.stop().await.expect("clean shutdown");
    }
    outcome
}

/// Child sorts before its parent: the copy inserts child rows first.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S3 a child that sorts before its parent copies fine on SQLite"]
async fn repro_s3_fk_child_sorts_before_parent_fails_on_sqlite() {
    let outcome = fk_scenario(
        "repro_snap_s3a",
        "repro_snap_z_parent",
        "repro_snap_a_child",
    )
    .await;
    assert!(
        outcome.is_ok(),
        "the snapshot failed on the destination's foreign key: {outcome:?}"
    );
}

/// Control: the same schema with names that sort parent-first copies fine.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S3 control, parent-first names"]
async fn repro_s3_control_fk_parent_sorts_first_succeeds_on_sqlite() {
    let outcome = fk_scenario(
        "repro_snap_s3b",
        "repro_snap_a_parent",
        "repro_snap_z_child",
    )
    .await;
    assert!(outcome.is_ok(), "control failed: {outcome:?}");
}

// ---------------------------------------------------------------------------------------------
// S4: `truncate` + vanished slot silently wipes the destination
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S4 a truncate re-sync says which tables it clears"]
async fn repro_s4_truncate_with_vanished_slot_wipes_destination_without_a_warning() {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset("repro_snap_s4").await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite = LiteDb::open(&target.connection_string());
    pg_table(&pg, &sc, "repro_snap_a", 1_000).await;
    lite.exec("CREATE TABLE repro_snap_a (id INTEGER PRIMARY KEY, name TEXT)")
        .await;
    // A table nobody replicates: must survive every policy.
    lite.exec("CREATE TABLE repro_snap_dest_only (id INTEGER PRIMARY KEY, name TEXT)")
        .await;
    lite.exec("INSERT INTO repro_snap_dest_only VALUES (1, 'not ours')")
        .await;

    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    client
        .wait_marker_state(&sc, "completed", BIG_TIMEOUT)
        .await;
    let lite_ref = &lite;
    client
        .wait_until("baseline copied", BIG_TIMEOUT, || async move {
            let rows = lite_ref.count("repro_snap_a").await;
            (rows != 1_000).then(|| format!("{rows} rows"))
        })
        .await;
    client.stop().await.expect("clean shutdown");

    // Failover: the slot is gone. Someone else wrote a row into the replicated table.
    pg.drop_slot_if_exists(&sc.slot).await;
    lite.exec("INSERT INTO repro_snap_a VALUES (999999, 'written-by-someone-else')")
        .await;

    for (name, policy) in [
        ("append", SnapshotTargetPolicy::Append),
        ("fail_if_not_empty", SnapshotTargetPolicy::FailIfNotEmpty),
    ] {
        let mut client = launch(cfg(&pg, &sc, &target, policy), &sc).await;
        let msg = expect_err(&mut client, name).await;
        println!("=== S4 {name}: refused: {}", short(&msg, 220));
        assert_eq!(
            lite.count("repro_snap_a").await,
            1_001,
            "{name} touched the destination"
        );
        assert_eq!(pg.slot_count(&sc.slot).await, 0, "{name} created a slot");
    }

    let (mark, t0) = (log_mark(), Instant::now());
    let mut client = launch(cfg(&pg, &sc, &target, SnapshotTargetPolicy::Truncate), &sc).await;
    // The stale `Completed` marker and a slot created a moment into the run already satisfy a
    // marker/slot check, so wait for the end of the re-sync itself.
    client
        .wait_until("re-sync complete", BIG_TIMEOUT, || async move {
            lines_containing(mark, "initial snapshot complete")
                .is_empty()
                .then(|| "the re-sync has not completed".to_string())
        })
        .await;
    let someone_else = lite
        .scalar("SELECT count(*) FROM repro_snap_a WHERE id = 999999")
        .await;
    let dest_only = lite.count("repro_snap_dest_only").await;
    println!(
        "=== S4 truncate: destination row written by someone else survives: {}",
        someone_else == 1
    );
    println!(
        "  rows in repro_snap_a: {}; rows in the unreplicated table: {dest_only}",
        lite.count("repro_snap_a").await
    );
    let warnings = warnings_since(mark);
    println!("  WARN/ERROR lines during the truncate run: {warnings:#?}");
    for (at, level, msg) in logs_since(mark, t0) {
        if msg.contains("planned") || msg.contains("truncating") || msg.contains("dropping") {
            println!("  log +{at:.2}s {level} {}", short(&msg, 160));
        }
    }
    client.stop().await.expect("clean shutdown");

    assert_eq!(
        someone_else, 0,
        "precondition of the finding: the foreign row was wiped"
    );
    assert_eq!(dest_only, 1, "a table outside the publication must survive");
    assert!(
        warnings.iter().any(|w| {
            let w = w.to_lowercase();
            w.contains("truncated")
                || w.contains("wipe")
                || w.contains("re-sync")
                || w.contains("resync")
        }),
        "the destination was wiped but no WARN says the tables will be truncated"
    );
}

// ---------------------------------------------------------------------------------------------
// S5a: a table added to the publication after `Completed` is never snapshotted
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S5a a table that joined the publication after the snapshot is named in a warning"]
async fn repro_s5a_table_added_to_publication_after_completed_has_no_baseline() {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset("repro_snap_s5a").await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite = LiteDb::open(&target.connection_string());
    pg_table(&pg, &sc, "repro_snap_t1", 1_000).await;
    pg_table(&pg, &sc, "repro_snap_t2", 100).await;
    pg.exec(&format!(
        "ALTER PUBLICATION \"{}\" DROP TABLES IN SCHEMA \"{}\"",
        sc.publication, sc.schema
    ))
    .await;
    pg.exec(&format!(
        "ALTER PUBLICATION \"{}\" ADD TABLE \"{}\".repro_snap_t1",
        sc.publication, sc.schema
    ))
    .await;
    lite.exec("CREATE TABLE repro_snap_t1 (id INTEGER PRIMARY KEY, name TEXT)")
        .await;
    lite.exec("CREATE TABLE repro_snap_t2 (id INTEGER PRIMARY KEY, name TEXT)")
        .await;

    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    client
        .wait_marker_state(&sc, "completed", BIG_TIMEOUT)
        .await;
    let lite_ref = &lite;
    client
        .wait_until("t1 copied", BIG_TIMEOUT, || async move {
            let rows = lite_ref.count("repro_snap_t1").await;
            (rows != 1_000).then(|| format!("{rows} rows"))
        })
        .await;
    assert_eq!(
        lite.count("repro_snap_t2").await,
        0,
        "t2 is not published yet"
    );
    client.stop().await.expect("clean shutdown");

    pg.exec(&format!(
        "ALTER PUBLICATION \"{}\" ADD TABLE \"{}\".repro_snap_t2",
        sc.publication, sc.schema
    ))
    .await;
    let (mark, t0) = (log_mark(), Instant::now());
    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".repro_snap_t2 VALUES (1000, 'live after the publication change')",
        sc.schema
    ))
    .await;
    client
        .wait_until("live row of t2", BIG_TIMEOUT, || async move {
            let rows = lite_ref.count("repro_snap_t2").await;
            (rows < 1).then(|| format!("{rows} rows"))
        })
        .await;
    let (source_rows, dest_rows) = (
        pg_count(&pg, &sc, "repro_snap_t2").await,
        lite.count("repro_snap_t2").await,
    );
    println!("=== S5a t2: source {source_rows} rows, destination {dest_rows} rows");
    println!(
        "  planned: {:?}",
        lines_containing(mark, "Initial snapshot planned")
    );
    println!(
        "  WARN/ERROR since the restart: {:#?}",
        warnings_since(mark)
    );
    for (at, level, msg) in logs_since(mark, t0).into_iter().take(12) {
        println!("  log +{at:.2}s {level} {}", short(&msg, 160));
    }
    client.stop().await.expect("clean shutdown");

    // Only a warning: the baseline of t2 is not copied, so just the live row reaches the destination.
    assert_eq!(dest_rows, 1, "only the live row of t2 arrives");
    let warned = warnings_since(mark)
        .iter()
        .any(|w| w.contains("repro_snap_t2") && w.contains("did not copy"));
    assert!(
        warned,
        "t2 joined the publication after the snapshot and no WARN names it: {:#?}",
        warnings_since(mark)
    );
}

// ---------------------------------------------------------------------------------------------
// S5b: the Completed marker does not remember its destination
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs PostgreSQL (PG2ANY_TEST_PG_URL): S5b a destination other than the snapshot's is named in a warning"]
async fn repro_s5b_completed_marker_does_not_notice_a_swapped_destination() {
    init_logs();
    let pg = PgFixture::connect().await;
    let sc = pg.reset("repro_snap_s5b").await;
    let target = SqliteTarget::new(sc.data_dir.path());
    let lite_a = LiteDb::open(&target.connection_string());
    pg_table(&pg, &sc, "repro_snap_t", 500).await;
    lite_a
        .exec("CREATE TABLE repro_snap_t (id INTEGER PRIMARY KEY, name TEXT)")
        .await;

    let mut client = launch(
        cfg(&pg, &sc, &target, SnapshotTargetPolicy::FailIfNotEmpty),
        &sc,
    )
    .await;
    client
        .wait_marker_state(&sc, "completed", BIG_TIMEOUT)
        .await;
    let lite_ref = &lite_a;
    client
        .wait_until("baseline in A", BIG_TIMEOUT, || async move {
            let rows = lite_ref.count("repro_snap_t").await;
            (rows != 500).then(|| format!("{rows} rows"))
        })
        .await;
    client.stop().await.expect("clean shutdown");
    println!("=== S5b marker after the first run: {}", marker_text(&sc));

    // Same data directory (marker, LSN file), brand-new empty destination B.
    let other = sc.data_dir.path().join("other.db");
    let lite_b = LiteDb::open(&other.to_string_lossy());
    lite_b
        .exec("CREATE TABLE repro_snap_t (id INTEGER PRIMARY KEY, name TEXT)")
        .await;
    let swapped = client_config(&pg, &sc, &target)
        .destination_connection_string(other.to_string_lossy().into_owned())
        .snapshot_target_policy(SnapshotTargetPolicy::FailIfNotEmpty)
        .build()
        .expect("valid config");
    let (mark, t0) = (log_mark(), Instant::now());
    let mut client = launch(swapped, &sc).await;
    pg.exec(&format!(
        "INSERT INTO \"{}\".repro_snap_t VALUES (501, 'live')",
        sc.schema
    ))
    .await;
    let b_ref = &lite_b;
    client
        .wait_until("live row in B", BIG_TIMEOUT, || async move {
            let rows = b_ref.count("repro_snap_t").await;
            (rows < 1).then(|| format!("{rows} rows"))
        })
        .await;
    let (source_rows, b_rows) = (
        pg_count(&pg, &sc, "repro_snap_t").await,
        lite_b.count("repro_snap_t").await,
    );
    println!("=== S5b source {source_rows} rows, new destination B {b_rows} rows, client still running: {}", !client.is_finished());
    println!(
        "  planned: {:?}",
        lines_containing(mark, "Initial snapshot planned")
    );
    println!(
        "  WARN/ERROR since the restart: {:#?}",
        warnings_since(mark)
    );
    for (at, level, msg) in logs_since(mark, t0).into_iter().take(10) {
        println!("  log +{at:.2}s {level} {}", short(&msg, 160));
    }
    client.stop().await.expect("clean shutdown");

    // Only a warning: the new destination has no baseline, so just the live row reaches it.
    assert_eq!(
        b_rows, 1,
        "only the live row arrives in the new destination"
    );
    let warned = warnings_since(mark)
        .iter()
        .any(|w| w.contains("was copied to destination") && w.contains("other.db"));
    assert!(
        warned,
        "the client runs against another destination than the snapshot's and no WARN says so: {:#?}",
        warnings_since(mark)
    );
}
