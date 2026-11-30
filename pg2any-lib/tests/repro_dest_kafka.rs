//! Repro (Kafka): (i) the producer is built without `enable.idempotence`; (ii) a message the
//! producer or broker rejects as too large comes back as `CdcError::Kafka(..)` that
//! `is_permanent()` and `is_transient()` both call neither, so the consumer's endless retry
//! (it never looks at the classification) cannot be told from a hiccup.
//! Needs Kafka (`docker-compose.snapshot-test.yml`, profile `kafka`, brokers 127.0.0.1:9094); run with
//! `cargo test --features kafka --test repro_dest_kafka -- --ignored --nocapture --test-threads=1`.
#![cfg(feature = "kafka")]

use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, KafkaDestination};
use pg2any_lib::error::CdcError;
use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RowData};
use std::time::{Duration, Instant};

fn brokers() -> String {
    std::env::var("PG2ANY_TEST_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9094".to_string())
}

fn big_insert(table: &str, bytes: usize) -> ChangeEvent {
    let data = RowData::from_pairs(vec![
        ("id", ColumnValue::text("1")),
        ("payload", ColumnValue::text(&"x".repeat(bytes))),
    ]);
    ChangeEvent::insert("public", table, 1, data, Lsn::from(100u64))
}

async fn send_one(
    dest: &mut KafkaDestination,
    event: ChangeEvent,
) -> (Result<(), CdcError>, Duration) {
    let started = Instant::now();
    let result = dest
        .execute_events_batch_with_hook(&[event], 1, Utc::now(), Some(Lsn::from(100u64)), None)
        .await;
    (result, started.elapsed())
}

fn describe(label: &str, result: &Result<(), CdcError>, took: Duration) {
    match result {
        Ok(()) => eprintln!("[{label}] Ok after {took:?}"),
        Err(e) => eprintln!(
            "[{label}] Err after {took:?}: variant = {}, is_permanent = {}, is_transient = {}, text = {e}",
            match e {
                CdcError::Kafka(inner) => format!("CdcError::Kafka({inner:?})"),
                other => format!("{other:?}"),
            },
            e.is_permanent(),
            e.is_transient(),
        ),
    }
}

/// librdkafka: `retries` may reorder unless `enable.idempotence=true` (CONFIGURATION.md of
/// rdkafka-sys 4.11, `enable.idempotence` default false, `max.in.flight` default 1000000). Config
/// level only: the effective settings cannot be read back from a built producer.
#[test]
fn producer_config_enables_idempotence() {
    let src = include_str!("../src/destinations/kafka.rs");
    assert!(
        src.contains(".set(\"retries\""),
        "premise: the producer sets retries"
    );
    assert!(
        src.contains(".set(\"enable.idempotence\", \"true\")"),
        "kafka.rs sets `retries` (default 3) without enable.idempotence: a retried batch can land behind a later one in the same partition"
    );
}

#[tokio::test]
#[ignore = "needs Kafka (PG2ANY_TEST_KAFKA_BROKERS, --features kafka): a message above the producer limit is a permanent error"]
async fn message_over_the_producer_limit_is_a_permanent_error() {
    let mut dest = KafkaDestination::new();
    dest.connect(&brokers()).await.expect("connect");
    // default CDC_KAFKA_MESSAGE_MAX_BYTES is 1048576
    let (result, took) = send_one(
        &mut dest,
        big_insert("repro_dest_big_local", 2 * 1024 * 1024),
    )
    .await;
    describe("producer limit", &result, took);
    let err = result.expect_err("a 2 MiB message must be rejected with the 1 MiB default limit");
    assert!(err.is_permanent(), "retrying a too-large message never succeeds, but is_permanent() = false and is_transient() = {}", err.is_transient());
}

/// Incompressible text: the broker checks the size of the compressed batch (lz4 by default).
fn noise(bytes: usize) -> String {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    (0..bytes)
        .map(|_| {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
                [(x.wrapping_mul(0x2545_F491_4F6C_DD1D) % 62) as usize] as char
        })
        .collect()
}

fn kafka_cli(args: &[&str]) -> String {
    let out = std::process::Command::new("docker")
        .args(["exec", "snapshot_test_kafka"])
        .args(args)
        .output()
        .expect("docker exec");
    String::from_utf8_lossy(&out.stdout).to_string()
}

#[tokio::test]
#[ignore = "needs Kafka (PG2ANY_TEST_KAFKA_BROKERS, --features kafka): a message above the topic limit is a permanent error"]
async fn message_over_the_broker_limit_is_a_permanent_error() {
    // The test broker accepts 200 MiB, so cap this topic at 1 MiB (what a default broker has).
    // The producer limit is raised so that the broker, not librdkafka, rejects the message.
    std::env::set_var("CDC_KAFKA_MESSAGE_MAX_BYTES", "20971520");
    let mut dest = KafkaDestination::new();
    let connected = dest.connect(&brokers()).await;
    std::env::remove_var("CDC_KAFKA_MESSAGE_MAX_BYTES");
    connected.expect("connect");

    // a small message creates the topic
    let (small, _) = send_one(&mut dest, big_insert("repro_dest_big_broker", 10)).await;
    small.expect("small message");
    let topics = kafka_cli(&[
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--list",
    ]);
    let topic = topics
        .lines()
        .find(|t| t.ends_with(".repro_dest_big_broker"))
        .unwrap_or_else(|| panic!("topic not found in {topics:?}"))
        .to_string();
    kafka_cli(&[
        "/opt/kafka/bin/kafka-configs.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--alter",
        "--entity-type",
        "topics",
        "--entity-name",
        &topic,
        "--add-config",
        "max.message.bytes=1048576",
    ]);
    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut event = big_insert("repro_dest_big_broker", 10);
    if let pg_walstream::EventType::Insert { data, .. } = &mut event.event_type {
        *data = RowData::from_pairs(vec![
            ("id", ColumnValue::text("2")),
            ("payload", ColumnValue::text(&noise(3 * 1024 * 1024))),
        ]);
    }
    let (result, took) = send_one(&mut dest, event).await;
    describe("broker limit", &result, took);
    let err =
        result.expect_err("the broker must reject a 3 MiB message on a topic capped at 1 MiB");
    assert!(err.is_permanent(), "retrying a too-large message never succeeds, but is_permanent() = false and is_transient() = {}", err.is_transient());
}
