//! The Kafka producer is idempotent (`enable.idempotence=true`): a retried batch cannot land behind
//! a later one of the same partition. Needs Kafka (`docker-compose.snapshot-test.yml`, profile
//! `kafka`, brokers 127.0.0.1:9094); run with
//! `cargo test --features kafka --test kafka_idempotence_tests -- --ignored --nocapture`.
#![cfg(feature = "kafka")]

use chrono::Utc;
use pg2any_lib::destinations::{DestinationHandler, KafkaDestination};
use pg_walstream::{ChangeEvent, ColumnValue, Lsn, RowData};

fn brokers() -> String {
    std::env::var("PG2ANY_TEST_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9094".to_string())
}

// One test: it sets environment variables, which the other tests of this binary would race on.
#[tokio::test]
#[ignore = "needs Kafka (docker-compose.snapshot-test.yml, profile kafka)"]
async fn idempotent_producer_rejects_weak_settings_and_delivers() {
    for (var, value) in [("CDC_KAFKA_ACKS", "1"), ("CDC_KAFKA_RETRIES", "0")] {
        std::env::set_var(var, value);
        let result = KafkaDestination::new().connect(&brokers()).await;
        std::env::remove_var(var);
        let err = result.expect_err("an idempotent producer needs acks=all and retries > 0");
        assert!(err.to_string().contains(var), "{err}");
    }

    let mut dest = KafkaDestination::new();
    dest.connect(&brokers())
        .await
        .expect("connect with the defaults");
    let data = RowData::from_pairs(vec![("id", ColumnValue::text("1"))]);
    let event = ChangeEvent::insert("public", "kafka_idempotence", 1, data, Lsn::from(100u64));
    dest.execute_events_batch_with_hook(&[event], 1, Utc::now(), Some(Lsn::from(100u64)), None)
        .await
        .expect("deliver through the idempotent producer");
}
