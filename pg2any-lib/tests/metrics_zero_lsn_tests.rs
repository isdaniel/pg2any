//! A pgoutput `Relation` frame carries no WAL position (`lsn = 0/0`); it must not reset the LSN gauges.
//! The gauges are process-global, so this file is its own test binary.
#![cfg(feature = "metrics")]

use pg2any_lib::monitoring::metrics::{CURRENT_RECEIVED_LSN, LAST_PROCESSED_LSN};
use pg2any_lib::monitoring::{MetricsCollector, MetricsCollectorTrait};
use pg2any_lib::types::ChangeEvent;
use pg_walstream::{ColumnValue, Lsn, RowData};

fn insert_event_at(lsn: u64) -> ChangeEvent {
    let data = RowData::from_pairs(vec![("id", ColumnValue::text("1"))]);
    ChangeEvent::insert("public", "users", 1, data, Lsn::from(lsn))
}

#[test]
fn a_zero_position_does_not_reset_the_received_lsn_gauge() {
    let collector = MetricsCollector::new();
    collector.record_received_lsn(5_000);
    collector.record_received_lsn(0);
    assert_eq!(CURRENT_RECEIVED_LSN.get(), 5_000.0);
}

#[test]
fn an_event_without_a_position_does_not_reset_the_processed_lsn_gauge() {
    let collector = MetricsCollector::new();
    collector.record_event(&insert_event_at(7_000));
    collector.record_event(&insert_event_at(0));
    assert_eq!(LAST_PROCESSED_LSN.get(), 7_000.0);
}
