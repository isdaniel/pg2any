//! The source stream's health reaches Prometheus: reconnects and failed feedbacks as counters, the
//! WAL not yet applied as a gauge. The metrics are process-global, so this file is its own test binary
//! and one test walks the whole sequence.
#![cfg(feature = "metrics")]

use pg2any_lib::monitoring::metrics::{
    SOURCE_FEEDBACK_FAILURES_TOTAL, SOURCE_LAG_BYTES, SOURCE_RECONNECTS_TOTAL,
};
use pg2any_lib::monitoring::{
    gather_metrics, init_metrics, MetricsCollector, MetricsCollectorTrait,
};

#[test]
fn stream_health_counts_the_growth_of_cumulative_totals_and_tracks_the_lag() {
    let collector = MetricsCollector::new();

    // Both counters are exposed at 0 from the first report, so the first failure is an increase
    // for `increase()`/`rate()`; this must come before anything reads the statics below.
    collector.record_stream_health(0, 0, 0);
    let text = collector.get_metrics().expect("metrics text");
    assert!(text.contains("pg2any_source_reconnects_total 0"), "{text}");
    assert!(
        text.contains("pg2any_source_feedback_failures_total 0"),
        "{text}"
    );

    collector.record_stream_health(2, 1, 500);
    assert_eq!(SOURCE_RECONNECTS_TOTAL.get(), 2.0);
    assert_eq!(SOURCE_FEEDBACK_FAILURES_TOTAL.get(), 1.0);
    assert_eq!(SOURCE_LAG_BYTES.get(), 500.0);

    // The same totals again add nothing; the gauge follows the value, down as well as up.
    collector.record_stream_health(2, 1, 300);
    assert_eq!(SOURCE_RECONNECTS_TOTAL.get(), 2.0);
    assert_eq!(SOURCE_FEEDBACK_FAILURES_TOTAL.get(), 1.0);
    assert_eq!(SOURCE_LAG_BYTES.get(), 300.0);

    // Only the difference is added, and a stale (lower) report moves nothing.
    collector.record_stream_health(5, 1, 0);
    collector.record_stream_health(4, 0, 0);
    assert_eq!(SOURCE_RECONNECTS_TOTAL.get(), 5.0);
    assert_eq!(SOURCE_FEEDBACK_FAILURES_TOTAL.get(), 1.0);
    assert_eq!(SOURCE_LAG_BYTES.get(), 0.0);

    // The metrics server serves the custom registry: all three are registered there as well.
    let _ = init_metrics();
    let text = gather_metrics().expect("metrics text");
    assert!(text.contains("pg2any_source_reconnects_total 5"), "{text}");
    assert!(
        text.contains("pg2any_source_feedback_failures_total 1"),
        "{text}"
    );
    assert!(text.contains("pg2any_source_lag_bytes 0"), "{text}");
}
