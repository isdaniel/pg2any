//! Groups snapshot INSERT events into per-table batches bounded by rows and bytes.

use crate::error::{CdcError, Result};
use crate::snapshot::budget::row_byte_estimate;
use crate::sql_renderer::{render_insert_cells, render_insert_target, RenderContext};
use crate::types::{ChangeEvent, EventType, RowData};
use std::sync::Arc;

// Each rendered cell is a `String` kept in a `Vec`; its header is held on top of the text.
const CELL_OVERHEAD: usize = std::mem::size_of::<String>();

pub(crate) enum SnapshotBatch {
    Sql {
        table: String,
        columns: Vec<String>,
        rows: Vec<Vec<String>>,
        bytes: usize,
    },
    Events {
        events: Vec<ChangeEvent>,
        bytes: usize,
    },
}

pub(crate) enum BatchMode<'a> {
    Sql(RenderContext<'a>),
    Events,
}

impl SnapshotBatch {
    fn len(&self) -> usize {
        match self {
            Self::Sql { rows, .. } => rows.len(),
            Self::Events { events, .. } => events.len(),
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Sql { bytes, .. } | Self::Events { bytes, .. } => *bytes,
        }
    }
}

/// A table as the reader emits it, with its names rendered once: the reader copies one table
/// after another, so the last one seen is the only one worth remembering.
struct SqlTarget {
    schema: Arc<str>,
    table: Arc<str>,
    column_names: Vec<Arc<str>>,
    qualified_table: String,
    quoted_columns: Vec<String>,
}

impl SqlTarget {
    fn render(ctx: &RenderContext, schema: &Arc<str>, table: &Arc<str>, data: &RowData) -> Self {
        let (qualified_table, quoted_columns) = render_insert_target(ctx, schema, table, data);
        Self {
            schema: schema.clone(),
            table: table.clone(),
            column_names: data.iter().map(|(name, _)| name.clone()).collect(),
            qualified_table,
            quoted_columns,
        }
    }

    fn matches(&self, schema: &Arc<str>, table: &Arc<str>, data: &RowData) -> bool {
        self.schema == *schema
            && self.table == *table
            && self.column_names.len() == data.len()
            && self
                .column_names
                .iter()
                .zip(data.iter())
                .all(|(known, (name, _))| known == name)
    }

    fn batch(&self, row: Vec<String>, bytes: usize) -> SnapshotBatch {
        SnapshotBatch::Sql {
            table: self.qualified_table.clone(),
            columns: self.quoted_columns.clone(),
            rows: vec![row],
            bytes,
        }
    }
}

fn insert_table(event: &ChangeEvent) -> Option<(&Arc<str>, &Arc<str>)> {
    match &event.event_type {
        EventType::Insert { schema, table, .. } => Some((schema, table)),
        _ => None,
    }
}

pub(crate) struct Batcher<'a> {
    mode: BatchMode<'a>,
    max_rows: usize,
    max_bytes: usize,
    /// Always a batch of `target` (a change of target flushes it).
    current: Option<SnapshotBatch>,
    target: Option<SqlTarget>,
}

impl<'a> Batcher<'a> {
    pub(crate) fn new(mode: BatchMode<'a>, max_rows: usize, max_bytes: usize) -> Self {
        Self {
            mode,
            max_rows: max_rows.max(1),
            max_bytes,
            current: None,
            target: None,
        }
    }

    fn add_sql_row(
        &mut self,
        ctx: RenderContext,
        event: &ChangeEvent,
        ready: &mut Vec<SnapshotBatch>,
    ) -> Result<()> {
        let EventType::Insert {
            schema,
            table,
            data,
            ..
        } = &event.event_type
        else {
            return Err(CdcError::generic(
                "snapshot batcher accepts only INSERT events",
            ));
        };

        if self
            .target
            .take_if(|t| !t.matches(schema, table, data))
            .is_some()
        {
            ready.extend(self.current.take());
        }
        let target = self
            .target
            .get_or_insert_with(|| SqlTarget::render(&ctx, schema, table, data));

        let row = render_insert_cells(&ctx, data);
        let bytes = row.iter().map(|c| c.len() + CELL_OVERHEAD).sum();
        if bytes > self.max_bytes {
            ready.extend(self.current.take());
            ready.push(target.batch(row, bytes));
            return Ok(());
        }
        match &mut self.current {
            Some(SnapshotBatch::Sql {
                rows, bytes: held, ..
            }) => {
                rows.push(row);
                *held += bytes;
            }
            current => *current = Some(target.batch(row, bytes)),
        }
        Ok(())
    }

    fn add_event(&mut self, event: ChangeEvent, ready: &mut Vec<SnapshotBatch>) -> Result<()> {
        let EventType::Insert { data, .. } = &event.event_type else {
            return Err(CdcError::generic(
                "snapshot batcher accepts only INSERT events",
            ));
        };
        let bytes = row_byte_estimate(data);
        if bytes > self.max_bytes {
            ready.extend(self.current.take());
            ready.push(SnapshotBatch::Events {
                events: vec![event],
                bytes,
            });
            return Ok(());
        }
        match &mut self.current {
            Some(SnapshotBatch::Events {
                events,
                bytes: held,
            }) if insert_table(&events[0]) == insert_table(&event) => {
                events.push(event);
                *held += bytes;
            }
            current => {
                ready.extend(current.replace(SnapshotBatch::Events {
                    events: vec![event],
                    bytes,
                }));
            }
        }
        Ok(())
    }

    /// Returns the batches that became ready (0..=2).
    pub(crate) fn push(&mut self, event: ChangeEvent) -> Result<Vec<SnapshotBatch>> {
        let mut ready = Vec::new();
        match &self.mode {
            BatchMode::Sql(ctx) => {
                let ctx = *ctx;
                self.add_sql_row(ctx, &event, &mut ready)?;
            }
            BatchMode::Events => self.add_event(event, &mut ready)?,
        }

        if let Some(cur) = &self.current {
            if cur.len() >= self.max_rows || cur.bytes() >= self.max_bytes {
                ready.extend(self.current.take());
            }
        }
        Ok(ready)
    }

    pub(crate) fn finish(&mut self) -> Option<SnapshotBatch> {
        self.current.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::destinations::dialects::MySqlDialect;
    use crate::types::{ReplicaIdentity, RowData};
    use pg_walstream::{ColumnValue, Lsn};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn insert_in(schema: &str, table: &str, id: u64, payload: &str) -> ChangeEvent {
        let data = RowData::from_pairs(vec![
            ("id", ColumnValue::text(&id.to_string())),
            ("name", ColumnValue::text(payload)),
        ]);
        ChangeEvent::insert(schema, table, 1, data, Lsn::new(id))
    }

    fn insert(table: &str, id: u64, payload: &str) -> ChangeEvent {
        insert_in("public", table, id, payload)
    }

    fn insert_with_email(table: &str, id: u64) -> ChangeEvent {
        let data = RowData::from_pairs(vec![
            ("id", ColumnValue::text(&id.to_string())),
            ("name", ColumnValue::text("x")),
            ("email", ColumnValue::text("x@example.com")),
        ]);
        ChangeEvent::insert("public", table, 1, data, Lsn::new(id))
    }

    fn sql_batcher<'a>(
        dialect: &'a MySqlDialect,
        mappings: &'a HashMap<String, String>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Batcher<'a> {
        let ctx = RenderContext {
            dialect,
            schema_mappings: mappings,
        };
        Batcher::new(BatchMode::Sql(ctx), max_rows, max_bytes)
    }

    fn sql_rows(batch: &SnapshotBatch) -> usize {
        match batch {
            SnapshotBatch::Sql { rows, .. } => rows.len(),
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
    }

    fn event_lsns(batch: &SnapshotBatch) -> Vec<u64> {
        match batch {
            SnapshotBatch::Events { events, .. } => events.iter().map(|e| e.lsn.value()).collect(),
            SnapshotBatch::Sql { .. } => panic!("expected an Events batch"),
        }
    }

    /// Counts how often a table and its column names are rendered.
    #[derive(Default)]
    struct Counting {
        identifiers: std::sync::atomic::AtomicUsize,
        tables: std::sync::atomic::AtomicUsize,
    }

    impl crate::destinations::dialect::SqlDialect for Counting {
        fn quote_identifier(&self, ident: &str, out: &mut String) {
            self.identifiers
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            MySqlDialect.quote_identifier(ident, out)
        }
        fn qualify_table(&self, schema: &str, table: &str, out: &mut String) {
            self.tables
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            MySqlDialect.qualify_table(schema, table, out)
        }
        fn render_hex_literal(&self, bytes: &[u8], out: &mut String) {
            MySqlDialect.render_hex_literal(bytes, out)
        }
        fn render_value(&self, value: &ColumnValue, out: &mut String) {
            MySqlDialect.render_value(value, out)
        }
        fn truncate_table_sql(&self, schema: &str, table: &str) -> Option<String> {
            MySqlDialect.truncate_table_sql(schema, table)
        }
    }

    /// The names of a table are the same for every one of its rows: they are rendered once per
    /// table (and per change of its column set), not once per row.
    #[test]
    fn names_are_rendered_once_per_table_not_once_per_row() {
        use crate::destinations::dialect::SqlDialect;
        use std::sync::atomic::Ordering::Relaxed;
        let (d, m) = (Counting::default(), HashMap::new());
        let ctx = RenderContext {
            dialect: &d,
            schema_mappings: &m,
        };
        let mut b = Batcher::new(BatchMode::Sql(ctx), 100, usize::MAX);

        let mut rows = 0;
        for id in 1..=1000 {
            for batch in b.push(insert("users", id, "x")).unwrap() {
                rows += sql_rows(&batch);
            }
        }
        assert_eq!(d.tables.load(Relaxed), 1, "one qualified table name");
        assert_eq!(d.identifiers.load(Relaxed), 2, "id and name, once each");

        // Another table, then another column set of the first one: rendered again, once.
        rows += b
            .push(insert("orders", 1001, "x"))
            .unwrap()
            .iter()
            .map(sql_rows)
            .sum::<usize>();
        assert_eq!(d.tables.load(Relaxed), 2);
        assert_eq!(d.identifiers.load(Relaxed), 4);
        rows += b
            .push(insert_with_email("orders", 1002))
            .unwrap()
            .iter()
            .map(sql_rows)
            .sum::<usize>();
        assert_eq!(d.tables.load(Relaxed), 3);
        assert_eq!(d.identifiers.load(Relaxed), 7);
        rows += sql_rows(&b.finish().unwrap());
        assert_eq!(rows, 1002, "no row is lost on the way");
        let _: &dyn SqlDialect = &d;
    }

    #[test]
    fn flushes_on_row_limit() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let mut b = sql_batcher(&d, &m, 3, usize::MAX);

        let mut ready = Vec::new();
        for id in 1..=7 {
            let out = b.push(insert("users", id, "x")).unwrap();
            assert_eq!(out.len(), usize::from(id % 3 == 0), "after row {id}");
            ready.extend(out);
        }
        assert_eq!(ready.iter().map(sql_rows).collect::<Vec<_>>(), [3, 3]);
        assert_eq!(sql_rows(&b.finish().unwrap()), 1);
        assert!(b.finish().is_none());
    }

    #[test]
    fn flushes_on_byte_limit() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let cell_cost =
            |cells: &[String]| -> usize { cells.iter().map(|c| c.len() + CELL_OVERHEAD).sum() };
        let probe = {
            let mut b = sql_batcher(&d, &m, usize::MAX, usize::MAX);
            assert!(b.push(insert("users", 1, "payload")).unwrap().is_empty());
            b.finish().unwrap().bytes()
        };
        // Third row reaches the limit; two rows stay below it.
        let mut b = sql_batcher(&d, &m, usize::MAX, 3 * probe - 1);

        assert!(b.push(insert("users", 1, "payload")).unwrap().is_empty());
        assert!(b.push(insert("users", 2, "payload")).unwrap().is_empty());
        let out = b.push(insert("users", 3, "payload")).unwrap();
        assert_eq!(out.len(), 1);
        match &out[0] {
            SnapshotBatch::Sql { rows, bytes, .. } => {
                assert_eq!(rows.len(), 3);
                assert_eq!(*bytes, rows.iter().map(|r| cell_cost(r)).sum::<usize>());
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
        assert!(b.finish().is_none());
    }

    #[test]
    fn flushes_at_table_boundary() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let mut b = sql_batcher(&d, &m, 100, usize::MAX);

        assert!(b.push(insert("users", 1, "x")).unwrap().is_empty());
        assert!(b.push(insert("users", 2, "x")).unwrap().is_empty());
        let out = b.push(insert("orders", 3, "x")).unwrap();
        assert_eq!(out.len(), 1);
        match &out[0] {
            SnapshotBatch::Sql { table, rows, .. } => {
                assert_eq!(table, "`public`.`users`");
                assert_eq!(rows.len(), 2);
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
        match b.finish().unwrap() {
            SnapshotBatch::Sql { table, rows, .. } => {
                assert_eq!(table, "`public`.`orders`");
                assert_eq!(rows.len(), 1);
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
    }

    #[test]
    fn max_rows_zero_is_treated_as_one() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let mut b = sql_batcher(&d, &m, 0, usize::MAX);

        for id in 1..=2 {
            let out = b.push(insert("users", id, "x")).unwrap();
            assert_eq!(
                out.iter().map(sql_rows).collect::<Vec<_>>(),
                [1],
                "row {id}"
            );
        }
        assert!(b.finish().is_none());
    }

    #[test]
    fn differing_columns_start_a_new_batch() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let mut b = sql_batcher(&d, &m, 100, usize::MAX);

        assert!(b.push(insert("users", 1, "x")).unwrap().is_empty());
        let out = b.push(insert_with_email("users", 2)).unwrap();
        assert_eq!(out.len(), 1);
        match &out[0] {
            SnapshotBatch::Sql { columns, rows, .. } => {
                assert_eq!(columns, &["`id`", "`name`"]);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].len(), 2);
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }

        // Rows matching the new column set join the new batch.
        assert!(b.push(insert_with_email("users", 3)).unwrap().is_empty());
        match b.finish().unwrap() {
            SnapshotBatch::Sql { columns, rows, .. } => {
                assert_eq!(columns, &["`id`", "`name`", "`email`"]);
                assert_eq!(rows.len(), 2);
                assert!(rows.iter().all(|r| r.len() == 3));
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
    }

    #[test]
    fn events_mode_flushes_at_table_boundary() {
        let mut b = Batcher::new(BatchMode::Events, 100, usize::MAX);

        assert!(b.push(insert("users", 1, "x")).unwrap().is_empty());
        assert!(b.push(insert("users", 2, "x")).unwrap().is_empty());
        // Same table name under another schema is a different table.
        let out = b.push(insert_in("other", "users", 3, "x")).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(event_lsns(&out[0]), [1, 2]);

        let out = b.push(insert_in("other", "orders", 4, "x")).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(event_lsns(&out[0]), [3]);

        assert_eq!(event_lsns(&b.finish().unwrap()), [4]);
        assert!(b.finish().is_none());
    }

    #[test]
    fn oversize_row_becomes_its_own_batch() {
        let mut b = Batcher::new(BatchMode::Events, 100, 200);

        assert!(b.push(insert("users", 1, "x")).unwrap().is_empty());
        let out = b.push(insert("users", 2, &"y".repeat(500))).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(event_lsns(&out[0]), [1]);
        assert_eq!(event_lsns(&out[1]), [2]);
        assert!(b.finish().is_none());

        // With nothing pending, the oversize row is the only batch.
        let out = b.push(insert("users", 3, &"y".repeat(500))).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(event_lsns(&out[0]), [3]);
        assert!(b.finish().is_none());
    }

    #[test]
    fn sql_oversize_row_becomes_its_own_batch() {
        let (d, m) = (MySqlDialect, HashMap::new());
        let small = {
            let mut b = sql_batcher(&d, &m, usize::MAX, usize::MAX);
            b.push(insert("users", 1, "x")).unwrap();
            b.finish().unwrap().bytes()
        };
        let mut b = sql_batcher(&d, &m, 100, 2 * small);

        assert!(b.push(insert("users", 1, "x")).unwrap().is_empty());
        let out = b.push(insert("users", 2, &"y".repeat(500))).unwrap();
        assert_eq!(out.iter().map(sql_rows).collect::<Vec<_>>(), [1, 1]);
        assert!(b.finish().is_none());

        // Rows after it start a fresh batch of the same table.
        assert!(b.push(insert("users", 3, "x")).unwrap().is_empty());
        assert_eq!(sql_rows(&b.finish().unwrap()), 1);
    }

    #[test]
    fn sql_mode_applies_schema_mapping_and_dialect_quoting() {
        let d = MySqlDialect;
        let m = HashMap::from([("public".to_string(), "mydb".to_string())]);
        let mut b = sql_batcher(&d, &m, 10, usize::MAX);

        assert!(b.push(insert("users", 1, "alice")).unwrap().is_empty());
        match b.finish().unwrap() {
            SnapshotBatch::Sql {
                table,
                columns,
                rows,
                ..
            } => {
                assert_eq!(table, "`mydb`.`users`");
                assert_eq!(columns, ["`id`", "`name`"]);
                assert_eq!(rows.len(), 1);
                assert!(rows[0][1].contains("alice"));
            }
            SnapshotBatch::Events { .. } => panic!("expected an Sql batch"),
        }
    }

    #[test]
    fn events_mode_passes_events_through_unchanged() {
        let mut b = Batcher::new(BatchMode::Events, 2, usize::MAX);

        assert!(b.push(insert("users", 1, "a")).unwrap().is_empty());
        let out = b.push(insert("users", 2, "b")).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(event_lsns(&out[0]), [1, 2]);
        match &out[0] {
            SnapshotBatch::Events { events, bytes } => {
                let expected: usize = events
                    .iter()
                    .map(|e| match &e.event_type {
                        EventType::Insert { data, .. } => row_byte_estimate(data),
                        _ => unreachable!(),
                    })
                    .sum();
                assert_eq!(*bytes, expected);
                assert!(matches!(
                    &events[0].event_type,
                    EventType::Insert { table, .. } if &**table == "users"
                ));
            }
            SnapshotBatch::Sql { .. } => panic!("expected an Events batch"),
        }
    }

    #[test]
    fn non_insert_event_is_error() {
        let delete = || {
            ChangeEvent::delete(
                "public",
                "users",
                1,
                RowData::from_pairs(vec![("id", ColumnValue::text("1"))]),
                ReplicaIdentity::Default,
                vec![Arc::from("id")],
                Lsn::new(9),
            )
        };

        let (d, m) = (MySqlDialect, HashMap::new());
        assert!(sql_batcher(&d, &m, 10, 1024).push(delete()).is_err());
        assert!(Batcher::new(BatchMode::Events, 10, 1024)
            .push(delete())
            .is_err());
    }
}
