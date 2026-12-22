pub mod csv;
#[cfg(feature = "database")]
pub mod direct;
pub mod json;
pub mod sql;

use crate::error::{Result, SeedKitError};

/// The key a database with an empty sequence assigns the row at `index`,
/// after `offset` earlier rows.
pub(crate) fn logical_id(offset: u64, index: usize) -> Result<i64> {
    offset
        .checked_add(index as u64)
        .and_then(|i| i.checked_add(1))
        .and_then(|i| i64::try_from(i).ok())
        .ok_or_else(|| {
            SeedKitError::Other("Generated key exceeds the supported integer range".into())
        })
}

/// Names what was being written when an export write fails.
pub(crate) trait WriteResultExt<T> {
    fn context(self, what: &str) -> Result<T>;
    /// Like `context`, but only formats the message when the write fails.
    fn with_context(self, what: impl FnOnce() -> String) -> Result<T>;
}

impl<T> WriteResultExt<T> for std::io::Result<T> {
    fn context(self, what: &str) -> Result<T> {
        self.with_context(|| what.to_owned())
    }

    fn with_context(self, what: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|source| SeedKitError::Output {
            message: what(),
            source,
        })
    }
}

/// Single-file formats supported by the bounded export path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    Sql,
    PostgresCopy,
    Json,
    Csv,
}

/// Write an acyclic plan in order. Stage files before publishing them because
/// generation, validation and output can fail after earlier batches were written.
pub fn write_plan(
    writer: &mut impl std::io::Write,
    plan: &crate::generate::plan::GenerationPlan,
    schema: &crate::schema::types::DatabaseSchema,
    format: ExportFormat,
    progress: crate::generate::engine::Progress<'_>,
) -> Result<()> {
    use ExportFormat::*;
    match format {
        Sql | PostgresCopy => sql::write_header(writer, schema, format == PostgresCopy)?,
        Json => writer.write_all(b"{\n").context("writing JSON")?,
        Csv => (),
    }
    let mut remaining = plan.table_plans.len();
    crate::generate::engine::stream(plan, schema, progress, |batch| {
        let name = &batch.table.table_name;
        let first = batch.start == 0;
        let last = batch.start + batch.rows.len() == batch.table.row_count;
        if last {
            remaining -= 1;
        }
        match format {
            Sql | PostgresCopy => sql::write_batch(
                writer,
                schema,
                name,
                batch.rows,
                first,
                last,
                format == PostgresCopy,
            ),
            Json => json::write_batch(writer, name, batch.rows, first, last, remaining > 0),
            Csv => {
                if !batch.rows.is_empty() {
                    if first {
                        writeln!(writer, "# Table: {name}")
                            .with_context(|| format!("writing CSV table for {name}"))?;
                    }
                    csv::write_rows(writer, batch.rows, None, first)?;
                    if last {
                        writeln!(writer).context("writing newline")?;
                    }
                }
                Ok(())
            }
        }
    })?;
    match format {
        Sql | PostgresCopy => writeln!(writer, "COMMIT;").context("writing COMMIT"),
        Json => writer.write_all(b"}\n").context("writing JSON"),
        Csv => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};

    use indexmap::IndexMap;

    use crate::error::SeedKitError;
    use crate::generate::engine::GeneratedData;
    use crate::generate::value::Value;
    use crate::schema::types::{DatabaseSchema, DatabaseType};

    #[test]
    fn streaming_matches_materialized_exports_across_batch_boundaries() {
        use super::ExportFormat::*;
        use crate::classify::rules::classify_schema;
        use crate::generate::engine::execute_plan;
        use crate::generate::plan::{GenerationPlan, PlanInputs};
        let schema = crate::schema::ddl::parse_schema(
            "CREATE TABLE accounts(id SERIAL PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE profiles(user_id INTEGER NOT NULL UNIQUE REFERENCES accounts(id), code INTEGER UNIQUE NOT NULL);
             CREATE TABLE unused(a INTEGER NOT NULL);
             CREATE TABLE serials(id SERIAL PRIMARY KEY);",
            DatabaseType::PostgreSQL, "test", "public"
        ).unwrap();
        let plan = GenerationPlan::compile(PlanInputs {
            schema: &schema,
            classifications: &classify_schema(&schema),
            insertion_order: &[
                "accounts".into(),
                "profiles".into(),
                "unused".into(),
                "serials".into(),
            ],
            default_row_count: 2001,
            table_row_overrides: &[("unused".into(), 0), ("serials".into(), 3)].into(),
            seed: 42,
            base_time: None,
            deferred_edges: vec![],
            column_overrides: &Default::default(),
            distribution_profiles: None,
            locked_version: None,
        });
        let data = execute_plan(&plan, &schema, None).unwrap();
        assert_eq!(
            data.tables["profiles"][2000]["user_id"].as_int(),
            Some(2001)
        );
        for format in [Sql, PostgresCopy, Csv, Json] {
            let (mut whole, mut streamed) = (vec![], vec![]);
            match format {
                Sql => super::sql::write_sql(&mut whole, &data, &schema),
                PostgresCopy => super::sql::write_postgres_copy(&mut whole, &data, &schema),
                Csv => super::csv::write_csv(&mut whole, &data),
                Json => super::json::write_json(&mut whole, &data),
            }
            .unwrap();
            super::write_plan(&mut streamed, &plan, &schema, format, None).unwrap();
            assert!(
                streamed == whole,
                "first difference at {:?} for {format:?}",
                streamed.iter().zip(&whole).position(|(a, b)| a != b)
            );
        }
    }

    /// Accepts `budget` bytes, then fails every write like a full disk.
    struct FullDisk {
        budget: usize,
    }

    impl Write for FullDisk {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.budget == 0 {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
            }
            let n = buf.len().min(self.budget);
            self.budget -= n;
            Ok(n)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn one_user() -> GeneratedData {
        let row = IndexMap::from([("email".to_string(), Value::String("a@b.c".into()))]);
        GeneratedData {
            tables: IndexMap::from([("users".to_string(), vec![row])]),
            deferred_updates: Vec::new(),
        }
    }

    fn assert_output_error(result: crate::error::Result<()>, context: &str) {
        match result {
            Err(SeedKitError::Output { message, source }) => {
                assert!(message.contains(context), "{message}");
                assert_eq!(source.kind(), io::ErrorKind::StorageFull);
            }
            other => panic!("expected an output error, got {other:?}"),
        }
    }

    #[test]
    fn failed_writes_report_what_was_being_written() {
        let data = one_user();
        let schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "app".into());
        // Fail just past the 42-byte SQL header, inside the users table.
        assert_output_error(
            super::sql::write_sql(&mut FullDisk { budget: 50 }, &data, &schema),
            "users",
        );
        assert_output_error(
            super::sql::write_postgres_copy(&mut FullDisk { budget: 60 }, &data, &schema),
            "users",
        );
        assert_output_error(
            super::csv::write_csv(&mut FullDisk { budget: 0 }, &data),
            "users",
        );
        assert_output_error(
            super::json::write_json(&mut FullDisk { budget: 0 }, &data),
            "JSON",
        );
    }
}
