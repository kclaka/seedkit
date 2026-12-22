//! Transactional direct insertion. The generator uses logical IDs for omitted
//! auto-increment keys. Capture the actual keys on the inserting connection
//! before using them in a child row or a deferred update.

mod input;
use crate::generate::plan::GenerationPlan;
use input::Input;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use indexmap::IndexMap;
use sqlx::Connection;

use crate::error::{Result, SeedKitError};
use crate::generate::engine::{DeferredUpdate, GeneratedData};
use crate::generate::value::Value;
use crate::schema::types::{DatabaseSchema, DatabaseType, Table};

const INSERT_BATCH_SIZE: usize = 100;
const PROGRESS_BATCH_SIZE: usize = 100;
type Row = IndexMap<String, Value>;
type Progress<'a> = Option<&'a (dyn Fn(usize, usize) + Send + Sync)>;

/// Maps a referenced (table, column) and its generated integers to stored keys.
/// Separate maps also handle primary keys that are themselves foreign keys.
type KeyMap<'a> = HashMap<(&'a str, &'a str), HashMap<i64, i64>>;

/// Insert rows generated with the default sequence offset in one transaction.
pub async fn insert_direct(
    data: &GeneratedData,
    schema: &DatabaseSchema,
    db_url: &str,
    progress_callback: Progress<'_>,
) -> Result<()> {
    insert_direct_with_offset(data, schema, db_url, 0, progress_callback).await
}

/// Insert rows using the same logical sequence offset as their generation plan.
pub async fn insert_direct_with_offset(
    data: &GeneratedData,
    schema: &DatabaseSchema,
    db_url: &str,
    sequence_offset: u64,
    progress_callback: Progress<'_>,
) -> Result<()> {
    write_direct(
        Input::Data(data),
        schema,
        db_url,
        &[],
        sequence_offset,
        progress_callback,
    )
    .await
}

/// Generate and insert an acyclic plan in bounded batches. Returns whether
/// COPY was used. Generation and database failures roll back the transaction.
pub async fn insert_plan(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    db_url: &str,
    copy: bool,
    progress: Progress<'_>,
) -> Result<bool> {
    if !crate::generate::engine::can_stream(plan) {
        return Err(SeedKitError::Config {
            message: "Generate this plan with execute_plan before direct insertion".into(),
        });
    }
    let input = Input::Plan(plan);
    if copy && copy_input(input, schema, db_url, progress).await? {
        return Ok(true);
    }
    write_direct(input, schema, db_url, &[], plan.sequence_offset, progress).await?;
    Ok(false)
}

/// Try PostgreSQL COPY in a single transaction. A false result means that
/// this plan needs INSERT semantics. Never retry a failed write automatically.
pub async fn try_postgres_copy(
    data: &GeneratedData,
    schema: &DatabaseSchema,
    db_url: &str,
    progress: Progress<'_>,
) -> Result<bool> {
    if !data.deferred_updates.is_empty() {
        return Ok(false);
    }
    copy_input(Input::Data(data), schema, db_url, progress).await
}

async fn copy_input(
    input: Input<'_>,
    schema: &DatabaseSchema,
    db_url: &str,
    progress: Progress<'_>,
) -> Result<bool> {
    if schema.database_type != DatabaseType::PostgreSQL {
        return Ok(false);
    }
    let shapes = input.shapes();
    for (&name, shape) in &shapes {
        if shape.count == 0 {
            continue;
        }
        let Some(table) = schema.tables.get(name) else {
            return Ok(false);
        };
        if shape.columns.is_empty()
            || auto_key(table).is_some_and(|key| shape.columns.contains(&key))
            || !shape.fixed
            || table.local_foreign_keys().any(|fk| {
                shapes.contains_key(fk.referenced_table.as_str())
                    && schema
                        .tables
                        .get(&fk.referenced_table)
                        .and_then(auto_key)
                        .is_some_and(|key| fk.referenced_columns.iter().any(|col| col == key))
            })
        {
            return Ok(false);
        }
    }

    let mut conn = sqlx::PgConnection::connect(db_url)
        .await
        .map_err(|source| SeedKitError::Connection {
            message: "Failed to connect for PostgreSQL COPY".into(),
            connection_hint: sanitize_url(db_url),
            source,
        })?;
    let mut tx = conn
        .begin()
        .await
        .map_err(|e| insert_error("(session)", 0, "BEGIN", e))?;
    for name in shapes.keys() {
        if sqlx::query_scalar::<_, bool>("SELECT pg_catalog.row_security_active($1::regclass)")
            .bind(schema.quoted_table(name))
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| insert_error(name, 0, "SELECT", e))?
        {
            return Ok(false);
        }
    }
    let total = shapes.values().map(|s| s.count).sum();
    let mut inserted = 0;
    let mut buf = Vec::new();
    let mut reader = input.reader(schema);
    while let Some((name, start, rows)) = reader.next().await? {
        let Some(first) = rows.first() else { continue };
        let columns = first
            .keys()
            .map(|key| schema.database_type.quote_identifier(key))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("COPY {} ({columns}) FROM STDIN", schema.quoted_table(name));
        let mut sink = tx
            .copy_in_raw(&sql)
            .await
            .map_err(|e| insert_error(name, start, "COPY", e))?;
        for chunk in rows.chunks(1000) {
            buf.clear();
            super::sql::write_copy_rows(&mut buf, chunk)?;
            sink.send(&buf[..])
                .await
                .map_err(|e| insert_error(name, start, "COPY", e))?;
            inserted += chunk.len();
            report_progress(progress, inserted, chunk.len(), total);
        }
        let count = sink
            .finish()
            .await
            .map_err(|e| insert_error(name, start, "COPY", e))?;
        if count != rows.len() as u64 {
            return Err(SeedKitError::Other(format!(
                "COPY accepted {count} of {} rows for {name}",
                rows.len()
            )));
        }
    }
    tx.commit()
        .await
        .map_err(|e| insert_error("(session)", inserted, "COMMIT", e))?;
    Ok(true)
}

/// Delete every row of `tables` (given in insertion order) and insert `data`
/// in one transaction, so a failure leaves the database unchanged.
///
/// PostgreSQL uses `TRUNCATE … RESTART IDENTITY` without `CASCADE`: it
/// refuses when a table outside `tables` references them. MySQL and SQLite
/// delete in reverse insertion order after clearing foreign keys that point
/// forward or at their own table, which is how cycles are broken. SQLite also
/// resets `AUTOINCREMENT` counters. MySQL keeps its counters, because
/// `ALTER TABLE … AUTO_INCREMENT` would commit the transaction.
pub async fn replace_direct(
    data: &GeneratedData,
    schema: &DatabaseSchema,
    db_url: &str,
    tables: &[String],
    sequence_offset: u64,
    progress_callback: Progress<'_>,
) -> Result<()> {
    write_direct(
        Input::Data(data),
        schema,
        db_url,
        tables,
        sequence_offset,
        progress_callback,
    )
    .await
}

async fn write_direct(
    input: Input<'_>,
    schema: &DatabaseSchema,
    db_url: &str,
    clear: &[String],
    sequence_offset: u64,
    progress_callback: Progress<'_>,
) -> Result<()> {
    sqlx::any::install_default_drivers();
    let mut conn = sqlx::AnyConnection::connect(db_url)
        .await
        .map_err(|source| SeedKitError::Connection {
            message: "Failed to connect for direct insertion".into(),
            connection_hint: sanitize_url(db_url),
            source,
        })?;
    let mut tx = conn
        .begin()
        .await
        .map_err(|e| insert_error("(session)", 0, "BEGIN", e))?;
    if !clear.is_empty() {
        check_reset_scope(&mut tx, schema, clear, ResetMode::Apply).await?;
    }
    for sql in clear_statements(schema, clear) {
        sqlx::query(&sql)
            .execute(&mut *tx)
            .await
            .map_err(|e| insert_error("(reset)", 0, &sql, e))?;
    }
    if schema.database_type == DatabaseType::SQLite && !clear.is_empty() {
        reset_sqlite_counters(&mut tx, clear)
            .await
            .map_err(|e| insert_error("(reset)", 0, "DELETE FROM sqlite_sequence", e))?;
    }
    let db_type = &schema.database_type;
    let shapes = input.shapes();
    let total_rows = shapes.values().map(|s| s.count).sum();
    let mut rows_inserted = 0;
    let mut keys = KeyMap::new();
    let mut referenced: HashSet<(&str, &str)> = schema
        .tables
        .values()
        .filter(|table| shapes.contains_key(table.name.as_str()))
        .flat_map(|table| table.local_foreign_keys())
        .flat_map(|fk| {
            fk.referenced_columns
                .iter()
                .map(|col| (fk.referenced_table.as_str(), col.as_str()))
        })
        .collect();
    let updates: &[DeferredUpdate] = match input {
        Input::Data(data) => &data.deferred_updates,
        Input::Plan(_) => &[],
    };
    let deferred: HashSet<&str> = updates.iter().map(|u| u.table_name.as_str()).collect();
    for name in &deferred {
        if let Some(pk) = schema
            .tables
            .get(*name)
            .and_then(|t| t.primary_key.as_ref())
        {
            referenced.extend(pk.columns.iter().map(|col| (*name, col.as_str())));
        }
    }
    // Register managed keys before inserting any rows. An unresolved logical
    // reference must never fall through to an existing database row.
    for (&name, shape) in &shapes {
        if let Some(table) = schema.tables.get(name) {
            if let Some(key) = auto_key(table) {
                if !shape.columns.contains(&key)
                    && (referenced.contains(&(name, key)) || deferred.contains(name))
                {
                    keys.insert((name, key), HashMap::new());
                }
            }
        }
    }

    let mut reader = input.reader(schema);
    while let Some((name, start, rows)) = reader.next().await? {
        // Key maps borrow names from the schema/plan, never the current buffer.
        let (&name, shape) = shapes
            .get_key_value(name)
            .expect("table from the input plan");
        let mut start = start;
        // Older locks can vary which nullable defaults are omitted per row.
        for rows in rows.chunk_by(|left, right| left.keys().eq(right.keys())) {
            let Some(first) = rows.first() else { continue };
            let table = schema
                .tables
                .get(name)
                .ok_or_else(|| SeedKitError::Other(format!("Missing schema for {name}")))?;
            let quoted_table = schema.quoted_table(name);
            let columns: Vec<_> = first.keys().collect();
            let col_list = columns
                .iter()
                .map(|col| quote_identifier(col, db_type))
                .collect::<Vec<_>>()
                .join(", ");
            let auto = auto_key(table);
            let capture = auto.filter(|key| keys.contains_key(&(name, key)));
            // Only PostgreSQL can attach a source ordinal to a data-modifying CTE.
            let pg_capture = capture.filter(|_| *db_type == DatabaseType::PostgreSQL);
            let batch_size = if pg_capture.is_some() {
                32
            } else if capture.is_some() || columns.is_empty() {
                1
            } else {
                INSERT_BATCH_SIZE
            };
            let explicit_serial =
                auto.filter(|key| *db_type == DatabaseType::PostgreSQL && first.contains_key(*key));
            if start == 0 && explicit_serial.is_some() {
                let sql = format!("LOCK TABLE {quoted_table} IN SHARE ROW EXCLUSIVE MODE");
                sqlx::query(&sql)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| insert_error(name, 0, &sql, e))?;
            }
            for (batch, chunk) in rows.chunks(batch_size).enumerate() {
                let index = start + batch * batch_size;
                let remapped = remap_rows(chunk, table, &referenced, &mut keys)?;
                if let Some(key) = pg_capture.filter(|_| chunk.len() > 1) {
                    // RETURNING order is unspecified. Give each source row its own
                    // ordinal even when sequences have gaps or triggers rewrite IDs.
                    let pk = quote_identifier(key, db_type);
                    let mut queries = Vec::with_capacity(chunk.len());
                    let mut ids = Vec::with_capacity(chunk.len());
                    for (i, row) in remapped.iter().enumerate() {
                        let insert = build_batched_insert(
                            &quoted_table,
                            &col_list,
                            &columns,
                            std::slice::from_ref(row),
                            db_type,
                        );
                        queries.push(format!(
                            "r{i} AS ({insert} RETURNING CAST({pk} AS BIGINT) AS id)"
                        ));
                        ids.push(format!("SELECT {i} AS ordinal,id FROM r{i}"));
                    }
                    let sql = format!("WITH {} {}", queries.join(", "), ids.join(" UNION ALL "));
                    let result: Vec<(i32, i64)> = sqlx::query_as(&sql)
                        .persistent(false)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(|e| insert_error(name, index, &sql, e))?;
                    if result.len() != chunk.len() {
                        return Err(SeedKitError::Other(format!(
                            "Not all keys were returned for {name}.{key}"
                        )));
                    }
                    let map = keys.entry((name, key)).or_default();
                    for (ordinal, id) in result {
                        map.insert(logical_id(sequence_offset, index + ordinal as usize)?, id);
                    }
                } else {
                    let mut sql = build_batched_insert(
                        &quoted_table,
                        &col_list,
                        &columns,
                        &remapped,
                        db_type,
                    );
                    if let Some(key) = capture {
                        let actual = if *db_type == DatabaseType::MySQL {
                            let result = sqlx::query(&sql)
                                .persistent(false)
                                .execute(&mut *tx)
                                .await
                                .map_err(|e| insert_error(name, index, &sql, e))?;
                            result.last_insert_id().filter(|id| *id > 0).ok_or_else(|| {
                        SeedKitError::Other(format!("Missing or out-of-range generated key for {name}.{key} at row {index}"))
                    })?
                        } else {
                            sql.push_str(&format!(
                                " RETURNING CAST({} AS BIGINT)",
                                quote_identifier(key, db_type)
                            ));
                            sqlx::query_scalar::<_, i64>(&sql)
                                .persistent(false)
                                .fetch_one(&mut *tx)
                                .await
                                .map_err(|e| insert_error(name, index, &sql, e))?
                        };
                        keys.entry((name, key))
                            .or_default()
                            .insert(logical_id(sequence_offset, index)?, actual);
                    } else {
                        execute_literal(&mut tx, &sql)
                            .await
                            .map_err(|e| insert_error(name, index, &sql, e))?;
                    }
                }
                rows_inserted += chunk.len();
                report_progress(progress_callback, rows_inserted, chunk.len(), total_rows);
            }
            // Explicit serial values bypass nextval(). Database-assigned values
            // already advanced their sequence and must never rewind it on append.
            if let Some(key) = explicit_serial.filter(|_| start + rows.len() == shape.count) {
                let pk = quote_identifier(key, db_type);
                let sql = format!(
                "WITH s AS (SELECT pg_get_serial_sequence($1, $2)::regclass AS seq),
                      m AS (SELECT MAX({pk}) AS id FROM {quoted_table})
                 SELECT setval(seq, id) FROM s, m WHERE id > COALESCE(pg_sequence_last_value(seq), 0)"
            );
                sqlx::query(&sql)
                    .bind(&quoted_table)
                    .bind(key)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| insert_error(name, 0, &sql, e))?;
            }
            start += rows.len();
        }
    }
    if let Input::Data(data) = input {
        for updates in data
            .deferred_updates
            .chunk_by(|a, b| a.table_name == b.table_name && a.row_index == b.row_index)
        {
            let update = &updates[0];
            let sql = build_deferred_update(updates, data, schema, &keys, sequence_offset)?;
            execute_literal(&mut tx, &sql)
                .await
                .map_err(|e| insert_error(&update.table_name, update.row_index, &sql, e))?;
        }
    }
    tx.commit()
        .await
        .map_err(|e| insert_error("(session)", rows_inserted, "COMMIT", e))?;
    Ok(())
}

/// Bypass the statement cache for single-use literal batches. Retain the
/// single-statement protocol for SQL containing delimiters or escape sequences.
async fn execute_literal(
    conn: &mut sqlx::AnyConnection,
    sql: &str,
) -> std::result::Result<(), sqlx::Error> {
    if sql.contains([';', '\\', '\0']) {
        sqlx::query(sql).persistent(false).execute(conn).await?;
    } else {
        sqlx::raw_sql(sql).execute(conn).await?;
    }
    Ok(())
}

/// Physical rows currently in the tables selected for reset. A catalog check
/// can block the reset even when all row counts are available.
pub struct ResetInspection {
    pub row_counts: HashMap<String, i64>,
    pub blockers: Vec<SeedKitError>,
}

#[derive(PartialEq, Eq)]
enum ResetMode {
    Inspect,
    Apply,
}

/// Inspect the proposed deletion with SELECTs only. A real reset must repeat
/// the scope check under its write locks, since the schema can change.
pub async fn inspect_reset(
    schema: &DatabaseSchema,
    db_url: &str,
    tables: &[String],
) -> Result<ResetInspection> {
    sqlx::any::install_default_drivers();
    let introspection = |source| SeedKitError::Introspection {
        query: "inspect reset scope".into(),
        source,
    };
    let mut conn = sqlx::AnyConnection::connect(db_url)
        .await
        .map_err(introspection)?;
    // Autocommit releases each read / metadata lock before counting the next
    // table. A preview describes a moving database, not a consistent snapshot.
    let mut row_counts = HashMap::new();
    let mut blockers = Vec::new();
    for name in tables {
        let quoted = schema.quoted_table(name);
        let count = match schema.database_type {
            DatabaseType::PostgreSQL => {
                // Check RLS and count in one statement. TRUNCATE bypasses row
                // policies. ONLY keeps an inheritance child's rows out of its
                // parent's count. A partitioned table holds no rows itself and
                // its partitions are not tables of the plan, so count through it.
                sqlx::query_scalar(&format!(
                    "SELECT (SELECT COUNT(*) FROM ONLY {quoted})
                          + (SELECT COUNT(*) FROM {quoted}
                             WHERE (SELECT relkind = 'p' FROM pg_catalog.pg_class
                                    WHERE oid = $1::regclass))
                     WHERE NOT pg_catalog.row_security_active($1::regclass)"
                ))
                .bind(&quoted)
                .fetch_optional(&mut conn)
                .await
            }
            DatabaseType::MySQL => {
                sqlx::query_scalar(&format!("SELECT CAST(COUNT(*) AS SIGNED) FROM {quoted}"))
                    .fetch_optional(&mut conn)
                    .await
            }
            DatabaseType::SQLite => {
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {quoted}"))
                    .fetch_optional(&mut conn)
                    .await
            }
        };
        match count {
            Ok(Some(n)) => {
                row_counts.insert(name.clone(), n);
            }
            Ok(None) => blockers.push(SeedKitError::Other(format!(
                "Cannot count all rows in {quoted} with row security active"
            ))),
            Err(source) => blockers.push(SeedKitError::Introspection {
                query: format!("count rows in {quoted}"),
                source,
            }),
        }
    }
    if let Err(error) = check_reset_scope(&mut conn, schema, tables, ResetMode::Inspect).await {
        blockers.push(error);
    }
    Ok(ResetInspection {
        row_counts,
        blockers,
    })
}

/// Deleting rows that a table outside the reset references would fail, or
/// worse, cascade into that table. Stop before touching anything.
pub fn refuse_outside_references(schema: &DatabaseSchema, tables: &[String]) -> Result<()> {
    let tables: HashSet<_> = tables.iter().collect();
    let mut references = Vec::new();
    for (name, table) in &schema.tables {
        if tables.contains(name) {
            continue;
        }
        for fk in table.local_foreign_keys() {
            if tables.contains(&fk.referenced_table) {
                references.push(format!(
                    "{name}.{} references {}",
                    fk.source_columns.join(", "),
                    fk.referenced_table
                ));
            }
        }
    }
    if !references.is_empty() {
        return Err(SeedKitError::Other(format!(
            "seedkit reset would delete rows that tables outside the reset reference:\n  {}\n\
             Include those tables in the reset, or exclude the tables they reference.",
            references.join("\n  ")
        )));
    }
    Ok(())
}

fn selected_pg_table(
    schema: &DatabaseSchema,
    tables: &[String],
    namespace: &str,
    child: &str,
) -> bool {
    tables.iter().any(|name| name == child)
        && schema
            .tables
            .get(child)
            .and_then(|table| table.schema_name.as_deref())
            .unwrap_or("public")
            == namespace
}

/// The writer holds locks until commit so concurrent DDL cannot invalidate the check.
async fn check_reset_scope(
    conn: &mut sqlx::AnyConnection,
    schema: &DatabaseSchema,
    tables: &[String],
    mode: ResetMode,
) -> Result<()> {
    // Only consult the server for hidden or cross-schema references after
    // the visible references pass, so a single FK is reported once.
    if mode == ResetMode::Inspect {
        refuse_outside_references(schema, tables)?;
    }
    let catalog_error = |source| SeedKitError::Introspection {
        query: "verify tables affected by reset".into(),
        source,
    };
    match schema.database_type {
        DatabaseType::PostgreSQL => {
            // TRUNCATE descends through inheritance and partitions even
            // without CASCADE. Every direct child must be in the plan, and
            // will therefore undergo this same check for its own children.
            for name in tables {
                let quoted = schema.quoted_table(name);
                if mode == ResetMode::Apply {
                    sqlx::query(&format!(
                        "LOCK TABLE ONLY {quoted} IN ACCESS EXCLUSIVE MODE"
                    ))
                    .execute(&mut *conn)
                    .await
                    .map_err(catalog_error)?;
                } else {
                    // TRUNCATE without CASCADE checks these at execution time.
                    // A preview must discover inbound references without trying it.
                    let incoming: Vec<(String, String)> = sqlx::query_as(
                        "SELECT n.nspname::text, c.relname::text FROM pg_constraint f
                         JOIN pg_class c ON c.oid = f.conrelid
                         JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE f.contype = 'f' AND f.confrelid = $1::regclass",
                    )
                    .bind(&quoted)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(catalog_error)?;
                    for (namespace, child) in incoming {
                        if !selected_pg_table(schema, tables, &namespace, &child) {
                            return Err(SeedKitError::Other(format!("Cannot reset {quoted}: {namespace}.{child} references it from outside the reset")));
                        }
                    }
                }
                let children: Vec<(String, String)> = sqlx::query_as(
                    "SELECT n.nspname::text, c.relname::text FROM pg_inherits i
                     JOIN pg_class c ON c.oid = i.inhrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE i.inhparent = $1::regclass AND NOT c.relispartition",
                )
                .bind(&quoted)
                .fetch_all(&mut *conn)
                .await
                .map_err(catalog_error)?;
                for (namespace, child) in children {
                    if !selected_pg_table(schema, tables, &namespace, &child) {
                        return Err(SeedKitError::Other(format!(
                            "Cannot reset {quoted}: descendant {namespace}.{child} is outside the reset"
                        )));
                    }
                }
            }
        }
        DatabaseType::MySQL => {
            if mode == ResetMode::Apply {
                for name in tables {
                    // A statement in this transaction holds a metadata lock.
                    sqlx::query(&format!(
                        "SELECT 1 FROM {} LIMIT 0",
                        schema.quoted_table(name)
                    ))
                    .execute(&mut *conn)
                    .await
                    .map_err(catalog_error)?;
                }
            }
            // KEY_COLUMN_USAGE can hide children in other databases.
            // InnoDB exposes both ends as database/table identifiers.
            let inbound: Vec<(String, String, String)> = sqlx::query_as(
                "SELECT CAST(DATABASE() AS CHAR), CAST(REF_NAME AS CHAR), CAST(FOR_NAME AS CHAR)
                 FROM information_schema.INNODB_FOREIGN
                 WHERE SUBSTRING_INDEX(REF_NAME, '/', 1) = DATABASE()",
            )
            .fetch_all(&mut *conn)
            .await
            .map_err(|source| SeedKitError::Introspection {
                query: "cannot verify incoming references in INNODB_FOREIGN, reset stopped before deletion".into(),
                source,
            })?;
            for (db, parent, child) in inbound {
                let in_scope = |path: &str| {
                    path.split_once('/').is_some_and(|(database, table)| {
                        database == db && tables.iter().any(|name| name == table)
                    })
                };
                if in_scope(&parent) && !in_scope(&child) {
                    return Err(SeedKitError::Other(format!(
                        "Cannot reset {parent}: {child} references it from outside the reset"
                    )));
                }
            }
        }
        DatabaseType::SQLite => {}
    }
    Ok(())
}

/// Statements that empty `tables` (in insertion order) inside a transaction.
fn clear_statements(schema: &DatabaseSchema, tables: &[String]) -> Vec<String> {
    if tables.is_empty() {
        return Vec::new();
    }
    let quoted: Vec<String> = tables.iter().map(|t| schema.quoted_table(t)).collect();
    if schema.database_type == DatabaseType::PostgreSQL {
        return vec![format!(
            "TRUNCATE TABLE {} RESTART IDENTITY",
            quoted.join(", ")
        )];
    }
    let position = |name: &str| tables.iter().position(|t| t == name);
    let mut statements = Vec::new();
    // A foreign key to the same table or to one inserted later is a cycle
    // edge. Clear the nullable ones so the deletes below can proceed.
    for (index, name) in tables.iter().enumerate() {
        let Some(table) = schema.tables.get(name) else {
            continue;
        };
        for fk in table.local_foreign_keys() {
            let points_forward = position(&fk.referenced_table).is_some_and(|p| p >= index);
            let nullable = fk
                .source_columns
                .iter()
                .all(|c| table.columns.get(c).is_some_and(|col| col.nullable));
            if points_forward && nullable {
                let assignments: Vec<String> = fk
                    .source_columns
                    .iter()
                    .map(|c| format!("{} = NULL", schema.database_type.quote_identifier(c)))
                    .collect();
                statements.push(format!(
                    "UPDATE {} SET {}",
                    quoted[index],
                    assignments.join(", ")
                ));
            }
        }
    }
    statements.extend(quoted.iter().rev().map(|t| format!("DELETE FROM {t}")));
    statements
}

/// Restart SQLite `AUTOINCREMENT` counters for `tables`. The counter table
/// exists only once some table uses `AUTOINCREMENT`, and SQLite rejects a
/// statement that names a missing table, so check for it first.
async fn reset_sqlite_counters(
    tx: &mut sqlx::Transaction<'_, sqlx::Any>,
    tables: &[String],
) -> std::result::Result<(), sqlx::Error> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
    )
    .fetch_one(&mut **tx)
    .await?;
    if exists > 0 {
        for table in tables {
            sqlx::query("DELETE FROM sqlite_sequence WHERE name = ?")
                .bind(table)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

fn insert_error(table: &str, row_index: usize, sql: &str, source: sqlx::Error) -> SeedKitError {
    // SQL literals, failed cast inputs and duplicate values may be sensitive.
    let message = match source.as_database_error() {
        Some(db) if db.try_downcast_ref::<sqlx::sqlite::SqliteError>().is_some() => {
            db.message().to_owned()
        }
        Some(db) => {
            let reason = if db.is_unique_violation() {
                "duplicate key"
            } else if db.is_foreign_key_violation() {
                "foreign key violation"
            } else if db.is_check_violation() {
                "CHECK constraint failed"
            } else if matches!(db.kind(), sqlx::error::ErrorKind::NotNullViolation) {
                "NOT NULL constraint failed"
            } else if db.code().as_deref() == Some("0A000") && table == "(reset)" {
                "cannot truncate a table referenced by another table"
            } else {
                "database rejected the statement"
            };
            let constraint = db
                .constraint()
                .map(|c| format!(" ({c})"))
                .unwrap_or_default();
            format!(
                "{reason}{constraint} [database code {}]",
                db.code().unwrap_or_default()
            )
        }
        None => "Database operation failed. Check connectivity and permissions.".to_owned(),
    };
    SeedKitError::InsertFailed {
        table: table.to_owned(),
        row_index,
        message,
        sql_preview: sql.split_whitespace().next().unwrap_or_default().to_owned(),
        source,
    }
}

fn auto_key(table: &Table) -> Option<&str> {
    let mut keys = table.primary_key.as_ref()?.columns.iter().filter(|key| {
        table
            .columns
            .get(*key)
            .is_some_and(|col| col.is_auto_increment || col.data_type.is_serial())
    });
    let key = keys.next()?;
    keys.next().is_none().then_some(key.as_str())
}

pub(crate) fn logical_id(offset: u64, index: usize) -> Result<i64> {
    offset
        .checked_add(index as u64)
        .and_then(|i| i.checked_add(1))
        .and_then(|i| i64::try_from(i).ok())
        .ok_or_else(|| {
            SeedKitError::Other("Generated key exceeds the supported integer range".into())
        })
}

fn resolved(keys: &KeyMap<'_>, target: (&str, &str), value: &Value) -> Result<Option<i64>> {
    let (Some(map), Some(id)) = (keys.get(&target), value.as_int()) else {
        return Ok(None);
    };
    map.get(&id).copied().map(Some).ok_or_else(|| {
        SeedKitError::Other(format!(
            "No inserted key for {}.{} with generated value {id}",
            target.0, target.1
        ))
    })
}

fn remap_rows<'r, 's>(
    rows: &'r [Row],
    table: &'s Table,
    referenced: &HashSet<(&str, &str)>,
    keys: &mut KeyMap<'s>,
) -> Result<Cow<'r, [Row]>> {
    let mut result = Cow::Borrowed(rows);
    for fk in table.local_foreign_keys() {
        for (src, dst) in fk.source_columns.iter().zip(&fk.referenced_columns) {
            let target = (fk.referenced_table.as_str(), dst.as_str());
            if !keys.contains_key(&target) {
                continue;
            }
            for (i, row) in rows.iter().enumerate() {
                if let Some(value) = row.get(src) {
                    if let Some(actual) = resolved(keys, target, value)? {
                        let original = value.as_int().expect("resolved an integer foreign key");
                        if actual != original {
                            result.to_mut()[i].insert(src.clone(), Value::Int(actual));
                        }
                        let source = (table.name.as_str(), src.as_str());
                        if referenced.contains(&source) {
                            keys.entry(source).or_default().insert(original, actual);
                        }
                    }
                }
            }
        }
    }
    Ok(result)
}

/// Build a batched multi-row INSERT statement.
///
/// Produces: `INSERT INTO "table" ("col1", "col2") VALUES (v1, v2), (v3, v4)`
fn build_batched_insert(
    quoted_table: &str,
    col_list: &str,
    columns: &[&String],
    rows: &[IndexMap<String, Value>],
    db_type: &DatabaseType,
) -> String {
    if columns.is_empty() {
        return match db_type {
            DatabaseType::MySQL => format!("INSERT INTO {quoted_table} () VALUES ()"),
            _ => format!("INSERT INTO {quoted_table} DEFAULT VALUES"),
        };
    }
    let mut sql = format!("INSERT INTO {} ({}) VALUES ", quoted_table, col_list);

    for (i, row) in rows.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push('(');
        for (j, col) in columns.iter().enumerate() {
            if j > 0 {
                sql.push_str(", ");
            }
            use std::fmt::Write;
            write!(
                &mut sql,
                "{}",
                row.get(*col).unwrap_or(&Value::Null).literal(*db_type)
            )
            .expect("writing to String");
        }
        sql.push(')');
    }

    sql
}

fn build_deferred_update(
    updates: &[DeferredUpdate],
    data: &GeneratedData,
    schema: &DatabaseSchema,
    keys: &KeyMap<'_>,
    sequence_offset: u64,
) -> Result<String> {
    let update = &updates[0];
    let invalid = || SeedKitError::DeferredUpdateTarget {
        table: update.table_name.clone(),
        row_index: update.row_index,
        message: "a complete inserted primary key is required".into(),
    };
    let table = schema.tables.get(&update.table_name).ok_or_else(invalid)?;
    let pk = table
        .primary_key
        .as_ref()
        .filter(|pk| !pk.columns.is_empty())
        .ok_or_else(invalid)?;
    let rows = data.tables.get(&table.name).ok_or_else(invalid)?;
    let row = rows.get(update.row_index).ok_or_else(invalid)?;
    let db_type = &schema.database_type;
    let mut predicates = Vec::new();
    for col in &pk.columns {
        let target = (table.name.as_str(), col.as_str());
        let value = match row.get(col) {
            Some(value) if rows[0].contains_key(col) && !value.is_null() => {
                resolved(keys, target, value)?
                    .map(Value::Int)
                    .unwrap_or_else(|| value.clone())
            }
            None if !rows[0].contains_key(col) && auto_key(table) == Some(col) => {
                let id = logical_id(sequence_offset, update.row_index)?;
                Value::Int(
                    *keys
                        .get(&target)
                        .and_then(|ids| ids.get(&id))
                        .ok_or_else(invalid)?,
                )
            }
            _ => return Err(invalid()),
        };
        predicates.push(format!(
            "{} = {}",
            quote_identifier(col, db_type),
            value.to_sql_literal(db_type)
        ));
    }
    let mut assignments = Vec::new();
    for update in updates {
        let mut value = update.value.clone();
        for fk in table.local_foreign_keys() {
            for (src, dst) in fk.source_columns.iter().zip(&fk.referenced_columns) {
                if src == &update.column_name {
                    if let Some(actual) =
                        resolved(keys, (&fk.referenced_table, dst), &update.value)?
                    {
                        value = Value::Int(actual);
                    }
                }
            }
        }
        assignments.push(format!(
            "{} = {}",
            quote_identifier(&update.column_name, db_type),
            value.to_sql_literal(db_type)
        ));
    }
    Ok(format!(
        "UPDATE {} SET {} WHERE {}",
        schema.quoted_table(&table.name),
        assignments.join(", "),
        predicates.join(" AND ")
    ))
}

/// Quote a SQL identifier based on database type.
fn quote_identifier(name: &str, db_type: &DatabaseType) -> String {
    db_type.quote_identifier(name)
}

/// A parse failure must never echo the original connection string.
fn sanitize_url(db_url: &str) -> String {
    let Ok(mut url) = url::Url::parse(db_url) else {
        return "database".to_owned();
    };
    url.set_query(None);
    url.set_fragment(None);
    let _ = url.set_password(None);
    let _ = url.set_username("");
    url.to_string()
}

/// Report progress in batches to avoid terminal I/O overhead.
fn report_progress(
    callback: Option<&(dyn Fn(usize, usize) + Send + Sync)>,
    current: usize,
    batch: usize,
    total: usize,
) {
    if let Some(cb) = callback {
        if current / PROGRESS_BATCH_SIZE != (current - batch) / PROGRESS_BATCH_SIZE
            || current == total
        {
            cb(current, total);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;

    #[test]
    fn test_build_batched_insert() {
        let col_name = "name".to_string();
        let col_age = "age".to_string();

        let mut row1 = IndexMap::new();
        row1.insert(col_name.clone(), Value::String(Cow::Borrowed("Alice")));
        row1.insert(col_age.clone(), Value::Int(30));

        let mut row2 = IndexMap::new();
        row2.insert(col_name.clone(), Value::String(Cow::Borrowed("Bob")));
        row2.insert(col_age.clone(), Value::Int(25));

        let columns = vec![&col_name, &col_age];
        let db_type = DatabaseType::PostgreSQL;
        let rows = [row1, row2];

        let sql = build_batched_insert("\"users\"", "\"name\", \"age\"", &columns, &rows, &db_type);

        assert!(sql.starts_with("INSERT INTO \"users\" (\"name\", \"age\") VALUES "));
        assert!(sql.contains("('Alice', 30)"));
        assert!(sql.contains("('Bob', 25)"));
    }

    #[test]
    fn test_build_batched_insert_mysql_quoting() {
        let col_email = "email".to_string();

        let mut row = IndexMap::new();
        row.insert(col_email.clone(), Value::String(Cow::Borrowed("a@b.com")));

        let columns = vec![&col_email];
        let db_type = DatabaseType::MySQL;
        let rows = [row];

        let sql = build_batched_insert("`users`", "`email`", &columns, &rows, &db_type);

        assert!(sql.starts_with("INSERT INTO `users`"));
        assert!(sql.contains("('a@b.com')"));
    }

    #[test]
    fn test_quote_identifier_postgres() {
        assert_eq!(
            quote_identifier("users", &DatabaseType::PostgreSQL),
            "\"users\""
        );
    }

    #[test]
    fn test_quote_identifier_mysql() {
        assert_eq!(quote_identifier("users", &DatabaseType::MySQL), "`users`");
    }

    #[test]
    fn connection_hints_omit_all_credentials() {
        for input in [
            "postgres://user:secret@localhost:5432/app?password=secret",
            "mysql://user:p%40ss@localhost/app?token=secret#secret",
            "sqlite://test.db?password=secret",
            "postgres://user:secret@localhost:invalid/app",
        ] {
            let hint = sanitize_url(input);
            assert!(
                !hint.contains(['@', '?', '#'])
                    && !hint.contains("secret")
                    && !hint.contains("user")
            );
        }
        assert_eq!(
            sanitize_url("postgres://admin:p%40ss@localhost/db"),
            "postgres://localhost/db"
        );
    }

    #[test]
    fn progress_crosses_batch_boundaries_after_a_short_table() {
        let reports = std::sync::Mutex::new(Vec::new());
        let record = |n, _| reports.lock().unwrap().push(n);
        for (n, size) in [(3, 3), (103, 100), (203, 100), (204, 1), (205, 1)] {
            report_progress(Some(&record), n, size, 205);
        }
        assert_eq!(*reports.lock().unwrap(), [103, 203, 205]);
    }

    // --- Deferred update tests ---

    #[test]
    fn test_build_deferred_update() {
        use crate::schema::types::{DatabaseSchema, PrimaryKey, Table};

        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let mut table = Table::new("users".to_string());
        table.primary_key = Some(PrimaryKey {
            columns: vec!["id".to_string()],
            name: None,
        });
        schema.tables.insert("users".to_string(), table);

        let mut row = IndexMap::new();
        row.insert("id".to_string(), Value::Int(5));
        row.insert("name".to_string(), Value::String(Cow::Borrowed("Alice")));

        let mut tables = IndexMap::new();
        tables.insert("users".to_string(), vec![row]);

        let data = GeneratedData {
            tables,
            deferred_updates: Vec::new(),
        };

        let update = DeferredUpdate {
            table_name: "users".to_string(),
            row_index: 0,
            column_name: "manager_id".to_string(),
            value: Value::Int(3),
        };

        let sql = build_deferred_update(&[update], &data, &schema, &KeyMap::new(), 0);
        let sql = sql.unwrap();
        assert!(sql.contains("UPDATE \"users\""));
        assert!(sql.contains("SET \"manager_id\" = 3"));
        assert!(sql.contains("WHERE \"id\" = 5"));
    }
}
