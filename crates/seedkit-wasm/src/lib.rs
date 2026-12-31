//! SeedKit's schema-file pipeline for the browser playground: parse
//! `CREATE TABLE` statements, plan, generate and export, with no database.

use std::collections::BTreeMap;

use seedkit_core::classify::rules::classify_schema;
use seedkit_core::generate::{engine, plan::GenerationPlan};
use seedkit_core::graph::{cycle::break_cycles, dag::DependencyGraph, topo::topological_sort};
use seedkit_core::schema::types::DatabaseType;
use wasm_bindgen::prelude::*;

/// The most rows per table the playground generates. The page renders every
/// row it receives.
pub const MAX_ROWS: usize = 500;

/// What the page asks for.
pub struct Request<'a> {
    pub ddl: &'a str,
    /// `postgres`, `mysql` or `sqlite`.
    pub dialect: &'a str,
    pub rows: usize,
    pub seed: u64,
    /// `YYYY-MM-DD`: the date generated timestamps count back from.
    pub as_of: &'a str,
}

/// Generate rows for a schema. The result is a JSON object:
///
/// - `tables`: `[{ "name", "rows" }]` in insertion order
/// - `json`: the JSON export with `--include-keys`, as text, so the page
///   keeps the column order
/// - `sql`: the SQL export
/// - `generator`: the generator version a lock would record
pub fn run(request: &Request) -> Result<String, String> {
    let database = match request.dialect {
        "postgres" => DatabaseType::PostgreSQL,
        "mysql" => DatabaseType::MySQL,
        "sqlite" => DatabaseType::SQLite,
        other => return Err(format!("Unknown dialect '{other}'.")),
    };
    if !(1..=MAX_ROWS).contains(&request.rows) {
        return Err(format!(
            "The playground generates 1 to {MAX_ROWS} rows per table. Install SeedKit for more."
        ));
    }
    let base_time = chrono::NaiveDate::parse_from_str(request.as_of, "%Y-%m-%d")
        .map_err(|_| format!("'{}' is not a date like 2026-01-31.", request.as_of))?
        .and_hms_opt(0, 0, 0);

    // The page has no configuration file, so drop that label from messages.
    let problem = |error: seedkit_core::SeedKitError| {
        let message = error.to_string();
        match message.strip_prefix("Configuration error: ") {
            Some(rest) => rest.to_owned(),
            None => message,
        }
    };
    let schema =
        seedkit_core::schema::ddl::parse_schema(request.ddl, database, "playground", "public")
            .map_err(problem)?;

    let mut graph = DependencyGraph::from_schema(&schema);
    let deferred = break_cycles(&mut graph, &[]).map_err(problem)?;
    let order = topological_sort(&graph).map_err(problem)?.tables;
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &order,
        deferred,
        request.rows,
        &BTreeMap::new(),
        request.seed,
        base_time,
        &BTreeMap::new(),
        None,
    );
    let mut data = engine::execute_plan(&plan, &schema, None).map_err(problem)?;

    // The SQL leaves serial and identity keys to the database. The JSON
    // carries them, as `--include-keys` does, so the page can show which
    // parent each row refers to.
    let mut sql = Vec::new();
    seedkit_core::output::sql::write_sql_with_offset(
        &mut sql,
        &data,
        &schema,
        plan.sequence_offset,
    )
    .map_err(problem)?;
    seedkit_core::output::add_assigned_keys_to_data(&mut data, &schema, plan.sequence_offset)
        .map_err(problem)?;
    let mut json = Vec::new();
    seedkit_core::output::json::write_json(&mut json, &data).map_err(problem)?;
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).map_err(|e| e.to_string());

    let tables: Vec<_> = data
        .tables
        .iter()
        .map(|(name, rows)| serde_json::json!({ "name": name, "rows": rows.len() }))
        .collect();
    Ok(serde_json::json!({
        "tables": tables,
        "json": text(json)?,
        "sql": text(sql)?,
        "generator": plan.generator_version,
    })
    .to_string())
}

/// `run` for JavaScript. Returns the result as JSON text and throws the
/// message when the schema can't be read or its rows can't be generated.
#[wasm_bindgen]
pub fn generate(
    ddl: &str,
    dialect: &str,
    rows: u32,
    seed: u32,
    as_of: &str,
) -> Result<String, JsError> {
    run(&Request {
        ddl,
        dialect,
        rows: rows as usize,
        seed: u64::from(seed),
        as_of,
    })
    .map_err(|message| JsError::new(&message))
}

/// The SeedKit version the playground was built from.
#[wasm_bindgen]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").into()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHOP: &str = "CREATE TABLE users (
            id SERIAL PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            created_at TIMESTAMPTZ NOT NULL
        );
        CREATE TABLE orders (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            status TEXT NOT NULL CHECK (status IN ('pending', 'paid')),
            total_cents INTEGER NOT NULL CHECK (total_cents > 0)
        );";

    fn request(ddl: &str) -> Request<'_> {
        Request {
            ddl,
            dialect: "postgres",
            rows: 20,
            seed: 42,
            as_of: "2026-01-01",
        }
    }

    fn output(request: &Request) -> serde_json::Value {
        serde_json::from_str(&run(request).unwrap()).unwrap()
    }

    #[test]
    fn generates_related_rows_that_keep_the_schema_constraints() {
        let out = output(&request(SHOP));
        // Parents come first.
        assert_eq!(
            out["tables"],
            serde_json::json!([{"name": "users", "rows": 20}, {"name": "orders", "rows": 20}])
        );
        let data: serde_json::Value = serde_json::from_str(out["json"].as_str().unwrap()).unwrap();
        // Parents carry the key their children point at.
        assert_eq!(data["users"][0]["id"], 1);
        assert_eq!(data["users"][19]["id"], 20);
        for order in data["orders"].as_array().unwrap() {
            assert!(
                (1..=20).contains(&order["user_id"].as_i64().unwrap()),
                "{order}"
            );
            assert!(
                matches!(order["status"].as_str(), Some("pending" | "paid")),
                "{order}"
            );
            assert!(order["total_cents"].as_i64().unwrap() > 0, "{order}");
        }
        let sql = out["sql"].as_str().unwrap();
        // The database assigns the keys when the SQL runs.
        assert!(
            sql.contains(r#"INSERT INTO "public"."orders" ("user_id", "status", "total_cents")"#),
            "{sql}"
        );
    }

    #[test]
    fn the_same_seed_and_date_give_the_same_rows() {
        assert_eq!(run(&request(SHOP)), run(&request(SHOP)));
        let other = Request {
            seed: 7,
            ..request(SHOP)
        };
        assert_ne!(run(&request(SHOP)), run(&other));
    }

    #[test]
    fn each_dialect_writes_its_own_sql() {
        let ddl = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);";
        for (dialect, quoted) in [("mysql", "`notes`"), ("sqlite", "\"notes\"")] {
            let out = output(&Request {
                dialect,
                ..request(ddl)
            });
            assert!(out["sql"].as_str().unwrap().contains(quoted), "{dialect}");
        }
    }

    #[test]
    fn bad_input_is_explained() {
        let message = |request: Request| run(&request).unwrap_err();
        assert_eq!(
            message(request("SELECT 1;")),
            "the schema file contains no CREATE TABLE statements"
        );
        assert!(message(request("CREATE TABLE ("))
            .to_lowercase()
            .contains("sql"));
        assert!(message(Request {
            rows: 501,
            ..request(SHOP)
        })
        .contains("1 to 500"));
        assert!(message(Request {
            rows: 0,
            ..request(SHOP)
        })
        .contains("1 to 500"));
        assert!(message(Request {
            as_of: "soon",
            ..request(SHOP)
        })
        .contains("not a date"));
        assert!(message(Request {
            dialect: "oracle",
            ..request(SHOP)
        })
        .contains("Unknown dialect"));
    }
}
