//! Compile logical relation paths into SeedKit's existing scenario rules.
//! The lock stores physical names and counts, not a second replay format.
use std::collections::BTreeMap;

use anyhow::{bail, ensure, Context, Result};
use seedkit_core::config::{FixtureValue, ModelFixture, SeedKitConfig};
use seedkit_core::generate::scenario::{NamedScenario, Scenario};
use seedkit_core::schema::types::DatabaseSchema;

use super::{Field, Models};
use crate::args::GenerationOptions;

/// CLI roots and saved fixtures share resolution, sizing, and lock replay.
pub(in crate::commands) fn selection(
    args: &GenerationOptions,
    config: Option<&SeedKitConfig>,
) -> Result<Option<ModelFixture>> {
    // Explicit table selection takes precedence over a default fixture.
    // Clap rejects these options with an explicit --fixture or --root.
    if args.from_lock
        || args.scenario.is_some()
        || args.source.schema_file.is_some()
        || !args.include.is_empty()
        || !args.exclude.is_empty()
        || !args.table_rows.is_empty()
        || args.subset.is_some()
    {
        return Ok(None);
    }
    if let Some(root) = &args.root {
        ensure!(
            args.source.source_kind(config).is_some(),
            "--root requires --from prisma, --from drizzle or [source] in seedkit.toml"
        );
        let mut with = BTreeMap::new();
        for (path, count) in &args.with {
            ensure!(
                with.insert(path.clone(), *count).is_none(),
                "Cannot size '{path}' twice in a fixture"
            );
        }
        let mut pin = BTreeMap::new();
        for entry in &args.pin {
            let (field, value) = entry
                .split_once('=')
                .context("Expected --pin FIELD=VALUE")?;
            ensure!(
                pin.insert(field.to_owned(), FixtureValue::Text(value.to_owned()))
                    .is_none(),
                "Duplicate --pin for {root}.{field}"
            );
        }
        return Ok(Some(ModelFixture {
            root: root.clone(),
            rows: args.rows,
            with,
            pin,
        }));
    }
    let Some(name) = args.fixture.as_ref().or_else(|| {
        let config = config?;
        if let (Some(selected), Some(saved)) = (args.source.from, &config.source) {
            if selected != saved.from {
                return None;
            }
        }
        config.generate.fixture.as_ref()
    }) else {
        return Ok(None);
    };
    ensure!(
        args.source.source_kind(config).is_some(),
        "Fixture '{name}' requires --from prisma, --from drizzle or [source] in seedkit.toml"
    );
    let fixture = config
        .and_then(|c| c.fixtures.get(name))
        .with_context(|| format!("Unknown fixture '{name}' in seedkit.toml"))?;
    Ok(Some(fixture.clone()))
}

impl Models {
    fn child_key<'a>(&'a self, parent: &str, relation: &Field) -> Result<&'a str> {
        ensure!(
            relation.keys.is_empty(),
            "This relation points to a parent. Start at {} and select its child relation instead",
            relation.kind
        );
        let child = self
            .models
            .get(&relation.kind)
            .context("Relation is outside the selected schema")?;
        let inverse = child.fields.values()
            .find(|f| f.kind == parent && f.relation == relation.relation && !f.keys.is_empty())
            .context("Expected a child foreign key. For many-to-many fixtures use an explicit join model")?;
        ensure!(
            inverse.keys.len() == 1,
            "Expected a single-column foreign key"
        );
        Ok(&child
            .fields
            .get(&inverse.keys[0])
            .context("Missing child key")?
            .column)
    }

    fn children<'a>(&'a self, name: &'a str) -> impl Iterator<Item = (&'a String, &'a Field)> {
        let mut seen = std::collections::BTreeSet::new();
        self.models[name].fields.iter().filter(move |(_, f)| {
            f.relation.is_some()
                && name != f.kind
                && self.child_key(name, f).is_ok()
                && seen.insert(&f.kind)
        })
    }

    pub(super) fn starter(&self, root: Option<&str>) -> Result<ModelFixture> {
        let root = match root {
            Some(name) if self.models.contains_key(name) => name,
            Some(name) => bail!("Unknown {} model '{name}'", self.source),
            None => self
                .models
                .keys()
                .max_by_key(|name| {
                    let parents = self.models[*name]
                        .fields
                        .values()
                        .filter(|f| !f.keys.is_empty())
                        .count();
                    (self.children(name).count(), std::cmp::Reverse(parents))
                })
                .context("No models available for a starter fixture")?,
        };
        let mut with = BTreeMap::new();
        let mut seen = std::collections::BTreeSet::from([root]);
        let mut pending = std::collections::VecDeque::from([(root, String::new())]);
        // Limit the example to two levels and four relations, including on
        // large schemas and graphs with multiple paths to the same model.
        while let Some((parent, prefix)) = pending.pop_front() {
            for (key, field) in self.children(parent) {
                if with.len() == 4 || !seen.insert(&field.kind) {
                    continue;
                }
                let path = format!("{prefix}{key}");
                if prefix.is_empty() {
                    pending.push_back((&field.kind, format!("{key}.")));
                }
                let count = if !field.list {
                    1
                } else if prefix.is_empty() {
                    3
                } else {
                    2
                };
                with.insert(path, count);
            }
        }
        Ok(ModelFixture {
            root: root.into(),
            rows: Some(3),
            with,
            pin: BTreeMap::new(),
        })
    }

    pub(in crate::commands) fn print_recipes(&self) {
        println!("{} fixture options", self.source);
        for (name, model) in &self.models {
            print!("  {} → --root {name} --rows 2", model.table);
            for (key, field) in self.children(name) {
                print!(" --with {key}={}", if field.list { 3 } else { 1 });
            }
            println!();
        }
        println!();
    }

    pub(in crate::commands) fn fixture(
        &self,
        fixture: &ModelFixture,
        schema: &DatabaseSchema,
        rows: usize,
    ) -> Result<(Vec<String>, NamedScenario)> {
        let root = fixture.root.as_str();
        let model = self.models.get(root).with_context(|| {
            format!(
                "Unknown {} model '{root}'. Available models: {}",
                self.source,
                self.models.keys().cloned().collect::<Vec<_>>().join(", ")
            )
        })?;
        let mut scenario = Scenario::default();
        scenario.rows.insert(model.table.clone(), rows);
        let mut tables = vec![model.table.clone()];
        let mut paths = BTreeMap::from([("", root)]);
        // Sorting puts each parent before its descendants, independent of CLI order.
        for (path, count) in &fixture.with {
            ensure!(!path.starts_with('.'), "Invalid --with path '{path}'");
            let (prefix, name) = path.rsplit_once('.').unwrap_or(("", path.as_str()));
            let parent = *paths.get(prefix).with_context(|| {
                format!("Set the parent count with --with {prefix}=COUNT before adding '{path}'")
            })?;
            let relation = self.models[parent]
                .fields
                .get(name)
                .filter(|field| field.relation.is_some())
                .with_context(|| {
                    format!("Unknown {} relation {parent}.{name} in --with", self.source)
                })?;
            let key = self
                .child_key(parent, relation)
                .with_context(|| format!("Invalid --with {path}"))?;
            let child = &self.models[&relation.kind];
            ensure!(
                !tables.contains(&child.table),
                "Cannot size {} twice in a fixture. Use one path per model",
                relation.kind
            );
            scenario
                .per_parent
                .insert(format!("{}.{key}", child.table), *count);
            paths.insert(path, &relation.kind);
            tables.push(child.table.clone());
        }

        if !fixture.pin.is_empty() {
            let mut record = BTreeMap::new();
            for (name, value) in &fixture.pin {
                let field = model
                    .fields
                    .get(name)
                    .with_context(|| format!("Unknown field {root}.{name} in --pin"))?;
                let column = schema.tables[&model.table]
                    .columns
                    .get(&field.column)
                    .filter(|_| field.relation.is_none() && !field.list)
                    .with_context(|| format!("--pin {root}.{name} needs a scalar field"))?;
                let literal = field
                    .literal(&value.to_value().to_string())
                    .with_context(|| format!("Invalid --pin for {root}.{name}"))?;
                record.insert(column.name.clone(), literal);
            }
            scenario.records.insert(model.table.clone(), vec![record]);
        }
        Ok((
            tables,
            NamedScenario {
                name: format!("{}:{root}", self.source.to_string().to_lowercase()),
                definition: scenario,
            },
        ))
    }
}

impl Field {
    fn literal(&self, value: &str) -> Result<FixtureValue> {
        use FixtureValue::*;
        if let Some(labels) = &self.labels {
            return labels.get(value).cloned().map(Text).with_context(|| {
                format!(
                    "Expected a {} variant: {}",
                    self.kind,
                    labels.keys().cloned().collect::<Vec<_>>().join(", ")
                )
            });
        }
        Ok(match self.kind.as_str() {
            "String" => Text(value.into()),
            "Int" => Integer(value.parse::<i32>()?.into()),
            "BigInt" => Integer(value.parse()?),
            "Boolean" => Boolean(value.parse()?),
            "Float" | "Decimal" => {
                let number = value.parse::<f64>()?;
                ensure!(number.is_finite(), "Expected a finite number");
                Float(number)
            }
            kind => bail!("Use a string, enum, boolean or number for --pin, found {kind}"),
        })
    }
}
