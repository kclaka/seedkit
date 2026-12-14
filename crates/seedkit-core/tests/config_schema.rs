//! Compare editor completions with the names Serde actually accepts.

use std::collections::BTreeSet;

use seedkit_core::classify::semantic::SemanticType;
use seedkit_core::config::{
    ColumnConfig, DatabaseConfig, GenerateConfig, GraphConfig, PrismaFixture, SeedKitConfig,
    SourceConfig, SourceKind, TableConfig,
};
use seedkit_core::generate::existing::ExistingParent;
use seedkit_core::generate::locale::Locale;
use seedkit_core::generate::scenario::{Scenario, Scope};
use serde::de::{self, DeserializeOwned, Deserializer, Visitor};
use serde_json::Value;

// Serde passes the complete list of field or variant names before reading
// any values. Capture it here instead of parsing Rust source or error text.
#[derive(Default)]
struct Names(&'static [&'static str]);

impl<'de> Deserializer<'de> for &mut Names {
    type Error = de::value::Error;

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        names: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, Self::Error> {
        self.0 = names;
        Err(de::Error::custom("collected names"))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.deserialize_struct(name, variants, visitor)
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
        panic!("expected a struct or enum")
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map identifier ignored_any
    }
}

fn names<T: DeserializeOwned>() -> BTreeSet<&'static str> {
    let mut names = Names::default();
    let _ = T::deserialize(&mut names);
    names.0.iter().copied().collect()
}

fn keys(section: &Value) -> BTreeSet<&str> {
    section["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

fn choices(field: &Value) -> BTreeSet<&str> {
    field["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect()
}

#[test]
fn editor_completions_match_config() {
    let schema: Value =
        serde_json::from_str(include_str!("../../../docs/seedkit.schema.json")).unwrap();
    let root = &schema["properties"];
    let column = &root["columns"]["additionalProperties"];
    let scenario = &root["scenarios"]["additionalProperties"];
    assert_eq!(keys(&schema), names::<SeedKitConfig>());
    assert_eq!(keys(&root["source"]), names::<SourceConfig>());
    assert_eq!(
        choices(&root["source"]["properties"]["from"]),
        names::<SourceKind>()
    );
    assert_eq!(
        keys(&root["fixtures"]["additionalProperties"]),
        names::<PrismaFixture>()
    );
    assert_eq!(keys(&root["database"]), names::<DatabaseConfig>());
    assert_eq!(keys(&root["generate"]), names::<GenerateConfig>());
    assert_eq!(
        keys(&root["tables"]["additionalProperties"]),
        names::<TableConfig>()
    );
    assert_eq!(keys(&root["graph"]), names::<GraphConfig>());
    assert_eq!(
        keys(&root["existing_parents"]["items"]),
        names::<ExistingParent>()
    );
    assert_eq!(keys(scenario), names::<Scenario>());
    assert_eq!(
        keys(&scenario["properties"]["scope"]["additionalProperties"]),
        names::<Scope>()
    );

    // The parser recognizes this removed key solely to print a migration error.
    let mut fields = names::<ColumnConfig>();
    fields.remove("custom");
    assert_eq!(keys(column), fields);

    let locale = &root["generate"]["properties"]["locale"]["anyOf"][0];
    assert_eq!(choices(locale), Locale::codes().collect());
    assert_eq!(
        choices(&column["properties"]["semantic"]),
        names::<SemanticType>()
    );
}
