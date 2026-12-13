use std::collections::{BTreeMap, HashMap};

use crate::classify::rules::correlation_scope;
use crate::classify::semantic::{CorrelationGroup, SemanticType};

/// A detected group of columns that should be generated together.
#[derive(Debug, Clone)]
pub struct DetectedCorrelation {
    pub group: CorrelationGroup,
    pub table_name: String,
    pub columns: Vec<(String, SemanticType)>,
}

type GroupedColumns = BTreeMap<(CorrelationGroup, Option<String>), Vec<(String, SemanticType)>>;

/// Resolve email prefixes after all the names are known, independently of
/// column order. Standalone emails still have independent field streams.
pub(crate) fn group_columns<'a>(
    columns: impl Iterator<Item = (&'a String, SemanticType)>,
    scoped: bool,
) -> GroupedColumns {
    let mut groups = GroupedColumns::new();
    let mut emails = Vec::new();
    for (name, semantic) in columns {
        let Some(group) = semantic.correlation_group() else {
            continue;
        };
        let scope = if scoped {
            correlation_scope(name, group)
        } else {
            None
        };
        if semantic == SemanticType::Email && scope.is_some() {
            emails.push((name, scope));
        } else {
            groups
                .entry((group, scope))
                .or_default()
                .push((name.clone(), semantic));
        }
    }
    for (name, scope) in emails {
        let identity = CorrelationGroup::PersonIdentity;
        let key = (identity, scope);
        let target = if groups.contains_key(&key) {
            key
        } else {
            (identity, None)
        };
        if let Some(person) = groups.get_mut(&target) {
            if person.iter().any(|(_, st)| {
                matches!(
                    st,
                    SemanticType::FullName | SemanticType::FirstName | SemanticType::LastName
                )
            }) {
                person.push((name.clone(), SemanticType::Email));
            }
        }
    }
    groups.retain(|_, columns| columns.len() >= 2);
    groups
}

/// Detect correlation groups within a schema's classified columns.
pub fn detect_correlations(
    classifications: &HashMap<(String, String), SemanticType>,
) -> Vec<DetectedCorrelation> {
    let mut tables = BTreeMap::new();
    for ((table, name), st) in classifications {
        tables
            .entry(table)
            .or_insert_with(Vec::new)
            .push((name, *st));
    }
    let mut result = Vec::new();
    for (table, fields) in tables {
        for ((group, _), columns) in group_columns(fields.into_iter(), true) {
            result.push(DetectedCorrelation {
                group,
                table_name: table.clone(),
                columns,
            });
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detect_address_correlation() {
        let mut classifications = HashMap::new();
        classifications.insert(
            ("users".to_string(), "street".to_string()),
            SemanticType::StreetAddress,
        );
        classifications.insert(
            ("users".to_string(), "city".to_string()),
            SemanticType::City,
        );
        classifications.insert(
            ("users".to_string(), "state".to_string()),
            SemanticType::State,
        );
        classifications.insert(
            ("users".to_string(), "zip".to_string()),
            SemanticType::ZipCode,
        );

        let correlations = detect_correlations(&classifications);

        assert_eq!(correlations.len(), 1);
        assert_eq!(correlations[0].group, CorrelationGroup::Address);
        assert_eq!(correlations[0].columns.len(), 4);
    }

    #[test]
    fn test_detect_person_identity() {
        let mut classifications = HashMap::new();
        classifications.insert(
            ("users".to_string(), "first_name".to_string()),
            SemanticType::FirstName,
        );
        classifications.insert(
            ("users".to_string(), "last_name".to_string()),
            SemanticType::LastName,
        );
        classifications.insert(
            ("users".to_string(), "email".to_string()),
            SemanticType::Email,
        );

        let correlations = detect_correlations(&classifications);

        assert_eq!(correlations.len(), 1);
        assert_eq!(correlations[0].group, CorrelationGroup::PersonIdentity);
    }

    #[test]
    fn test_single_column_not_correlated() {
        let mut classifications = HashMap::new();
        classifications.insert(
            ("users".to_string(), "city".to_string()),
            SemanticType::City,
        );

        let correlations = detect_correlations(&classifications);
        assert!(correlations.is_empty());
    }
}
