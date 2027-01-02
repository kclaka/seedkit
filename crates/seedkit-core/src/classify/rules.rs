use std::sync::LazyLock;

use regex::Regex;

use crate::classify::semantic::{CorrelationGroup, SemanticType};
use crate::generate::random::GeneratorVersion;
use crate::schema::types::{Column, DataType, Table};

/// A pre-compiled classification rule with ready-to-use regex patterns.
struct CompiledRule {
    pattern: Regex,
    type_constraint: Option<&'static [DataType]>,
    table_pattern: Option<Regex>,
    semantic_type: SemanticType,
}

/// Pre-compiled table-context rules — built once on first access.
static COMPILED_TABLE_CONTEXT_RULES: LazyLock<Vec<CompiledRule>> = LazyLock::new(|| {
    TABLE_CONTEXT_RULES
        .iter()
        .map(|r| CompiledRule {
            pattern: Regex::new(r.pattern).unwrap(),
            type_constraint: r.type_constraint,
            table_pattern: r.table_pattern.map(|p| Regex::new(p).unwrap()),
            semantic_type: r.semantic_type,
        })
        .collect()
});

/// Pre-compiled general rules — built once on first access.
static COMPILED_GENERAL_RULES: LazyLock<Vec<CompiledRule>> = LazyLock::new(|| {
    GENERAL_RULES
        .iter()
        .map(|r| CompiledRule {
            pattern: Regex::new(r.pattern).unwrap(),
            type_constraint: r.type_constraint,
            table_pattern: r.table_pattern.map(|p| Regex::new(p).unwrap()),
            semantic_type: r.semantic_type,
        })
        .collect()
});

/// A classification rule: regex pattern + optional type constraint + optional table context.
struct ClassificationRule {
    /// Regex to match against the normalized column name
    pattern: &'static str,
    /// Optional data type constraint (column must have one of these types)
    type_constraint: Option<&'static [DataType]>,
    /// Optional table name pattern (restricts rule to matching tables)
    table_pattern: Option<&'static str>,
    /// The semantic type to assign if matched
    semantic_type: SemanticType,
}

/// Classify a column based on its name, data type, and table context.
pub fn classify_column(
    column_name: &str,
    data_type: &DataType,
    table_name: &str,
    is_auto_increment: bool,
    is_primary_key: bool,
    enum_values: Option<&[String]>,
) -> SemanticType {
    classify(
        GeneratorVersion::default(),
        column_name,
        data_type,
        table_name,
        is_auto_increment,
        is_primary_key,
        enum_values,
    )
}

fn classify(
    version: GeneratorVersion,
    column_name: &str,
    data_type: &DataType,
    table_name: &str,
    is_auto_increment: bool,
    is_primary_key: bool,
    enum_values: Option<&[String]>,
) -> SemanticType {
    // Pre-check: auto-increment PK columns
    if is_auto_increment && is_primary_key {
        return SemanticType::AutoIncrement;
    }

    // Pre-check: serial types as PK
    if is_primary_key && data_type.is_serial() {
        return SemanticType::AutoIncrement;
    }

    // Pre-check: UUID primary key
    if is_primary_key && matches!(data_type, DataType::Uuid) {
        return SemanticType::Uuid;
    }

    // Pre-check: a boolean column can only store flags, whatever its name
    // suggests (`deleted`, `created`).
    if *data_type == DataType::Boolean {
        return SemanticType::BooleanFlag;
    }

    // Pre-check: enum values present
    if let Some(values) = enum_values {
        if !values.is_empty() {
            // Try to classify the enum more specifically
            let specific = classify_enum_by_name(column_name, table_name);
            if specific != SemanticType::Unknown {
                return specific;
            }
            return SemanticType::EnumValue;
        }
    }

    let normalized = normalize_column_name(column_name);

    if version.uses_identifiers_v9() {
        if let Some(semantic) = identifiers_rule(&normalized, data_type)
            .or_else(|| named_range_rule(&normalized, data_type))
        {
            return semantic;
        }
    }

    if version.uses_names_v8() {
        if let Some(semantic) = names_rule(&normalized, data_type, table_name) {
            return semantic;
        }
    }

    if version.uses_semantics_v5() {
        if let Some(semantic) = revised_rule(&normalized, data_type, table_name) {
            return semantic;
        }
    }

    legacy_rule(&normalized, data_type, table_name)
}

fn legacy_rule(normalized: &str, data_type: &DataType, table_name: &str) -> SemanticType {
    // Pass 1: Table-contextual rules (highest priority)
    for rule in COMPILED_TABLE_CONTEXT_RULES.iter() {
        if let Some(table_re) = &rule.table_pattern {
            if !table_re.is_match(table_name) {
                continue;
            }
        }
        if rule.pattern.is_match(normalized) {
            if let Some(types) = rule.type_constraint {
                if !types.contains(data_type) {
                    continue;
                }
            }
            return rule.semantic_type;
        }
    }

    // Pass 2: General name-based rules
    for rule in COMPILED_GENERAL_RULES.iter() {
        if rule.pattern.is_match(normalized) {
            if let Some(types) = rule.type_constraint {
                if !types.contains(data_type) {
                    continue;
                }
            }
            return rule.semantic_type;
        }
    }

    // Pass 3: Type-based fallbacks
    type_based_fallback(data_type)
}

/// Numeric columns whose name says what range they hold. Earlier generators
/// matched only the bare words (`percent`, `weight`) and drew `percent_off`
/// or `weight_kg` from the column type's whole range. identifiers-v9 reads
/// the word wherever a prefix or suffix puts it, and knows a salary.
fn named_range_rule(name: &str, ty: &DataType) -> Option<SemanticType> {
    use SemanticType::*;
    if !ty.is_numeric() {
        return None;
    }
    let part = |word: &str| {
        name == word || name.starts_with(&format!("{word}_")) || name.ends_with(&format!("_{word}"))
    };
    if part("percent") || part("percentage") || part("pct") {
        Some(Percentage)
    } else if part("weight") {
        Some(Weight)
    } else if part("salary") || matches!(name, "income" | "annual_income" | "compensation") {
        Some(Salary)
    } else {
        None
    }
}

/// Whether identifiers-v9 gives the column a range earlier generators did
/// not. Plans without such a column keep a generator older releases replay.
pub(crate) fn named_range_changed(table: &Table, column: &Column) -> Option<SemanticType> {
    let name = normalize_column_name(&column.name);
    let role = named_range_rule(&name, &column.data_type)?;
    let before = classify(
        GeneratorVersion::NamesV8,
        &column.name,
        &column.data_type,
        &table.name,
        column.is_auto_increment,
        false,
        column.enum_values.as_deref(),
    );
    (before != role).then_some(role)
}

/// Names only identifiers-v9 recognizes. Earlier generators gave these text
/// columns a lorem word. A numeric or boolean column keeps its type's values.
fn identifiers_rule(name: &str, ty: &DataType) -> Option<SemanticType> {
    use SemanticType::*;
    if !ty.is_string() {
        return None;
    }
    Some(match name {
        "gender" | "sex" => Gender,
        "ssn" | "social_security_number" | "social_security_no" | "social_security" => Ssn,
        "iban" | "iban_number" | "bank_iban" => Iban,
        // PostgreSQL folds an unquoted creditCardNumber to creditcardnumber.
        "credit_card" | "credit_card_number" | "creditcard" | "creditcard_number"
        | "creditcardnumber" | "cardnumber" | "card_number" | "cc_number" | "cc_num"
        | "card_no" => CreditCardNumber,
        _ => return None,
    })
}

/// Names only names-v8 recognizes: what a catalog table calls its items.
/// Earlier generators gave these a lorem title.
fn names_rule(name: &str, ty: &DataType, table: &str) -> Option<SemanticType> {
    if !ty.is_string() {
        return None;
    }
    let product = match name {
        "product_name" | "product_title" | "item_name" | "item_title" => true,
        "name" | "title" => {
            let table = normalize_column_name(table);
            let entity = table.rsplit('_').next()?;
            matches!(
                entity.strip_suffix('s').unwrap_or(entity),
                "product" | "item" | "good" | "catalog"
            )
        }
        _ => false,
    };
    product.then_some(SemanticType::ProductName)
}

/// A rule can recognize a type without changing the previous classification.
/// In that case older clients can still replay the same plan.
pub(crate) fn classification_changed(table: &Table, column: &Column) -> bool {
    if column
        .enum_values
        .as_ref()
        .is_some_and(|values| !values.is_empty())
        || (column.data_type == DataType::Uuid
            && table
                .primary_key
                .as_ref()
                .is_some_and(|pk| pk.columns.contains(&column.name)))
    {
        return false;
    }
    let name = normalize_column_name(&column.name);
    revised_rule(&name, &column.data_type, &table.name)
        .is_some_and(|current| current != legacy_rule(&name, &column.data_type, &table.name))
}

/// Strongly typed scalars need a valid literal even when their names match
/// a text provider. Keep date and timestamp roles where they are compatible.
fn revised_rule(name: &str, ty: &DataType, table: &str) -> Option<SemanticType> {
    use SemanticType::*;
    Some(match ty {
        DataType::Uuid | DataType::Json | DataType::Jsonb | DataType::Inet | DataType::MacAddr => {
            type_based_fallback(ty)
        }
        DataType::Time => match name {
            "start" | "start_time" | "from_time" | "begin_time" => StartTime,
            "end" | "end_time" | "to_time" | "finish_time" => EndTime,
            _ => TimeOnly,
        },
        DataType::Date => match name {
            "starts_on" | "starts_at" => StartDate,
            "ends_on" | "ends_at" => EndDate,
            _ => match legacy_rule(name, ty, table) {
                role @ (StartDate | EndDate | BirthDate | CreatedAt | UpdatedAt | DeletedAt) => {
                    role
                }
                _ => DateOnly,
            },
        },
        DataType::Timestamp | DataType::TimestampTz => match name {
            "starts_at" | "starts_on" => StartTimestamp,
            "ends_at" | "ends_on" => EndTimestamp,
            _ => match legacy_rule(name, ty, table) {
                role @ (BirthDate | CreatedAt | UpdatedAt | DeletedAt) => role,
                StartDate => StartTimestamp,
                EndDate => EndTimestamp,
                _ => Timestamp,
            },
        },
        DataType::SmallInt | DataType::Integer => match name {
            "enabled"
            | "deleted"
            | "removed"
            | "paid"
            | "email_verified"
            | "phone_verified"
            | "onboarding_complete" => BooleanFlag,
            "position" => SortOrder,
            _ => return None,
        },
        _ if ty.is_string() => return text_rule(name, table),
        _ => return None,
    })
}

/// The prefix is also part of the correlation key. A shipping city belongs
/// with the shipping ZIP, even if a billing address appears on the same row.
fn scoped_field(name: &str) -> Option<(&str, SemanticType)> {
    use SemanticType::*;
    if let Some(prefix) = name
        .strip_suffix("_email_address")
        .or_else(|| name.strip_suffix("_email"))
    {
        return Some((prefix, Email));
    }
    let (prefix, field) = name.split_once('_')?;
    match prefix {
        "billing" | "shipping" | "home" | "work" => {
            if let Some(role) = address_line(field) {
                return Some((prefix, role));
            }
            let role = legacy_rule(field, &DataType::Text, "");
            if role.correlation_group() == Some(CorrelationGroup::Address) {
                return Some((prefix, role));
            }
        }
        "author" | "contact" | "customer" | "client" | "owner" | "manager" | "sender"
        | "recipient" => {}
        _ => return None,
    };
    Some((
        prefix,
        match field {
            "name" | "full_name" => FullName,
            "first_name" => FirstName,
            "last_name" => LastName,
            _ => return None,
        },
    ))
}

pub(crate) fn correlation_scope(name: &str, group: CorrelationGroup) -> Option<String> {
    if !matches!(
        group,
        CorrelationGroup::Address | CorrelationGroup::PersonIdentity
    ) {
        return None;
    }
    scoped_field(&normalize_column_name(name)).map(|(prefix, _)| prefix.to_owned())
}

/// Match the last whole word. For example, user_roles describes roles and
/// the letters "tag" in "stages" have no special meaning.
fn entity_rule(table: &str, name: &str) -> Option<SemanticType> {
    use SemanticType::*;
    let normalized = normalize_column_name(table);
    let word = normalized.rsplit('_').next()?;
    let entity = match word {
        "companies" => "company",
        "cities" => "city",
        "countries" => "country",
        "categories" => "category",
        "business" | "businesses" => "business",
        _ => word.strip_suffix('s').unwrap_or(word),
    };
    if matches!(name, "state" | "status") {
        return match entity {
            "order" => Some(OrderStatus),
            "payment" | "invoice" => Some(PaymentStatus),
            "task" | "ticket" => Some(TaskStatus),
            "job" if name == "state" => Some(Status),
            _ => None,
        };
    }
    let role = match entity {
        "user" | "people" | "person" | "member" | "employee" | "staff" | "contact" | "customer"
        | "account" | "profile" | "client" | "author" | "student" | "manager" => {
            if name == "title" {
                JobTitle
            } else {
                FullName
            }
        }
        "city" => City,
        "country" => Country,
        "file" | "attachment" => FileName,
        "project" => ProjectName,
        "team" | "group" => TeamName,
        "workspace" => WorkspaceName,
        "event" => EventName,
        "plan" => PlanName,
        "task" | "ticket" => TaskTitle,
        _ if name == "title" => Title,
        "company" | "business" | "org" | "organization" | "organisation" | "brand" | "vendor"
        | "supplier" => CompanyName,
        "product" | "item" | "good" | "catalog" | "category" | "tag" => Title,
        "role" => Role,
        "department" => Department,
        _ if name == "display_name" => return None,
        _ => Unknown,
    };
    (role != legacy_rule(name, &DataType::Text, table)).then_some(role)
}

fn address_line(field: &str) -> Option<SemanticType> {
    match field {
        "line1" | "line_1" | "street_address_1" | "street_address1" => {
            Some(SemanticType::StreetAddress)
        }
        "line2" | "line_2" | "street_address_2" | "street_address2" | "address2" | "address_2"
        | "address_line2" | "address_line_2" => Some(SemanticType::AddressLine2),
        _ => None,
    }
}

fn text_rule(name: &str, table: &str) -> Option<SemanticType> {
    use SemanticType::*;
    if let Some((_, semantic)) = scoped_field(name) {
        return Some(semantic);
    }
    Some(match name {
        "name" | "display_name" | "title" | "state" | "status" => return entity_rule(table, name),
        "project_name" => ProjectName,
        "team_name" => TeamName,
        "workspace_name" => WorkspaceName,
        "event_name" => EventName,
        "plan_name" => PlanName,
        "task_name" | "task_title" => TaskTitle,
        "order_status" => OrderStatus,
        "payment_status" => PaymentStatus,
        "task_status" => TaskStatus,
        "start_time" | "begin_time" | "from_time" => StartTime,
        "end_time" | "finish_time" | "to_time" => EndTime,
        "start_at" | "starts_at" | "begin_at" => StartTimestamp,
        "end_at" | "ends_at" | "finish_at" | "expires_at" => EndTimestamp,
        "starts_on" | "start_on" => StartDate,
        "ends_on" | "end_on" => EndDate,
        "date" | "deadline" | "due_on" | "shipped_on" | "published_on" => DateOnly,
        "time" | "event_time" | "opening_time" | "closing_time" => TimeOnly,
        "timestamp" | "datetime" | "last_login" | "scheduled_for" => Timestamp,
        "uuid" => Uuid,
        "mobile_number" => Phone,
        "middle_name" => MiddleName,
        "line1" | "line_1" | "line2" | "line_2" => {
            if !matches!(
                normalize_column_name(table).rsplit('_').next(),
                Some("contact" | "contacts" | "address" | "addresses")
            ) {
                return None;
            }
            return address_line(name);
        }
        "signed_up_at" | "signed_in_at" | "logged_in_at" => Timestamp,
        "logo_url" | "banner_url" | "cover_url" | "cover_image_url" => ImageUrl,
        "original_filename" => FileName,
        "html" | "html_content" | "body_html" => HtmlContent,
        "markdown" | "markdown_content" => MarkdownContent,
        _ if name.ends_with("_date") => {
            return (legacy_rule(name, &DataType::Text, table) == Unknown).then_some(DateOnly)
        }
        "due_at" | "last_login_at" | "last_seen_at" | "last_active_at" | "last_sign_in_at"
        | "last_access_at" | "sent_at" | "paid_at" | "event_at" | "deadline_at" | "last_run_at"
        | "run_at" => Timestamp,
        _ if name.ends_with("ed_at") => {
            return (legacy_rule(name, &DataType::Text, table) == Unknown).then_some(Timestamp)
        }
        _ if name.ends_with("_uuid") => Uuid,
        _ if name.ends_with("_status") => Status,
        _ if name.ends_with("_ip") => IpAddress,
        _ if name.ends_with("_phone") || name.ends_with("_phone_number") => Phone,
        _ if name.ends_with("_url") => {
            return (legacy_rule(name, &DataType::Text, table) == Unknown).then_some(Url)
        }
        _ => return address_line(name),
    })
}

/// Normalize a column name for pattern matching:
/// - CamelCase to snake_case (e.g., firstName → first_name)
/// - lowercase (Unicode-safe)
/// - replace hyphens with underscores
///
/// Uses explicit previous-character tracking instead of byte indexing
/// to avoid UTF-8 multi-byte footguns with non-ASCII column names.
fn normalize_column_name(name: &str) -> String {
    let mut result = String::with_capacity(name.len() + 4);
    let mut prev_char: Option<char> = None;

    for ch in name.chars() {
        if ch.is_uppercase() {
            if let Some(p) = prev_char {
                if p.is_lowercase() {
                    result.push('_');
                }
            }
        }
        // ch.to_lowercase() can yield multiple chars for some Unicode (e.g., Turkish İ).
        for lower_ch in ch.to_lowercase() {
            result.push(lower_ch);
        }
        prev_char = Some(ch);
    }
    result.replace('-', "_")
}

/// Try to classify an enum column more specifically by its name.
fn classify_enum_by_name(column_name: &str, _table_name: &str) -> SemanticType {
    let n = normalize_column_name(column_name);
    if n.contains("status") || n.contains("state") {
        SemanticType::Status
    } else if n.contains("role") {
        SemanticType::Role
    } else if n.contains("priority") {
        SemanticType::Priority
    } else if n.contains("category") || n.contains("type") {
        SemanticType::Category
    } else {
        SemanticType::Unknown
    }
}

/// Fallback classification based purely on data type.
fn type_based_fallback(data_type: &DataType) -> SemanticType {
    match data_type {
        DataType::Uuid => SemanticType::Uuid,
        DataType::Boolean => SemanticType::BooleanFlag,
        DataType::Json | DataType::Jsonb => SemanticType::JsonData,
        DataType::Timestamp | DataType::TimestampTz => SemanticType::Timestamp,
        DataType::Date => SemanticType::DateOnly,
        DataType::Time => SemanticType::TimeOnly,
        DataType::Inet => SemanticType::IpAddress,
        DataType::MacAddr => SemanticType::MacAddress,
        _ => SemanticType::Unknown,
    }
}

// === Table-context rules (higher priority, table-specific) ===

static TABLE_CONTEXT_RULES: &[ClassificationRule] = &[
    // "name" in users/people tables → FullName
    ClassificationRule {
        pattern: r"^name$",
        type_constraint: None,
        table_pattern: Some(
            r"(?i)(users?|people|persons?|members?|employees?|staff|contacts?|customers?|accounts?|profiles?)",
        ),
        semantic_type: SemanticType::FullName,
    },
    // "name" in companies/organizations → CompanyName
    ClassificationRule {
        pattern: r"^name$",
        type_constraint: None,
        table_pattern: Some(
            r"(?i)(companies|organizations?|businesses|vendors?|suppliers?|brands?)",
        ),
        semantic_type: SemanticType::CompanyName,
    },
    // "name" in products/items → Title
    ClassificationRule {
        pattern: r"^name$",
        type_constraint: None,
        table_pattern: Some(r"(?i)(products?|items?|goods|catalog|categories|tags?)"),
        semantic_type: SemanticType::Title,
    },
    // "title" in users → JobTitle
    ClassificationRule {
        pattern: r"^title$",
        type_constraint: None,
        table_pattern: Some(r"(?i)(users?|people|persons?|members?|employees?|staff)"),
        semantic_type: SemanticType::JobTitle,
    },
];

/// Integer column types — used as type_constraint for Age, SortOrder, etc.
static INTEGER_TYPES: &[DataType] = &[
    DataType::SmallInt,
    DataType::Integer,
    DataType::BigInt,
    DataType::Serial,
    DataType::BigSerial,
];

/// Types that store flags: MySQL BOOLEAN is TINYINT(1), and SQLite schemas
/// often declare flags as INTEGER.
static FLAG_TYPES: &[DataType] = &[DataType::Boolean, DataType::SmallInt, DataType::Integer];

/// Numeric column types (integers + floats) — used for Quantity, Rating, Weight, etc.
static NUMERIC_TYPES: &[DataType] = &[
    DataType::SmallInt,
    DataType::Integer,
    DataType::BigInt,
    DataType::Float,
    DataType::Double,
    DataType::Numeric,
    DataType::Serial,
    DataType::BigSerial,
    DataType::Money,
];

// === General name-based rules ===

static GENERAL_RULES: &[ClassificationRule] = &[
    // === Identity ===
    ClassificationRule {
        pattern: r"^(first_?name|given_?name|fname)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::FirstName,
    },
    ClassificationRule {
        pattern: r"^(last_?name|family_?name|surname|lname)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::LastName,
    },
    ClassificationRule {
        pattern: r"^(full_?name|display_?name|real_?name)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::FullName,
    },
    ClassificationRule {
        pattern: r"^(user_?name|login|handle|screen_?name|nick_?name)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Username,
    },
    // === Contact ===
    ClassificationRule {
        pattern: r"^e?_?mail(_?(address|addr))?$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Email,
    },
    ClassificationRule {
        pattern: r"^(phone(_?(number|num))?|telephone|mobile|cell(_?phone)?|fax)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Phone,
    },
    ClassificationRule {
        pattern: r"^(phone_?country_?code|dial_?code|calling_?code)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::PhoneCountryCode,
    },
    // === Address ===
    ClassificationRule {
        pattern: r"^(street(_?(address|addr|line))?|address(_?line)?_?[12]?|addr)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::StreetAddress,
    },
    ClassificationRule {
        pattern: r"^(city|town|municipality)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::City,
    },
    ClassificationRule {
        pattern: r"^(state|province|region|prefecture)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::State,
    },
    ClassificationRule {
        pattern: r"^(zip(_?code)?|postal_?code|post_?code)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ZipCode,
    },
    ClassificationRule {
        pattern: r"^(country)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Country,
    },
    ClassificationRule {
        pattern: r"^(country_?code|country_?iso|iso_?country)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::CountryCode,
    },
    ClassificationRule {
        pattern: r"^(lat(itude)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Latitude,
    },
    ClassificationRule {
        pattern: r"^(lng|lon(gitude)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Longitude,
    },
    // === Company ===
    ClassificationRule {
        pattern: r"^(company(_?name)?|organization(_?name)?|org(_?name)?|employer)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::CompanyName,
    },
    ClassificationRule {
        pattern: r"^(job_?title|position|occupation|role_?title)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::JobTitle,
    },
    ClassificationRule {
        pattern: r"^(department|dept|division|team)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Department,
    },
    ClassificationRule {
        pattern: r"^(industry|sector)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Industry,
    },
    // === Internet ===
    ClassificationRule {
        pattern: r"^(url|link|href|website|web_?url|homepage)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Url,
    },
    ClassificationRule {
        pattern: r"^(domain(_?name)?|host(_?name)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::DomainName,
    },
    ClassificationRule {
        pattern: r"^(ip(_?address)?|ip_?addr|remote_?addr)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::IpAddress,
    },
    ClassificationRule {
        pattern: r"^(mac(_?address)?|mac_?addr|hw_?addr)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::MacAddress,
    },
    ClassificationRule {
        pattern: r"^(user_?agent|ua)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::UserAgent,
    },
    ClassificationRule {
        pattern: r"^slug$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Slug,
    },
    // === Content ===
    ClassificationRule {
        pattern: r"^(title|subject|heading|headline)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Title,
    },
    ClassificationRule {
        pattern: r"^(description|desc|summary|excerpt|blurb|abstract|overview)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Description,
    },
    ClassificationRule {
        pattern: r"^(bio(graphy)?|about(_?me)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Bio,
    },
    ClassificationRule {
        pattern: r"^(body|content|text|message|comment|note|notes|remarks?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Paragraph,
    },
    // === Media ===
    ClassificationRule {
        pattern: r"^(image(_?url)?|img(_?url)?|photo(_?url)?|picture(_?url)?|cover(_?image)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ImageUrl,
    },
    ClassificationRule {
        pattern: r"^(avatar(_?url)?|profile(_?(image|photo|pic|picture))?(_?url)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::AvatarUrl,
    },
    ClassificationRule {
        pattern: r"^(thumbnail(_?url)?|thumb(_?url)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ThumbnailUrl,
    },
    ClassificationRule {
        pattern: r"^(file(_?url)?|attachment(_?url)?|download(_?url)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::FileUrl,
    },
    ClassificationRule {
        pattern: r"^(file_?name|filename|original_?name)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::FileName,
    },
    ClassificationRule {
        pattern: r"^(mime_?type|content_?type|media_?type)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::MimeType,
    },
    ClassificationRule {
        pattern: r"^(file_?size|size_?bytes|content_?length)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::FileSize,
    },
    // === Financial ===
    ClassificationRule {
        pattern: r"^(price|cost|amount|total|subtotal|sub_?total|unit_?price|sale_?price|list_?price|retail_?price|msrp)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Price,
    },
    ClassificationRule {
        pattern: r"^(currency)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Currency,
    },
    ClassificationRule {
        pattern: r"^(currency_?code|currency_?iso)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::CurrencyCode,
    },
    ClassificationRule {
        pattern: r"^(percentage|percent|pct|ratio|rate)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Percentage,
    },
    // === Temporal ===
    ClassificationRule {
        pattern: r"^(created_?(at|on|date|time|timestamp)?|date_?created|insert(ed)?_?(at|on))$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::CreatedAt,
    },
    ClassificationRule {
        pattern: r"^(updated_?(at|on|date|time|timestamp)?|modified_?(at|on|date)?|date_?updated|changed_?(at|on)|last_?modified)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::UpdatedAt,
    },
    ClassificationRule {
        pattern: r"^(deleted_?(at|on|date|time|timestamp)?|removed_?(at|on))$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::DeletedAt,
    },
    ClassificationRule {
        pattern: r"^(start_?(date|time|at)?|begin_?(date|time|at)?|from_?(date|time)|valid_?from)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::StartDate,
    },
    ClassificationRule {
        pattern: r"^(end_?(date|time|at)?|finish_?(date|time|at)?|to_?(date|time)|valid_?(to|until)|expires?_?(at|on|date)?|expir(y|ation)(_?date)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::EndDate,
    },
    ClassificationRule {
        pattern: r"^(birth_?(date|day)?|date_?of_?birth|dob|birthday)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::BirthDate,
    },
    // === Auth/Security ===
    ClassificationRule {
        pattern: r"^(password(_?hash)?|hashed_?password|encrypted_?password|password_?digest|passwd)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::PasswordHash,
    },
    ClassificationRule {
        pattern: r"^(token|access_?token|refresh_?token|auth_?token|session_?token|verification_?token|confirmation_?token|reset_?token)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Token,
    },
    ClassificationRule {
        pattern: r"^(api_?key|app_?key|client_?key|public_?key)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ApiKey,
    },
    ClassificationRule {
        pattern: r"^(secret(_?key)?|client_?secret|private_?key|signing_?key)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::SecretKey,
    },
    // === Identifiers ===
    ClassificationRule {
        pattern: r"^(external_?id|ext_?id|remote_?id|ref(_?id)?|reference(_?id)?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ExternalId,
    },
    ClassificationRule {
        pattern: r"^(sku|product_?code|item_?code|part_?number)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Sku,
    },
    ClassificationRule {
        pattern: r"^(order_?(number|num|no|code|ref))$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::OrderNumber,
    },
    ClassificationRule {
        pattern: r"^(invoice_?(number|num|no|code|ref))$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::InvoiceNumber,
    },
    ClassificationRule {
        pattern: r"^(tracking_?(number|num|no|code|id))$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::TrackingNumber,
    },
    // === Status/Enum ===
    ClassificationRule {
        pattern: r"^(status|state)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Status,
    },
    ClassificationRule {
        pattern: r"^(role|user_?role|account_?type)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Role,
    },
    ClassificationRule {
        pattern: r"^(priority|urgency|severity)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Priority,
    },
    ClassificationRule {
        pattern: r"^(category|type|kind|group|class)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Category,
    },
    ClassificationRule {
        pattern: r"^(tags?|labels?)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Tag,
    },
    // A predicate prefix (`is_paid`, `has_children`) or a bare flag word
    // (`active`, `verified`). A flag word followed by more text names some
    // other value: `archived_at`, `primary_email`, `test_score`.
    // BOOLEAN columns are flags regardless of name (see `classify_column`).
    ClassificationRule {
        pattern: r"^((is|has|can|should|was|allow(s|ed)?|enable[ds]?)_.+|active|verified|visible|published|featured|archived|locked|blocked|banned|suspended|approved|confirmed|completed|deleted|removed|disabled|hidden|draft|public|private|internal|admin|default|required|optional|primary|secondary|premium|free|trial|test|demo|sample|temp(orary)?)$",
        type_constraint: Some(FLAG_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::BooleanFlag,
    },
    // === Numeric ===
    // These rules require numeric column types to prevent type mismatches
    // (e.g., generating i64 for a VARCHAR column named "age").
    ClassificationRule {
        pattern: r"^(quantity|qty|count|num|number_?of|total_?count)$",
        type_constraint: Some(NUMERIC_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Quantity,
    },
    ClassificationRule {
        pattern: r"^(rating|stars|score|grade|rank)$",
        type_constraint: Some(NUMERIC_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Rating,
    },
    ClassificationRule {
        pattern: r"^(weight|mass)$",
        type_constraint: Some(NUMERIC_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Weight,
    },
    ClassificationRule {
        pattern: r"^(height|length|width|depth|size)$",
        type_constraint: Some(NUMERIC_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Height,
    },
    ClassificationRule {
        pattern: r"^(age)$",
        type_constraint: Some(INTEGER_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Age,
    },
    ClassificationRule {
        pattern: r"^(duration|elapsed|time_?spent|response_?time|load_?time)$",
        type_constraint: Some(NUMERIC_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::Duration,
    },
    ClassificationRule {
        pattern: r"^(sort_?order|position|display_?order|rank|seq(uence)?|ordinal|index|weight)$",
        type_constraint: Some(INTEGER_TYPES),
        table_pattern: None,
        semantic_type: SemanticType::SortOrder,
    },
    // === Data ===
    ClassificationRule {
        pattern: r"^(color|colour)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Color,
    },
    ClassificationRule {
        pattern: r"^(hex_?color|color_?hex|color_?code)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::HexColor,
    },
    ClassificationRule {
        pattern: r"^(locale|lang(uage)?(_?code)?|i18n)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Locale,
    },
    ClassificationRule {
        pattern: r"^(time_?zone|tz|timezone)$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::Timezone,
    },
    // === Catch-all: _id suffix ===
    // Must be LAST in the list. Columns ending in _id that didn't match any
    // specific rule above are treated as external/foreign identifiers rather
    // than falling through to Unknown (which would generate random words).
    ClassificationRule {
        pattern: r"_id$",
        type_constraint: None,
        table_pattern: None,
        semantic_type: SemanticType::ExternalId,
    },
];

/// Classify all columns in a schema and return a map of (table_name, column_name) -> SemanticType.
pub fn classify_schema(
    schema: &crate::schema::types::DatabaseSchema,
) -> std::collections::BTreeMap<(String, String), SemanticType> {
    classify_schema_for_version(schema, GeneratorVersion::default())
}

/// Resolve the rules before AI overrides and correlation groups are applied.
pub fn classify_schema_for_version(
    schema: &crate::schema::types::DatabaseSchema,
    version: GeneratorVersion,
) -> std::collections::BTreeMap<(String, String), SemanticType> {
    let mut result = std::collections::BTreeMap::new();

    for (table_name, table) in &schema.tables {
        let pk_columns: Vec<&str> = table
            .primary_key
            .as_ref()
            .map(|pk| pk.columns.iter().map(|s| s.as_str()).collect())
            .unwrap_or_default();

        for (col_name, column) in &table.columns {
            let is_pk = pk_columns.contains(&col_name.as_str());
            let semantic_type = classify(
                version,
                col_name,
                &column.data_type,
                table_name,
                column.is_auto_increment,
                is_pk,
                column.enum_values.as_deref(),
            );

            result.insert((table_name.clone(), col_name.clone()), semantic_type);
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_email() {
        let st = classify_column("email", &DataType::VarChar, "users", false, false, None);
        assert_eq!(st, SemanticType::Email);
    }

    #[test]
    fn test_classify_email_address() {
        let st = classify_column(
            "email_address",
            &DataType::VarChar,
            "users",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::Email);
    }

    #[test]
    fn test_classify_first_name() {
        let st = classify_column(
            "first_name",
            &DataType::VarChar,
            "users",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::FirstName);
    }

    #[test]
    fn test_classify_created_at() {
        let st = classify_column(
            "created_at",
            &DataType::TimestampTz,
            "users",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::CreatedAt);
    }

    #[test]
    fn test_classify_auto_increment_pk() {
        let st = classify_column("id", &DataType::Serial, "users", true, true, None);
        assert_eq!(st, SemanticType::AutoIncrement);
    }

    #[test]
    fn test_classify_uuid_pk() {
        let st = classify_column("id", &DataType::Uuid, "users", false, true, None);
        assert_eq!(st, SemanticType::Uuid);
    }

    #[test]
    fn test_context_name_in_users() {
        let st = classify_column("name", &DataType::VarChar, "users", false, false, None);
        assert_eq!(st, SemanticType::FullName);
    }

    #[test]
    fn test_context_name_in_companies() {
        let st = classify_column("name", &DataType::VarChar, "companies", false, false, None);
        assert_eq!(st, SemanticType::CompanyName);
    }

    #[test]
    fn test_context_name_in_products() {
        let product = |version, column: &str, table: &str| {
            super::classify(
                version,
                column,
                &DataType::VarChar,
                table,
                false,
                false,
                None,
            )
        };
        let newest = GeneratorVersion::default();
        for (column, table) in [
            ("name", "products"),
            ("title", "items"),
            ("name", "store_products"),
            ("product_name", "order_lines"),
            ("itemName", "cart"),
        ] {
            assert_eq!(
                product(newest, column, table),
                SemanticType::ProductName,
                "{table}.{column}"
            );
        }
        // Released generators keep the title they gave these columns.
        assert_eq!(
            product(GeneratorVersion::ChecksV7, "name", "products"),
            SemanticType::Title
        );
        // Other tables keep their own meaning of a name, and a product's
        // other columns are not names.
        assert_eq!(product(newest, "name", "users"), SemanticType::FullName);
        assert_eq!(product(newest, "name", "categories"), SemanticType::Title);
        assert_ne!(
            product(newest, "sku", "products"),
            SemanticType::ProductName
        );
        assert_ne!(
            super::classify(
                newest,
                "name",
                &DataType::Integer,
                "products",
                false,
                false,
                None
            ),
            SemanticType::ProductName
        );
    }

    #[test]
    fn test_classify_password_hash() {
        let st = classify_column(
            "password_hash",
            &DataType::VarChar,
            "users",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::PasswordHash);
    }

    #[test]
    fn test_classify_price() {
        let st = classify_column("price", &DataType::Numeric, "products", false, false, None);
        assert_eq!(st, SemanticType::Price);
    }

    #[test]
    fn test_classify_boolean_flag() {
        let st = classify_column("is_active", &DataType::Boolean, "users", false, false, None);
        assert_eq!(st, SemanticType::BooleanFlag);
    }

    fn classify(name: &str, data_type: DataType) -> SemanticType {
        classify_column(name, &data_type, "accounts", false, false, None)
    }

    #[test]
    fn boolean_columns_are_flags_whatever_their_name() {
        for name in ["deleted", "created", "removed_on", "email", "status"] {
            assert_eq!(
                classify(name, DataType::Boolean),
                SemanticType::BooleanFlag,
                "{name}"
            );
        }
    }

    #[test]
    fn flag_words_on_other_types_fall_through_to_their_own_rules() {
        let cases = [
            ("archived_at", DataType::Timestamp, SemanticType::Timestamp),
            (
                "completed_at",
                DataType::TimestampTz,
                SemanticType::Timestamp,
            ),
            ("active_since", DataType::Date, SemanticType::DateOnly),
            ("is_active", DataType::VarChar, SemanticType::Unknown),
        ];
        for (name, data_type, expected) in cases {
            assert_eq!(classify(name, data_type), expected, "{name}");
        }
        for (name, data_type) in [
            ("primary_email", DataType::VarChar),
            ("default_currency", DataType::Char),
            ("sample_rate", DataType::Float),
            ("test_score", DataType::Integer),
            ("trial_days", DataType::Integer),
        ] {
            assert_ne!(
                classify(name, data_type),
                SemanticType::BooleanFlag,
                "{name}"
            );
        }
    }

    #[test]
    fn flag_names_on_integer_columns_stay_flags() {
        // MySQL BOOLEAN is TINYINT(1); SQLite apps often declare INTEGER flags.
        for (name, data_type) in [
            ("is_active", DataType::SmallInt),
            ("verified", DataType::Integer),
            ("has_children", DataType::Integer),
            ("allow_comments", DataType::SmallInt),
        ] {
            assert_eq!(
                classify(name, data_type),
                SemanticType::BooleanFlag,
                "{name}"
            );
        }
    }

    #[test]
    fn test_classify_jsonb_fallback() {
        let st = classify_column("metadata", &DataType::Jsonb, "users", false, false, None);
        assert_eq!(st, SemanticType::JsonData);
    }

    #[test]
    fn test_classify_zip_code() {
        let st = classify_column(
            "zip_code",
            &DataType::VarChar,
            "addresses",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::ZipCode);
    }

    // --- Red/Green TDD tests for new fixes ---

    #[test]
    fn test_camel_case_first_name() {
        // Prisma-style CamelCase column names must be normalized
        let st = classify_column("firstName", &DataType::VarChar, "users", false, false, None);
        assert_eq!(st, SemanticType::FirstName);
    }

    #[test]
    fn test_camel_case_created_at() {
        let st = classify_column(
            "createdAt",
            &DataType::TimestampTz,
            "users",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::CreatedAt);
    }

    #[test]
    fn test_age_on_varchar_should_not_match() {
        // Age matched on a VARCHAR column should NOT classify as Age
        // (Age generates i64, which breaks VARCHAR columns)
        let st = classify_column("age", &DataType::VarChar, "users", false, false, None);
        assert_ne!(st, SemanticType::Age);
    }

    #[test]
    fn test_age_on_integer_should_match() {
        let st = classify_column("age", &DataType::Integer, "users", false, false, None);
        assert_eq!(st, SemanticType::Age);
    }

    #[test]
    fn test_quantity_on_varchar_should_not_match() {
        let st = classify_column("quantity", &DataType::VarChar, "orders", false, false, None);
        assert_ne!(st, SemanticType::Quantity);
    }

    #[test]
    fn test_unmapped_id_suffix_catches_external_id() {
        // organization_id (not a FK) should fall back to ExternalId, not Unknown
        let st = classify_column(
            "organization_id",
            &DataType::Integer,
            "projects",
            false,
            false,
            None,
        );
        assert_eq!(st, SemanticType::ExternalId);
    }

    #[test]
    fn uuid_type_takes_precedence_over_id_suffix() {
        let st = classify_column("tenant_id", &DataType::Uuid, "invoices", false, false, None);
        assert_eq!(st, SemanticType::Uuid);
    }

    #[test]
    fn text_aliases_keep_existing_specific_rules() {
        use SemanticType::*;
        for (table, name, expected) in [
            ("tasks", "dueDate", DateOnly),
            ("invoices", "invoice_date", DateOnly),
            ("users", "last_login_at", Timestamp),
            ("users", "email_verified_at", Timestamp),
            ("users", "created_at", CreatedAt),
            ("users", "birth_date", BirthDate),
            ("users", "primary_email", Email),
            ("posts", "author_email", Email),
            ("contacts", "mobile_number", Phone),
            ("contacts", "contact_phone", Phone),
            ("sessions", "client_ip", IpAddress),
            ("tasks", "webhook_url", Url),
            ("teams", "logo_url", ImageUrl),
            ("users", "avatar_url", AvatarUrl),
            ("company", "name", CompanyName),
            ("companies", "name", CompanyName),
            ("category", "name", Title),
            ("stages", "name", Unknown),
            ("users", "uuid", Uuid),
            ("users", "user_uuid", Uuid),
            ("orders", "shipping_address", StreetAddress),
            ("orders", "billing_zip", ZipCode),
            ("orders", "shipping_state", State),
            ("addresses", "state", State),
            ("users", "look_at", Unknown),
            ("users", "middleName", MiddleName),
            ("Addresses", "line1", StreetAddress),
            ("user_addresses", "line2", AddressLine2),
            ("invoices", "line2", Unknown),
            ("orders", "billing_address_line_2", AddressLine2),
            ("users", "enabled", Unknown),
        ] {
            assert_eq!(
                classify_column(name, &DataType::Text, table, false, false, None),
                expected,
                "{table}.{name}"
            );
        }
    }

    #[test]
    fn test_normalize_camel_case() {
        assert_eq!(normalize_column_name("firstName"), "first_name");
        assert_eq!(normalize_column_name("createdAt"), "created_at");
        assert_eq!(normalize_column_name("emailAddress"), "email_address");
        assert_eq!(normalize_column_name("HTMLParser"), "htmlparser"); // consecutive caps stay lowercase
        assert_eq!(normalize_column_name("already_snake"), "already_snake");
    }
}
