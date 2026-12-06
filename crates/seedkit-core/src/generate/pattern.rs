//! # Text Patterns
//!
//! `pattern = "INV-{row:06}"` or `pattern = "??-####"` in `seedkit.toml`.
//! `#` is a random digit, `?` a random uppercase letter, `{row}` the 1-based
//! row number and `{row:N}` the same zero-padded to N digits. A backslash
//! makes the next character literal.

use rand::Rng;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Literal(char),
    Digit,
    Letter,
    Row { width: usize },
}

/// A parsed `pattern`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern(Vec<Token>);

impl Pattern {
    pub fn parse(source: &str) -> Result<Self, String> {
        if source.is_empty() {
            return Err("pattern is empty".into());
        }
        let mut tokens = Vec::new();
        let mut chars = source.chars();
        while let Some(c) = chars.next() {
            tokens.push(match c {
                '#' => Token::Digit,
                '?' => Token::Letter,
                '\\' => Token::Literal(
                    chars
                        .next()
                        .ok_or("pattern ends with a backslash; use \\\\ for a literal one")?,
                ),
                '{' => {
                    let mut placeholder = String::new();
                    loop {
                        match chars.next() {
                            Some('}') => break,
                            Some(c) => placeholder.push(c),
                            None => return Err("pattern has an unclosed `{`".into()),
                        }
                    }
                    let width = match placeholder.split_once(':') {
                        None if placeholder == "row" => 0,
                        Some(("row", digits)) => digits
                            .parse()
                            .map_err(|_| format!("`{{{placeholder}}}` needs a number after `:`"))?,
                        _ => {
                            return Err(format!(
                                "unknown placeholder `{{{placeholder}}}`; use {{row}} or {{row:N}}"
                            ))
                        }
                    };
                    Token::Row { width }
                }
                other => Token::Literal(other),
            });
        }
        Ok(Self(tokens))
    }

    /// The value for a 0-based row.
    pub fn sample(&self, rng: &mut impl Rng, row_index: usize) -> String {
        let mut out = String::new();
        for token in &self.0 {
            match token {
                Token::Literal(c) => out.push(*c),
                Token::Digit => out.push(char::from(b'0' + rng.random_range(0..10u8))),
                Token::Letter => out.push(char::from(b'A' + rng.random_range(0..26u8))),
                Token::Row { width } => out.push_str(&format!("{:0width$}", row_index + 1)),
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, SeedableRng};

    #[test]
    fn placeholders_and_escapes() {
        let mut rng = StdRng::seed_from_u64(1);
        let pattern = Pattern::parse(r"INV-{row:06}/??-## \#\?\{").unwrap();
        let value = pattern.sample(&mut rng, 41);
        let re = regex::Regex::new(r"^INV-000042/[A-Z]{2}-\d{2} #\?\{$").unwrap();
        assert!(re.is_match(&value), "{value}");
        assert_eq!(Pattern::parse("{row}").unwrap().sample(&mut rng, 0), "1");
    }

    #[test]
    fn malformed_patterns_explain_the_problem() {
        for (source, message) in [
            ("", "empty"),
            ("A-{row", "unclosed"),
            ("{id}", "unknown placeholder `{id}`"),
            ("{row:x}", "needs a number"),
            ("abc\\", "backslash"),
        ] {
            let err = Pattern::parse(source).unwrap_err();
            assert!(err.contains(message), "{source:?}: {err}");
        }
    }
}
