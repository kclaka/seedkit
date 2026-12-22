#[cfg(feature = "database")]
pub mod classify;
#[cfg(feature = "database")]
pub mod client;
pub mod parse;
pub mod prompt;

/// Shorten text for an error message without splitting a UTF-8 character.
pub(crate) fn truncate(s: &str, max: usize) -> &str {
    &s[..s.floor_char_boundary(max)]
}
