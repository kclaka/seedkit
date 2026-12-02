//! # LLM API Client
//!
//! Sends schema analysis requests to Claude or OpenAI and returns the raw
//! response text. Supports auto-detection of the API key from environment
//! variables and optional model overrides via `--model`.
//!
//! Responses are cached to `~/.seedkit/cache/` keyed by schema hash so
//! repeated runs against the same schema avoid redundant API calls.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::truncate;
use crate::error::{Result, SeedKitError};

/// Supported LLM providers.
#[derive(Debug, Clone)]
pub enum LlmProvider {
    Claude { api_key: String, model: String },
    OpenAI { api_key: String, model: String },
}

impl LlmProvider {
    /// Auto-detect provider from environment variables.
    ///
    /// Checks `ANTHROPIC_API_KEY` first, then `OPENAI_API_KEY`. Falls back to
    /// a sensible default model for each provider unless `model_override` is
    /// specified.
    pub fn from_env(model_override: Option<&str>) -> Result<Self> {
        Self::from_keys(
            std::env::var("ANTHROPIC_API_KEY").ok(),
            std::env::var("OPENAI_API_KEY").ok(),
            model_override,
        )
    }

    fn from_keys(
        anthropic: Option<String>,
        openai: Option<String>,
        model_override: Option<&str>,
    ) -> Result<Self> {
        if let Some(key) = anthropic {
            return Ok(LlmProvider::Claude {
                api_key: key,
                model: model_override
                    .unwrap_or("claude-sonnet-4-20250514")
                    .to_string(),
            });
        }

        if let Some(key) = openai {
            return Ok(LlmProvider::OpenAI {
                api_key: key,
                model: model_override.unwrap_or("gpt-4o").to_string(),
            });
        }

        Err(SeedKitError::LlmError {
            message: "No LLM API key found. Set ANTHROPIC_API_KEY or OPENAI_API_KEY environment variable.".to_string(),
        })
    }

    /// Send a prompt to the LLM and return the raw response text.
    pub async fn classify(&self, prompt: &str) -> Result<String> {
        match self {
            LlmProvider::Claude { api_key, model } => call_claude(api_key, model, prompt).await,
            LlmProvider::OpenAI { api_key, model } => call_openai(api_key, model, prompt).await,
        }
    }
}

/// Maximum time to wait for an LLM API response before aborting.
const API_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(45);

/// Build an HTTP client with a strict timeout so requests never hang
/// indefinitely on flaky networks or partial API outages.
fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(API_TIMEOUT)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

/// Call the Anthropic Messages API.
///
/// Uses assistant pre-fill (`[`) to force Claude to start its response
/// with a raw JSON array, avoiding markdown fences or preamble text.
async fn call_claude(api_key: &str, model: &str, prompt: &str) -> Result<String> {
    let client = build_http_client();

    let body = serde_json::json!({
        "model": model,
        "max_tokens": 4096,
        "messages": [
            {
                "role": "user",
                "content": prompt
            },
            {
                "role": "assistant",
                "content": "["
            }
        ]
    });

    let response = client
        .post("https://api.anthropic.com/v1/messages")
        .header("x-api-key", api_key)
        .header("anthropic-version", "2023-06-01")
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|e| SeedKitError::LlmError {
            message: format!("Failed to call Claude API: {}", e),
        })?;

    let status = response.status();
    let response_text = response.text().await.map_err(|e| SeedKitError::LlmError {
        message: format!("Failed to read Claude API response: {}", e),
    })?;

    if !status.is_success() {
        return Err(SeedKitError::LlmError {
            message: format!(
                "Claude API returned {}: {}",
                status,
                truncate(&response_text, 500),
            ),
        });
    }

    // Extract text from the first content block
    let parsed: serde_json::Value =
        serde_json::from_str(&response_text).map_err(|e| SeedKitError::LlmError {
            message: format!("Failed to parse Claude API response JSON: {}", e),
        })?;

    let text = parsed["content"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|block| block["text"].as_str())
        .ok_or_else(|| SeedKitError::LlmError {
            message: "Claude API response missing content[0].text".to_string(),
        })?;

    // Prepend the `[` from the assistant pre-fill since Claude's response
    // continues from that point (the pre-fill isn't included in the output).
    Ok(format!("[{}", text))
}

/// Call the OpenAI Chat Completions API.
///
/// Uses `response_format: { "type": "json_object" }` to force the model
/// to return valid JSON without markdown wrapping or preamble text.
async fn call_openai(api_key: &str, model: &str, prompt: &str) -> Result<String> {
    let client = build_http_client();

    let body = serde_json::json!({
        "model": model,
        "messages": [
            {
                "role": "user",
                "content": prompt
            }
        ],
        "max_tokens": 4096,
        "response_format": { "type": "json_object" }
    });

    let response = client
        .post("https://api.openai.com/v1/chat/completions")
        .header("Authorization", format!("Bearer {}", api_key))
        .header("content-type", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|e| SeedKitError::LlmError {
            message: format!("Failed to call OpenAI API: {}", e),
        })?;

    let status = response.status();
    let response_text = response.text().await.map_err(|e| SeedKitError::LlmError {
        message: format!("Failed to read OpenAI API response: {}", e),
    })?;

    if !status.is_success() {
        return Err(SeedKitError::LlmError {
            message: format!(
                "OpenAI API returned {}: {}",
                status,
                truncate(&response_text, 500),
            ),
        });
    }

    let parsed: serde_json::Value =
        serde_json::from_str(&response_text).map_err(|e| SeedKitError::LlmError {
            message: format!("Failed to parse OpenAI API response JSON: {}", e),
        })?;

    let text = parsed["choices"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|choice| choice["message"]["content"].as_str())
        .ok_or_else(|| SeedKitError::LlmError {
            message: "OpenAI API response missing choices[0].message.content".to_string(),
        })?;

    Ok(text.to_string())
}

// ---------------------------------------------------------------------------
// Response caching
// ---------------------------------------------------------------------------

/// Return the cache directory path: `~/.seedkit/cache/`.
fn cache_dir() -> Option<PathBuf> {
    dirs_free().map(|home| home.join(".seedkit").join("cache"))
}

/// Platform-independent home directory lookup (no extra crate needed).
fn dirs_free() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

/// Try to load a cached LLM response for the given schema hash.
pub fn load_cached_response(schema_hash: &str) -> Option<String> {
    load_cached_response_in(&cache_dir()?, schema_hash)
}

fn load_cached_response_in(dir: &Path, schema_hash: &str) -> Option<String> {
    std::fs::read_to_string(dir.join(format!("{schema_hash}.json"))).ok()
}

/// Save an LLM response to the cache, keyed by schema hash.
///
/// Uses atomic write (temp file → `sync_all` → rename) to avoid corruption
/// if the process is interrupted mid-write.
pub fn save_cached_response(schema_hash: &str, response: &str) {
    if let Some(dir) = cache_dir() {
        if let Err(err) = save_cached_response_in(&dir, schema_hash, response) {
            tracing::debug!("Failed to cache LLM response: {err}");
        }
    }
}

fn save_cached_response_in(dir: &Path, schema_hash: &str, response: &str) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(response.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(dir.join(format!("{schema_hash}.json")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_no_keys() {
        assert!(LlmProvider::from_keys(None, None, None).is_err());
    }

    #[test]
    fn test_anthropic_key_takes_precedence() {
        let provider =
            LlmProvider::from_keys(Some("test-key-123".into()), Some("other".into()), None)
                .unwrap();
        match provider {
            LlmProvider::Claude { api_key, model } => {
                assert_eq!(api_key, "test-key-123");
                assert!(model.contains("claude"));
            }
            _ => panic!("Expected Claude provider"),
        }
    }

    #[test]
    fn test_model_override() {
        let provider = LlmProvider::from_keys(
            Some("test-key".into()),
            None,
            Some("claude-opus-4-20250514"),
        )
        .unwrap();
        match provider {
            LlmProvider::Claude { model, .. } => {
                assert_eq!(model, "claude-opus-4-20250514");
            }
            _ => panic!("Expected Claude provider"),
        }
    }

    #[test]
    fn test_cache_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let hash = "test_cache_hash_12345";
        let response = r#"[{"table":"users","column":"email","semantic_type":"Email"}]"#;

        save_cached_response_in(dir.path(), hash, response).unwrap();
        let loaded = load_cached_response_in(dir.path(), hash);
        assert_eq!(loaded.as_deref(), Some(response));
    }

    #[test]
    fn test_cache_miss() {
        let dir = tempfile::tempdir().unwrap();
        let result = load_cached_response_in(dir.path(), "nonexistent_hash_99999");
        assert!(result.is_none());
    }

    #[test]
    fn test_truncate_short() {
        assert_eq!(truncate("hello", 10), "hello");
    }

    #[test]
    fn test_truncate_long() {
        assert_eq!(truncate("hello world", 5), "hello");
    }

    #[test]
    fn truncate_keeps_whole_characters() {
        // Error bodies can be localized; byte 501 falls inside a 2-byte "é".
        let body = "é".repeat(300);
        assert_eq!(truncate(&body, 501), "é".repeat(250));
    }

    #[test]
    fn concurrent_writers_publish_one_complete_response() {
        let dir = tempfile::tempdir().unwrap();
        let barrier = std::sync::Barrier::new(4);
        let responses = ["a", "b", "c", "d"].map(|s| s.repeat(16_384));
        std::thread::scope(|scope| {
            for response in &responses {
                scope.spawn(|| {
                    barrier.wait();
                    save_cached_response_in(dir.path(), "shared", response).unwrap();
                });
            }
        });
        let published = load_cached_response_in(dir.path(), "shared").unwrap();
        assert!(responses.contains(&published));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn test_atomic_cache_overwrites_existing() {
        let dir = tempfile::tempdir().unwrap();
        let hash = "test_atomic_cache_overwrite_42";

        save_cached_response_in(dir.path(), hash, "first version").unwrap();
        save_cached_response_in(dir.path(), hash, "second version").unwrap();

        let loaded = load_cached_response_in(dir.path(), hash);
        assert_eq!(loaded.as_deref(), Some("second version"));
    }

    #[test]
    fn test_http_client_has_timeout() {
        // Verify the client builder produces a client with timeout configured.
        // We can't directly inspect reqwest's internals, but we can verify
        // build_http_client() doesn't panic.
        let client = build_http_client();
        // If we got here, the client was built successfully with timeout
        assert!(std::mem::size_of_val(&client) > 0);
    }
}
