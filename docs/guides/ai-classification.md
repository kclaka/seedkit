---
myst:
  html_meta:
    description: "Use Claude, GPT, or Gemini to classify columns that the naming rules can't place."
---

# AI classification

SeedKit's naming rules recognize columns like `email`, `price`, and `created_at`. Names like `ref_code`, `blurb`, or `amt2` are harder. With `--ai`, SeedKit asks an LLM to classify the columns its rules couldn't place.

```sh
export ANTHROPIC_API_KEY=sk-ant-...
seedkit generate --rows 100 --ai --output seed.sql
```

Use `seedkit introspect` to see which columns come out as `Unknown` before deciding whether `--ai` is worth it. To turn it on for a project, set `ai = true` under `[generate]` in `seedkit.toml`.

## Providers and models

Without `--model`, SeedKit uses the first API key it finds:

| Environment variable | Provider | Default model |
| --- | --- | --- |
| `ANTHROPIC_API_KEY` | Anthropic | `claude-opus-5-5` |
| `OPENAI_API_KEY` | OpenAI | `gpt-6-luna` |
| `GEMINI_API_KEY` or `GOOGLE_API_KEY` | Google | `gemini-3.5-flash-lite` |

`--model` picks a model by name, and the name decides the provider: `claude-*` calls Anthropic, `gpt-*` and `o*` call OpenAI, and `gemini-*` calls Gemini.

```sh
seedkit generate --ai --model claude-sonnet-5-5
seedkit generate --ai --model gpt-6-luna
seedkit generate --ai --model gemini-3.5-flash-lite
```

## What is sent

SeedKit sends the schema as `CREATE TABLE` statements, plus the list of columns it wants classified. It never sends row data, connection strings, or anything from `seedkit.toml`.

The model must answer with one of SeedKit's [semantic types](/reference/semantic-types.md) for each column. Answers that aren't valid types are discarded, and SeedKit asks again for the missing columns, up to three rounds. Large schemas are split into batches of 150 columns. Columns that still have no answer keep their rule-based classification.

Rate-limit and overload errors are retried twice, waiting as long as the API asks, up to a minute.

## Precedence and replay

Settings in `seedkit.toml` always win over the model's answer. The answers are saved in the lock file, so `--from-lock` replays them without calling the API, and CI doesn't need a key to reproduce the data.
