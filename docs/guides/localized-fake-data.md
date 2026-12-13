---
seo_title: "Localized fake names, addresses, and phone numbers — SeedKit"
myst:
  html_meta:
    description: "Generate names, addresses, companies, and phone numbers for another country."
---

# Locales

By default SeedKit generates English names and US addresses. Pass `--locale` to localize them:

```sh
seedkit generate --rows 100 --locale de_DE --output seed.sql
```

Or set it for the project:

```{code-block} toml
:caption: seedkit.toml

[generate]
locale = "de_DE"
```

```text
━━━ users (100 rows) ━━━
+----------------------------------+------------+-----------+----------------------------------+
| email                            | first_name | last_name | city                             |
+==============================================================================================+
| helmut.wolf@example.com          | Helmut     | Wolf      | Groß-Gisela Pfeifferfeld (Weser) |
| ilse.schulte.1@example.com       | Ilse       | Schulte   | Alt Martining                    |
| hildegard.hoffmann.2@example.com | Hildegard  | Hoffmann  | Rudolf Lerching                  |
+----------------------------------+------------+-----------+----------------------------------+
```

Codes are case-insensitive and accept a hyphen, so `de-DE` and `de_de` work too. `en` and `en_US` mean English.

## What each locale covers

Names are localized in every locale. Other values are localized only where the locale has its own data for them, and use English values otherwise. That avoids mixed results, such as a Japanese surname in an English town-name template.

| Locale | Language | Names | Street | City | State | Postal code | Country | Phone | Company | Job title |
| --- | --- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| `ar_SA` | Arabic (Saudi Arabia) | ✓ | | | | | | | | |
| `cy_GB` | Welsh | ✓ | ✓ | | | | ✓ | ✓ | | |
| `de_DE` | German | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | | ✓ | |
| `fr_FR` | French | ✓ | ✓ | | | ✓ | ✓ | ✓ | | |
| `it_IT` | Italian | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | |
| `ja_JP` | Japanese | ✓ | | | | | | ✓ | ✓ | |
| `pt_BR` | Portuguese (Brazil) | ✓ | ✓ | | ✓ | | | ✓ | ✓ | |
| `pt_PT` | Portuguese (Portugal) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `zh_CN` | Chinese (Simplified) | ✓ | | | | | | | | |
| `zh_TW` | Chinese (Traditional) | ✓ | | | | | | | | |

## Emails and usernames stay ASCII

Emails, usernames, domains, and lorem text are never localized, so they work with any validator. Emails are built from the localized name with accents transliterated:

| Name | Email |
| --- | --- |
| Jürgen König | `juergen.koenig@example.com` |
| Hélène Dubois | `helene.dubois@example.com` |

Names written in non-Latin scripts, such as Japanese or Chinese, have no ASCII form, so their emails use a neutral `user.seed@example.com` with a numeric suffix to keep them unique.

## Replay

The lock file records the locale, so `--from-lock` reproduces localized data without the flag.
