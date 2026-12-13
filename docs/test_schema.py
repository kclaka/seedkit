"""Validate the editor schema against the seedkit.toml examples in the docs."""

import json
import re
import tomllib
import unittest
from pathlib import Path

from jsonschema import Draft7Validator

DOCS = Path(__file__).parent
SCHEMA = json.loads((DOCS / "seedkit.schema.json").read_text())
VALIDATOR = Draft7Validator(SCHEMA)


class ConfigSchemaTests(unittest.TestCase):
    def test_schema(self):
        Draft7Validator.check_schema(SCHEMA)

    def test_documented_examples(self):
        # Plain TOML fences and MyST directives, including optional captions.
        block = re.compile(
            r"^(`{3,}|:{3,}|~{3,})(?:\{code-block\} +)?toml[ \t]*\n"
            r"(?::[^\n]*\n)*(.*?)^\1[ \t]*$",
            re.M | re.S,
        )
        count = 0
        for page in DOCS.rglob("*.md"):
            if "_build" in page.parts:
                continue
            for match in block.finditer(page.read_text()):
                with self.subTest(page=page.relative_to(DOCS), example=match[2]):
                    VALIDATOR.validate(tomllib.loads(match[2]))
                    count += 1
        self.assertGreaterEqual(count, 22, "Missing documented TOML examples")

    def test_semantic_completions(self):
        reference = (DOCS / "reference/semantic-types.md").read_text()
        names = re.findall(r"^\| `(\w+)` \|", reference, re.M)
        column = SCHEMA["properties"]["columns"]["additionalProperties"]
        self.assertCountEqual(column["properties"]["semantic"]["enum"], names)

    def test_locale_aliases(self):
        locale = SCHEMA["properties"]["generate"]["properties"]["locale"]
        for code in locale["anyOf"][0]["enum"] + ["en_US"]:
            for spelling in (code, code.lower(), code.upper().replace("_", "-")):
                VALIDATOR.validate({"generate": {"locale": spelling}})

    def test_invalid_settings(self):
        for example in (
            'generate.row = 20',
            'generate.rows = -1',
            'generate.locale = "de_US"',
            'columns.users.email.semantic = "Email"',
            'columns."users.email".semantic = "email"',
            'columns."users.email".null_rate = 1.1',
            'columns."users.email".weights = [1]',
            'columns."users.email".values = []',
            'columns."users.id".range = [1]',
            'columns."users.id" = { values = [1], range = [1, 2] }',
            'columns."users.id" = { pattern = "#", values = [1] }',
            'columns."users.id" = { pattern = "#", range = [1, 2] }',
            'scenarios.demo.scope."users.team_id" = { via = "org_id" }',
            'scenarios.demo.records.users = [{ name = ["Ann"] }]',
            'existing_parents = [{ table = "users" }]',
        ):
            with self.subTest(example=example):
                self.assertFalse(VALIDATOR.is_valid(tomllib.loads(example)))


if __name__ == "__main__":
    unittest.main()
