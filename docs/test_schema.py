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
        # Both plain TOML fences and MyST code blocks with a caption.
        block = re.compile(r"^```(?:\{code-block\} )?toml\n(?::[^\n]*\n)*(.*?)^```$", re.M | re.S)
        for page in DOCS.glob("*/*.md"):
            for match in block.finditer(page.read_text()):
                with self.subTest(page=page.name, example=match[1]):
                    VALIDATOR.validate(tomllib.loads(match[1]))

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
