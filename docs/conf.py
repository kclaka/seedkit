"""Sphinx configuration for the SeedKit documentation."""

import json
import os
import tomllib
from pathlib import Path

# The version comes from the workspace Cargo.toml, so the docs always match
# the code they're built from.
_cargo = tomllib.loads((Path(__file__).parent.parent / "Cargo.toml").read_text())
release = version = _cargo["workspace"]["package"]["version"]

project = "SeedKit"
author = "Kenny Igbechi"
copyright = "2026 Kenny Igbechi"

# Where the built site is served. GitHub Pages until there's a custom domain;
# the docs workflow sets DOCS_SITE_URL.
site_url = os.environ.get("DOCS_SITE_URL", "https://kclaka.github.io/seedkit/")
html_baseurl = site_url

extensions = [
    "myst_parser",
    "sphinx_copybutton",
    "sphinxext.opengraph",
]

source_suffix = {".md": "markdown"}
exclude_patterns = ["_build", "README.md", "og"]

myst_enable_extensions = ["colon_fence"]
# Anchors for headings down to ###, so pages can link to sections.
myst_heading_anchors = 3

# Strip shell prompts when copying commands.
copybutton_prompt_text = r"\$ "
copybutton_prompt_is_regexp = True

# -- HTML ---------------------------------------------------------------------

html_theme = "alabaster"
html_static_path = ["_static"]
templates_path = ["_templates"]
html_css_files = ["custom.css"]
html_favicon = "_static/logo.svg"
html_title = f"SeedKit {release} documentation"
html_show_sourcelink = False
html_show_sphinx = False

html_theme_options = {
    "logo": "logo.svg",
    "logo_name": True,
    "description": "Realistic, constraint-safe seed data for PostgreSQL, MySQL, and SQLite.",
    "fixed_sidebar": True,
    "page_width": "1080px",
    "sidebar_width": "240px",
    "extra_nav_links": {
        "Source code": "https://github.com/kclaka/seedkit",
        "Releases": "https://github.com/kclaka/seedkit/releases",
        "Issue tracker": "https://github.com/kclaka/seedkit/issues",
    },
}

html_sidebars = {
    "**": [
        "about.html",
        "searchbox.html",
        "navigation.html",
        "relations.html",
        "sponsor.html",
    ]
}

sponsors_url = "https://github.com/sponsors/kclaka"
author_url = "https://github.com/kclaka"

# Structured data for search engines: what SeedKit is and who develops it.
_structured_data = {
    "@context": "https://schema.org",
    "@type": "SoftwareApplication",
    "name": "SeedKit",
    "description": "Generate realistic, constraint-safe seed data for PostgreSQL, MySQL, and SQLite.",
    "url": site_url,
    "applicationCategory": "DeveloperApplication",
    "operatingSystem": "Linux, macOS, Windows",
    "softwareVersion": release,
    "license": "https://opensource.org/licenses/MIT",
    "downloadUrl": "https://github.com/kclaka/seedkit/releases/latest",
    "offers": {"@type": "Offer", "price": "0", "priceCurrency": "USD"},
    "sameAs": [
        "https://github.com/kclaka/seedkit",
        "https://crates.io/crates/seedkit",
        "https://pypi.org/project/seedkit/",
        "https://www.npmjs.com/package/@seed-kit/cli",
    ],
    "author": {"@type": "Person", "name": author, "url": author_url, "sameAs": [author_url]},
}

html_context = {
    "author_name": author,
    "author_url": author_url,
    "sponsors_url": sponsors_url,
    "structured_data": json.dumps(_structured_data),
}

# -- Open Graph ---------------------------------------------------------------

ogp_site_url = site_url
ogp_image = site_url + "_static/og.png"
ogp_image_alt = "SeedKit: seed data that passes every constraint. Developed by Kenny Igbechi."
ogp_social_cards = {"enable": False}
ogp_custom_meta_tags = [
    '<meta name="twitter:card" content="summary_large_image">',
    f'<meta name="twitter:image" content="{ogp_image}">',
]
