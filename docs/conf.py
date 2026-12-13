"""Sphinx configuration for the SeedKit documentation."""

import json
import os
import shutil
import tomllib
from pathlib import Path
from urllib.parse import urljoin
from xml.etree import ElementTree as ET

# The version comes from the workspace Cargo.toml, so the docs always match
# the code they're built from.
_cargo = tomllib.loads((Path(__file__).parent.parent / "Cargo.toml").read_text())
release = version = _cargo["workspace"]["package"]["version"]

project = "SeedKit"
author = "Kenny Igbechi"
copyright = "2026 Kenny Igbechi"

# Where the built site is served: Cloudflare Workers, at seedkit.org.
site_url = os.environ.get("DOCS_SITE_URL", "https://seedkit.org/").rstrip("/") + "/"
html_baseurl = site_url

extensions = [
    "myst_parser",
    "sphinx_copybutton",
    "sphinxext.opengraph",
    "notfound.extension",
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
html_extra_path = ["seedkit.schema.json", "_headers", "_redirects"]
templates_path = ["_templates"]
html_css_files = ["custom.css"]
html_favicon = "_static/logo.svg"
# Page titles read "<page> — SeedKit". The version would only take up space
# in search results. A page can set `seo_title` in its front matter to
# replace the whole <title>; see _templates/layout.html.
html_title = "SeedKit"
html_show_sourcelink = False
# Don't publish copies of the Markdown sources next to the pages.
html_copy_source = False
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

# The 404 page is served for any missing path, so its links are absolute.
notfound_urls_prefix = "/"

# -- Open Graph ---------------------------------------------------------------

ogp_site_url = site_url
ogp_image = site_url + "_static/og.png"
ogp_image_alt = "SeedKit: seed data that passes every constraint. Developed by Kenny Igbechi."
ogp_social_cards = {"enable": False}
ogp_custom_meta_tags = [
    '<meta name="twitter:card" content="summary_large_image">',
    f'<meta name="twitter:image" content="{ogp_image}">',
]


# -- Cloudflare Workers -------------------------------------------------------
# The site is served as static assets (wrangler.jsonc). Cloudflare serves
# 404.html for missing paths, but the dirhtml builder writes 404/index.html,
# so copy it. .assetsignore keeps Sphinx's build files out of the upload.


def _prepare_for_cloudflare(app, exception):
    if exception is not None or app.builder.name != "dirhtml":
        return
    out = Path(app.outdir)
    page = out / "404" / "index.html"
    if page.exists():
        shutil.copyfile(page, out / "404.html")
    (out / ".assetsignore").write_text(".buildinfo\n.doctrees\n_sources\n")

    # Use the same directory URLs as the canonical links in the built pages.
    base = app.config.html_baseurl
    sitemap = ET.Element("urlset", xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")
    for doc in sorted(app.env.found_docs):
        url = ET.SubElement(sitemap, "url")
        ET.SubElement(url, "loc").text = urljoin(base, app.builder.get_target_uri(doc))
    ET.indent(sitemap)
    ET.ElementTree(sitemap).write(out / "sitemap.xml", encoding="utf-8", xml_declaration=True)
    (out / "robots.txt").write_text(f"Sitemap: {base}sitemap.xml\n")


def setup(app):
    app.connect("build-finished", _prepare_for_cloudflare)
