"""Sphinx configuration for the SeedKit documentation."""

import json
import os
import re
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
    "sphinx_design",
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

html_theme = "furo"
html_static_path = ["_static"]
html_extra_path = ["seedkit.schema.json", "_headers", "_redirects"]
templates_path = ["_templates"]
html_css_files = ["custom.css"]
html_favicon = "_static/logo.svg"
html_logo = "_static/logo.svg"
# Page titles read "<page> — SeedKit". The version would only take up space
# in search results. A page can set `seo_title` in its front matter to
# replace the whole <title>; see _templates/layout.html.
html_title = "SeedKit"
html_show_sourcelink = False
# Don't publish copies of the Markdown sources next to the pages.
html_copy_source = False
html_show_sphinx = False
# The footer credit in _templates/layout.html names the author instead.
html_show_copyright = False

_brand = {
    "color-brand-primary": "#2f8a63",
    "color-brand-content": "#2f8a63",
    "color-brand-visited": "#2f8a63",
    "color-announcement-background": "#1f5e43",
    "color-announcement-text": "#ffffff",
}

html_theme_options = {
    "announcement": (
        f"SeedKit {release} is about twice as fast and fixes unique keys and CHECK constraints. "
        '<a href="https://github.com/kclaka/seedkit/blob/main/CHANGELOG.md">Read the changelog</a>.'
    ),
    "light_css_variables": _brand,
    "dark_css_variables": {
        **_brand,
        "color-brand-primary": "#4fb487",
        "color-brand-content": "#4fb487",
        "color-brand-visited": "#4fb487",
    },
    # "Edit this page" links invite fixes from readers.
    "source_repository": "https://github.com/kclaka/seedkit/",
    "source_branch": "main",
    "source_directory": "docs/",
    "top_of_page_buttons": ["edit"],
    "footer_icons": [
        {
            "name": "GitHub",
            "url": "https://github.com/kclaka/seedkit",
            "html": (
                '<svg stroke="currentColor" fill="currentColor" stroke-width="0" viewBox="0 0 16 16">'
                '<path fill-rule="evenodd" d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17'
                ".55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68"
                "-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64"
                "-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27"
                " 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15"
                " 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013"
                ' 8.013 0 0016 8c0-4.42-3.58-8-8-8z"></path></svg>'
            ),
            "class": "",
        },
    ],
}

html_sidebars = {
    "**": [
        "sidebar/brand.html",
        "sidebar/search.html",
        "sidebar/scroll-start.html",
        "sidebar/navigation.html",
        "sponsor.html",
        "sidebar/scroll-end.html",
        "sidebar/variant-selector.html",
    ]
}

sponsors_url = "https://github.com/sponsors/kclaka"
author_url = "https://github.com/kclaka"

# Structured data for search engines: what SeedKit is and who develops it.
_description_text = (
    "SeedKit is an open-source command-line tool that generates related test data "
    "for PostgreSQL, MySQL, and SQLite from a database, SQL file, Prisma models, or Drizzle tables."
)
_structured_data = {
    "@context": "https://schema.org",
    "@type": "SoftwareApplication",
    "name": "SeedKit",
    "description": _description_text,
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
ogp_image_alt = "SeedKit generates test data from your schema. A sample shows customers and their orders."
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
    _write_llms_txt(app, out, base)


_FRONT_MATTER = re.compile(r"\A---\n(.*?)\n---\n", re.S)


def _description(text):
    """The page's search description from its front matter, if it has one."""
    import yaml

    match = _FRONT_MATTER.match(text)
    meta = yaml.safe_load(match.group(1)) if match else None
    return ((meta or {}).get("myst") or {}).get("html_meta", {}).get("description")


def _toctree_sections(app):
    """The root toctrees in order: (caption, [docname, ...]), children included."""
    from sphinx import addnodes

    def walk(doc):
        yield doc
        for child in app.env.toctree_includes.get(doc, []):
            yield from walk(child)

    root = app.env.get_doctree(app.config.root_doc)
    for tree in root.findall(addnodes.toctree):
        docs = [doc for _, doc in tree["entries"] if doc in app.env.found_docs]
        if docs:
            yield tree.get("caption") or "Pages", [d for doc in docs for d in walk(doc)]


def _write_llms_txt(app, out, base):
    """An index (llms.txt) and the full Markdown (llms-full.txt) for AI assistants.
    See https://llmstxt.org. Links point at the published pages."""
    url = lambda doc: urljoin(base, app.builder.get_target_uri(doc))
    title = lambda doc: app.env.titles[doc].astext()
    lines = [
        f"# {project}",
        "",
        f"> {_description_text} "
        "Replay seedkit.lock to reproduce generated rows and timestamps locally and in CI.",
        "",
        f"Install with `npm install -g @seed-kit/cli`, `pip install seedkit`, or `cargo install seedkit`. "
        f"The full documentation as one Markdown file: {base}llms-full.txt",
    ]
    seen, full = set(), []
    for caption, docs in _toctree_sections(app):
        lines += ["", f"## {caption}", ""]
        for doc in docs:
            if doc in seen:
                continue
            seen.add(doc)
            source = Path(app.env.doc2path(doc)).read_text()
            summary = _description(source)
            lines.append(f"- [{title(doc)}]({url(doc)})" + (f": {summary}" if summary else ""))
            text = _FRONT_MATTER.sub("", source, count=1)
            full.append(f"<!-- {url(doc)} -->\n{text.strip()}\n")
    (out / "llms.txt").write_text("\n".join(lines) + "\n")
    (out / "llms-full.txt").write_text(f"# {project} documentation\n\n" + "\n".join(full))


def setup(app):
    app.connect("build-finished", _prepare_for_cloudflare)
