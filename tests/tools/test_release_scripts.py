"""The parts of scripts/release that need no network: the text of a release on GitHub, and the links of the built website."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest


def load(name: str):
    path = Path(__file__).resolve().parents[2] / f"scripts/release/{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


release_text = load("release_text")
check_site = load("check_site")

CHANGELOG = """---
title: Changelog
---

# Changelog

## 1.2.0

<small>2026-02-03</small>

Joins are faster, see [what is
slower](#slower-120).

### Slower { #slower-120 }

| Query | Time |
| --- | ---: |
| Q1 | 1 → 2 |

- **A sort** takes longer
  than before ([guide](sql.md#sort-rows)).
    - Only with
      one thread.

## 1.1.0

### Slower { #slower-110 }

Nothing.
"""
GUIDE = "https://github.com/kenn-io/quixote/blob/v1.2.0/docs/user/"


def test_the_text_of_a_release_is_its_section_with_whole_lines_and_links_to_the_tag():
    text = release_text.release_text(CHANGELOG, "1.2.0")
    assert text == f"""Joins are faster, see [what is slower]({GUIDE}changelog.md#slower--slower-120-).

### Slower

| Query | Time |
| --- | ---: |
| Q1 | 1 → 2 |

- **A sort** takes longer than before ([guide]({GUIDE}sql.md#sort-rows)).
    - Only with one thread.

Install from PyPI: `pip install quixote-engine==1.2.0` (or `uv pip install quixote-engine==1.2.0`).

All releases: [changelog]({GUIDE}changelog.md).
"""


@pytest.mark.parametrize(("sql_page", "broken"), [
    ("# SQL\n\n## Sort rows\n", []),
    ("# SQL\n\n## Sort all rows\n", [f"{GUIDE}sql.md#sort-rows"]),
    ("# SQL\n\n```sql\n## Sort rows\n```\n", [f"{GUIDE}sql.md#sort-rows"]),
    (None, [f"{GUIDE}sql.md#sort-rows"]),
])
def test_a_link_to_a_page_or_heading_that_is_not_there_is_found(sql_page, broken):
    pages = {"changelog.md": CHANGELOG, "sql.md": sql_page}
    assert release_text.broken_links(release_text.release_text(CHANGELOG, "1.2.0"), "1.2.0", pages.get) == broken


def test_a_link_to_a_person_or_the_downloads_is_asked_for_and_others_are_refused():
    there = {"https://github.com/somebody", "https://github.com/kenn-io/quixote/releases/latest"}
    links = [*sorted(there), "https://github.com/no-such-name", "https://github.com/kenn-io/quixote/issues", "https://example.com/"]
    asked = []
    broken = release_text.broken_links(" ".join(f"[x]({link})" for link in links), "1.2.0", {}.get, lambda url: asked.append(url) or url in there)
    assert sorted(broken) == sorted(links[2:]) and sorted(asked) == sorted(links[:3])


def test_a_heading_that_comes_twice_has_a_number_on_github():
    assert list(release_text.anchors("## Use `x`\n\n## Use x\n\n## Other: a, b\n").values()) == ["use-x", "use-x-1", "other-a-b"]


@pytest.mark.parametrize(("changelog", "message"), [
    (CHANGELOG, "no section 1.2.1"),
    ("## 1.2.1\n\n```sql\nSELECT 1\n```\n", "block of code"),
    ("## 1.2.1\n\nSee [Sancho](sancho/index.md).\n", "link them on the website"),
])
def test_a_section_that_would_look_wrong_on_github_is_refused(changelog, message):
    with pytest.raises(ValueError, match=message):
        release_text.release_text(changelog, "1.2.1")


@pytest.fixture
def site(tmp_path):
    (tmp_path / "sql").mkdir()
    (tmp_path / "logo.svg").write_text("<svg/>")
    (tmp_path / "index.html").write_text('<img src=/logo.svg><a href="sql/#rows">1.1.0</a><a href="https://example.com/x">x</a> 11.1.0 and 1.1.0.1')
    (tmp_path / "sql/index.html").write_text('<h2 id=rows>Rows</h2><a href="..">Start</a><a href="#rows">Rows</a>')
    return tmp_path


def test_all_links_of_a_whole_site_are_followed(site):
    assert check_site.check_links(site) == (4, [])


@pytest.mark.parametrize("link", ["#columns", "../python/", "/logo.png", "https://quixote.sh/cpp/", "../#rows"])
def test_a_link_that_leads_nowhere_is_found_with_its_page(site, link):
    page = site / "sql/index.html"
    page.write_text(page.read_text() + f'<a href="{link}">x</a>')
    assert check_site.check_links(site) == (5, [("/sql/", link)])


def test_an_item_of_a_list_in_a_paragraph_is_found(site):
    page = site / "sql/index.html"
    good = page.read_text() + "<p>One\n-1 is less, and 2. is not.</p>\n<ul>\n<li>\n<p>An item\nwith two lines</p>\n</li>\n</ul>\n<pre>\n- code\n</pre>"
    page.write_text(good)
    assert check_site.lost_items(site) == [] and check_site.main(site, []) == 0
    page.write_text(good + "<p>These:\n- <strong>first</strong> &amp; more\n  text\n2. second</p>")
    assert check_site.lost_items(site) == [("/sql/", "- first & more"), ("/sql/", "2. second")]
    assert check_site.main(site, []) == 1


def test_only_the_whole_name_of_a_version_is_a_mention(site):
    assert [page for page, _ in check_site.mentions(site, ["1.1.0"])] == ["/"]
