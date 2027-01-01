"""Every internal link, picture and anchor of the built website leads somewhere, and each list is a list."""
from __future__ import annotations

import argparse
import html
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urljoin, urlparse

SITE = "https://quixote.sh"
ANCHOR = re.compile(r'\bid="?([^"\s>]+)')


def pages(folder: Path) -> dict[str, str]:
    """The text of each page, by its path on the website."""
    found = {}
    for file in sorted(folder.rglob("*.html")):
        path = "/" + file.relative_to(folder).as_posix()
        found[path.removesuffix("index.html") if file.name == "index.html" else path] = file.read_text(encoding="utf-8")
    return found


def leads_somewhere(folder: Path, url: str) -> bool:
    """Whether a link to our website has a file in the built one, and an anchor on its page."""
    link = urlparse(url)
    path = unquote(link.path) or "/"
    file = folder / (path.lstrip("/") + ("index.html" if path.endswith("/") else ""))
    if not file.is_file():
        return False
    return not link.fragment or file.suffix != ".html" or unquote(link.fragment) in ANCHOR.findall(file.read_text(encoding="utf-8"))


def check_links(folder: Path) -> tuple[int, list[tuple[str, str]]]:
    """How many links the pages have to the website itself, and the page and the link of each broken one."""
    count = 0
    broken = set()
    known: dict[str, bool] = {}
    for page, text in pages(folder).items():
        for link in re.findall(r'(?:href|src)="?([^"\s>]+)', text):
            url = urljoin(SITE + page, html.unescape(link))
            if not url.startswith(SITE + "/") and url != SITE:
                continue
            count += 1
            if url not in known:
                known[url] = leads_somewhere(folder, url)
            if not known[url]:
                broken.add((page, link))
    return count, sorted(broken)


def lost_items(folder: Path) -> list[tuple[str, str]]:
    """Items of a list that stand in a paragraph. In the source, there has to be an empty line before the first item, and before the
    item after one with several paragraphs. Those paragraphs need four spaces. GitHub shows such a list correctly all the same."""
    return [(page, html.unescape(re.sub(r"<[^>]+>", "", item)).strip())
            for page, text in pages(folder).items()
            for paragraph in re.findall(r"(?s)<p>(.*?)</p>", text)
            for item in re.findall(r"\n((?:[-*]|\d+\.) \S[^\n]*)", paragraph)]


def mentions(folder: Path, versions: list[str]):
    for page, text in pages(folder).items():
        if page.startswith("/changelog"):
            continue
        words = re.sub(r"(?s)<(script|style|nav).*?</\1>|<[^>]+>", " ", text)
        words = re.sub(r"\s+", " ", html.unescape(words))
        for version in versions:
            for place in re.finditer(rf"(?<![\d.]){re.escape(version)}(?!\.?\d)", words):
                yield page, words[max(0, place.start() - 70) : place.end() + 50]


def main(folder: Path, versions: list[str]) -> int:
    count, broken = check_links(folder)
    print(len(pages(folder)), "pages,", count, "links inside of the website,", len(broken), "broken")
    for page, link in broken:
        print("FAIL", page, link)
    lost = lost_items(folder)
    for page, item in lost:
        print("FAIL", page, "an item of a list is in the middle of a paragraph:", item[:80])
    for page, words in mentions(folder, versions):
        print(f"     {page}: …{words}…")
    return int(bool(broken or lost) or count == 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="the built website, as docs/user is built into build/docs/site")
    parser.add_argument("--mentions", nargs="+", default=[], metavar="VERSION",
                        help="also show where a page outside of the changelog names these versions, for somebody to read. After a "
                             "release, only numbers that were measured with an earlier version may still name it")
    arguments = parser.parse_args()
    sys.exit(main(arguments.folder, arguments.mentions))
