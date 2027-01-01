"""The README as PyPI shows it: every link and picture opens.

readme.py WHEEL SITE   renders the description of the wheel as PyPI does. Links to our website are looked up in the built one, because
the website of the release is not live yet. Needs the dependency group release-check.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from email import message_from_bytes
import html
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request
import zipfile

import readme_renderer.markdown

from check_site import SITE, leads_somewhere


def description(wheel: Path) -> str:
    with zipfile.ZipFile(wheel) as files:
        metadata, = (name for name in files.namelist() if name.endswith(".dist-info/METADATA"))
        return message_from_bytes(files.read(metadata)).get_payload(decode=True).decode()


def problem(url: str, page: str, site: Path) -> str | None:
    if url.startswith("#"):
        return None if re.search(rf'\b(?:id|name)="{re.escape(url[1:])}"', page) else "no such heading"
    if url == SITE or url.startswith(SITE + "/"):
        return None if leads_somewhere(site, url) else "not on the built website"
    if not url.startswith("https://"):
        return "is relative or not https"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=20):
            return None
    except urllib.error.HTTPError as error:
        return None if error.code == 429 else str(error)  # Too many requests: the page is there.
    except OSError as error:
        return str(error)


def main(wheel: Path, site: Path) -> int:
    page = readme_renderer.markdown.render(description(wheel))
    if not page:
        print("FAIL PyPI cannot show the README")
        return 1
    urls = sorted({html.unescape(url) for url in re.findall(r'(?:href|src)="([^"]+)"', page)})
    with ThreadPoolExecutor(8) as threads:
        found = [(url, why) for url, why in zip(urls, threads.map(lambda url: problem(url, page, site), urls)) if why]
    for url, why in found:
        print("FAIL", url, "-", why)
    print(len(urls), "links and pictures,", len(found), "broken")
    return int(bool(found) or not urls)


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
