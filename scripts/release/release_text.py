"""The text of a release on GitHub: the section of the changelog, word for word.

release_text.py VERSION COMMIT   takes the guide of that commit and prints the text. It fails if a link of the text leads to no page or
no heading there. The links go to the guide at the tag of the version, so they work as soon as the tag exists.

GitHub shows each line break of a release, so a paragraph or a list item becomes one line. A heading with a name of its own, as in
`### Faster { #faster-071 }`, gets another anchor on GitHub than on the website.
"""
from __future__ import annotations

from collections.abc import Callable
import re
import subprocess
import sys
import urllib.request

REPOSITORY = "https://github.com/kenn-io/quixote"
HEADING = re.compile(r"(?m)^#{1,6} (.*?) *$")
OWN_NAME = re.compile(r" *\{ *#([\w-]+) *\}$")
LINK = re.compile(r"\]\(([^)\s]+)\)")


def on_github(heading: str) -> str:
    """The anchor that GitHub makes from a heading. It takes the braces of a name for words."""
    return re.sub(r"[^\w\- ]", "", re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).lower()).replace(" ", "-")


def anchors(page: str) -> dict[str, str]:
    """The anchor of each heading on the website and on GitHub. A heading that comes again gets a number."""
    found: dict[str, str] = {}
    seen: dict[str, int] = {}
    for heading in HEADING.findall(re.sub(r"(?ms)^ *```.*?^ *```", "", page)):
        github = on_github(heading)
        again = seen.get(github, 0)
        seen[github] = again + 1
        own = OWN_NAME.search(heading)
        github = f"{github}-{again}" if again else github
        found[own[1] if own else github] = github
    return found


def section(changelog: str, version: str) -> str:
    """The section of a version, without its heading and date."""
    start = re.search(rf"(?m)^## {re.escape(version)}\n+(?:<small>.*?</small>\n)?", changelog)
    if not start:
        raise ValueError(f"the changelog has no section {version}")
    text = re.split(r"(?m)^## ", changelog[start.end() :])[0].strip()
    if "```" in text or "<!--" in text or "--8<--" in text:
        raise ValueError("the section has a block of code, a comment or an included file, which this script cannot put on GitHub")
    return text


def in_long_lines(text: str) -> str:
    lines: list[str] = []
    own_line = re.compile(r"\s*(?:[-*] |\d+\. |#{1,6} |\||$)")
    for line in text.split("\n"):
        alone = own_line.match(line) or not lines or not lines[-1].strip() or re.match(r"\s*(?:#{1,6} |\|)", lines[-1])
        if alone:
            lines.append(line.rstrip())
        else:
            lines[-1] += " " + line.strip()
    return "\n".join(lines)


def release_text(changelog: str, version: str) -> str:
    guide = f"{REPOSITORY}/blob/v{version}/docs/user/"
    names = anchors(changelog)

    def link(found: re.Match) -> str:
        url = found[1]
        if url.startswith("https://"):
            return found[0]
        if url.startswith("#"):
            return f"]({guide}changelog.md#{names.get(url[1:], url[1:])})"
        if url.startswith("sancho/"):
            raise ValueError(f"{url}: GitHub does not show the examples of these pages, so link them on the website")
        return f"]({guide}{url})"

    text = in_long_lines(section(changelog, version))
    text = re.sub(r"(?m)^(#{1,6} .*?) *\{ *#[\w-]+ *\}$", r"\1", text)
    return f"""{LINK.sub(link, text)}

Install from PyPI: `pip install quixote-engine=={version}` (or `uv pip install quixote-engine=={version}`).

All releases: [changelog]({guide}changelog.md).
"""


def opens(url: str) -> bool:
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=20) as answer:
            return answer.status == 200
    except OSError:
        return False


def broken_links(text: str, version: str, read: Callable[[str], str | None], opens: Callable[[str], bool] = opens) -> list[str]:
    """The links that lead nowhere. `read` gives a page of the guide, or None. `opens` asks for a page elsewhere on GitHub."""
    guide = f"{REPOSITORY}/blob/v{version}/docs/user/"
    broken = []
    for url in sorted(set(LINK.findall(text))):
        if url.startswith(guide):
            page, _, heading = url.removeprefix(guide).partition("#")
            content = read(page)
            good = content is not None and (not heading or heading in anchors(content).values())
        elif found := re.fullmatch(r"https://quixote\.sh/(?:([\w/-]+)/)?(?:#[\w-]+)?", url):
            path = found[1] or "index"
            good = read(f"{path}.md") is not None or read(f"{path}/index.md") is not None
        elif re.fullmatch(r"https://github\.com/[\w-]+", url) or url == f"{REPOSITORY}/releases/latest":
            good = opens(url)  # Somebody who has contributed, or the files of the release.
        else:
            good = False  # Nothing else has been linked so far. Look at it, and add how to check it.
        if not good:
            broken.append(url)
    return broken


def main(version: str, commit: str) -> int:
    def read(page: str) -> str | None:
        shown = subprocess.run(["git", "show", f"{commit}:docs/user/{page}"], capture_output=True, text=True, encoding="utf-8")
        return shown.stdout if shown.returncode == 0 else None

    changelog = read("changelog.md")
    if changelog is None:
        raise ValueError(f"{commit} has no changelog")
    text = release_text(changelog, version)
    broken = broken_links(text, version, read)
    for url in broken:
        print("broken link:", url, file=sys.stderr)
    print(text, end="")
    return int(bool(broken))


if __name__ == "__main__":
    try:
        sys.exit(main(*sys.argv[1:]))
    except ValueError as error:
        sys.exit(f"release_text.py: {error}")
