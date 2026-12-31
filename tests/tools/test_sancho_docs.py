"""Every Sancho function in src/sancho/words.h has an entry in functions.md, and every page is wired in zensical.toml."""
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[2]
WORDS_H = ROOT / "src/sancho/words.h"
FUNCTIONS_MD = ROOT / "docs/user/sancho/functions.md"
SANCHO_DOCS = ROOT / "docs/user/sancho"
ZENSICAL_TOML = ROOT / "zensical.toml"


def _word_list(name: str) -> set[str]:
    header = WORDS_H.read_text(encoding="utf-8")
    match = re.search(rf"auto {name} = std::to_array<std::string_view>\(\{{(.*?)\}}\)", header, re.DOTALL)
    assert match is not None, f"missing {name} in {WORDS_H}"
    return set(re.findall(r'"([a-z][a-z0-9_]*)"', match.group(1)))


def _documented_functions() -> set[str]:
    """Function names that have a reachable anchor and heading in docs/user/sancho/functions.md."""
    lines = FUNCTIONS_MD.read_text(encoding="utf-8").splitlines()
    found: set[str] = set()
    pending_anchors: list[str] = []
    for line in lines:
        if m := re.fullmatch(r'<a id="([a-z0-9_-]+)"></a>', line.strip()):
            pending_anchors.append(m.group(1))
            continue
        if line.startswith("### "):
            heading_names = re.findall(r"`([a-z][a-z0-9_]*)`", line)
            if len(heading_names) == 1 and line.strip() == f"### `{heading_names[0]}`":
                found.add(heading_names[0])
            elif len(heading_names) > 1:
                missing_anchors = set(heading_names) - set(pending_anchors)
                assert not missing_anchors, f"shared heading {line!r} is missing <a id=...> for {sorted(missing_anchors)}"
                found.update(heading_names)
            pending_anchors = []
            continue
        if line.strip():
            pending_anchors = []
    return found


def test_every_compiler_function_is_documented_and_vice_versa():
    compiler = _word_list("kFunctions")
    documented = _documented_functions()
    assert documented == compiler, (
        f"missing from functions.md: {sorted(compiler - documented)}; "
        f"extra in functions.md: {sorted(documented - compiler)}"
    )


def test_unimplemented_functions_are_not_documented_as_live():
    later = _word_list("kFunctionsLater")
    documented = _documented_functions()
    assert documented.isdisjoint(later), f"unimplemented functions listed as live: {sorted(documented & later)}"


def test_every_sancho_doc_page_is_in_nav_and_llms_txt():
    config = tomllib.loads(ZENSICAL_TOML.read_text(encoding="utf-8"))["project"]
    pages = {f"sancho/{path.name}" for path in SANCHO_DOCS.glob("*.md")}

    nav_pages: set[str] = set()
    for section in config["nav"]:
        for entries in section.values():
            for entry in entries:
                for path in entry.values():
                    if isinstance(path, str) and path.startswith("sancho/"):
                        nav_pages.add(path)

    llms_pages: set[str] = set()
    for entries in config["plugins"]["llmstxt"]["sections"].values():
        for entry in entries:
            path = entry if isinstance(entry, str) else next(iter(entry))
            if path.startswith("sancho/"):
                llms_pages.add(path)

    assert nav_pages == pages, f"nav mismatch: {sorted(nav_pages ^ pages)}"
    assert llms_pages == pages, f"llmstxt mismatch: {sorted(llms_pages ^ pages)}"
