# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Poll open PRs and post paired TPC-H smoke-test comments.

Two subcommands:
  compare  Build and run paired interleaved TPC-H measurements for base vs head.
  poll     Poll GitHub for settled trusted PRs (same-repo PRs from users with
           live write, maintain, or admin permission by default), run compare,
           and post a fresh PR comment for each benchmarked commit. PRs with
           the label `smoke-first` go before the others.

Run via `uv run benchmarks/tpch/pr_smoke.py ...`. Inline script metadata keeps
the poller isolated from the project environment while child worktrees use `uv`
for dependency sync, wheel builds, and eval execution. Standard library only.
"""
from __future__ import annotations

import argparse
import base64
from collections.abc import Callable
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import fcntl
from functools import partial
import http.client
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any, Protocol
import urllib.error
import urllib.parse
import urllib.request

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import cpus as tpch_cpus

COMMENT_MARKER = "<!-- quixote-tpch-smoke -->"
FIRST_LABEL = "smoke-first"
OPT_FLAGS = "-O2 -g0 -DNDEBUG"

DEFAULT_THREADS = 16
DEFAULT_IO_THREADS = 8
DEFAULT_ROUNDS = 3
DEFAULT_RUNS_PER_ROUND = 1
DEFAULT_MEMORY_LIMIT = "16 GiB"
DEFAULT_QUERY_MEMORY_LIMIT = "8 GiB"

DEFAULT_SETTLE_SECONDS = 300
DEFAULT_COOLDOWN_SECONDS = 1800
# After a noisy run a PR waits this long at most before its next one.
MAX_COOLDOWN_SECONDS = 7200
DEFAULT_PRUNE_CLOSED_SECONDS = 7 * 86400
# Longer than one run with its wait for the machine. The bot asks again before each run, so this only ends the request
# of a bot that died.
GO_FIRST_SECONDS = 7200
DEFAULT_MAX_INFRA_FAILURES = 3

DEFAULT_TOTAL_REGRESSION_PCT = 3.0
DEFAULT_QUERY_REGRESSION_PCT = 8.0
DEFAULT_QUERY_REGRESSION_MS = 100.0
DEFAULT_MOVER_PCT = 5.0
DEFAULT_MOVER_MS = 50.0
DEFAULT_MAX_OTHER_CPUS = 0.5
DEFAULT_PREHEAT_RUNS = 3
# Rounds with each further pair of builds. The builds differ by more than the rounds do, so more of them help less.
DEFAULT_CONFIRM_ROUNDS = 2
# Two builds of one and the same source differ by up to 3% in time, only because their code lies at other addresses.
# So one pair of builds cannot tell a loss of that size from chance. These many bytes, in front of the code of every
# file linked after this one, make further builds of the same source. They spread the code over a page of 4096 bytes,
# because a loop can be slower where a page ends inside it. The file is the first one in which the linker keeps them.
BUILD_SHIFTS = (1088, 2240, 3392)
SHIFTED_SOURCE = "src/interchange/array.cc"
EXPECTED_TPCH_QUERIES = 22
DEFAULT_CLICKBENCH_ROUNDS = 3
DEFAULT_CLICKBENCH_MEMORY_LIMIT = "64GiB"
DEFAULT_CLICKBENCH_QUERY_MEMORY_LIMIT = "16GiB"
DEFAULT_CLICKBENCH_MAX_SPILL_BYTES = "64GiB"
EXPECTED_CLICKBENCH_QUERIES = 43
# Rounds of benchmarks/small_queries.py, one process for each side, and with how many threads. This takes about 20 seconds.
# Four builds of one source, with their code at other addresses, differed by less than 1%.
SMALL_QUERY_ROUNDS = 30
SMALL_QUERY_THREADS = (1, 8)
SMALL_QUERY_LIMIT_PCT = 2.0

_DOCS_ONLY_FILES = frozenset({"LICENSE", "NOTICE", ".gitignore", ".gitattributes"})
_DOCS_ONLY_PREFIXES = ("docs/", ".github/")
_NON_ENGINE_PREFIXES = (
    *_DOCS_ONLY_PREFIXES,
    "tests/",
    "examples/",
    "scripts/",
    "benchmarks/tpch/",
    "benchmarks/clickbench/",
)
_QUERY_NUM_RE = re.compile(r"^[Qq](\d+)$")
_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')
_MENTION_RE = re.compile(r"(?<![A-Za-z0-9_.-])@([A-Za-z0-9-]+)")
_ALLOWED_ENV_EXACT = frozenset({"HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "UV_CACHE_DIR", "UV_PYTHON_INSTALL_DIR"})
TRUSTED_COLLABORATOR_PERMISSIONS = frozenset({"admin", "maintain", "write"})


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def sign_jwt_rs256(app_id: str, private_key_path: Path, now: int | None = None) -> str:
    """Create an RS256 GitHub App JWT using the local `openssl` binary."""
    if not str(app_id).strip():
        raise ValueError("GitHub App ID must not be empty")
    key_path = Path(private_key_path)
    if not key_path.is_file():
        raise FileNotFoundError(f"GitHub App private key not found: {key_path}")
    issued_at = int(time.time() if now is None else now)
    header = _b64url(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8"))
    payload = _b64url(
        json.dumps(
            {"iat": issued_at - 60, "exp": issued_at + 540, "iss": str(app_id).strip()},
            separators=(",", ":"),
        ).encode("utf-8")
    )
    signing_input = f"{header}.{payload}".encode("ascii")
    proc = subprocess.run(
        ["openssl", "dgst", "-sha256", "-sign", str(key_path)],
        input=signing_input,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"openssl RS256 signing failed: {err}")
    return f"{header}.{payload}.{_b64url(proc.stdout)}"


def _parse_iso8601_utc(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()


class GitHubAPIError(RuntimeError):
    def __init__(self, status: int, message: str, *, rate_limit_reset: float | None = None) -> None:
        super().__init__(f"GitHub API HTTP {status}: {message}")
        self.status = status
        self.rate_limit_reset = rate_limit_reset


class HeadMovedError(RuntimeError):
    """Raised when a PR's head commit, or the branch that it targets, is no longer the one that was polled, or it is closed."""


class MergeConflictError(RuntimeError):
    """Raised when a PR head conflicts with the current target branch tip."""

    def __init__(self, message: str, *, base_sha: str = "") -> None:
        super().__init__(message)
        self.base_sha = base_sha


class BuildPhaseError(RuntimeError):
    """Raised when environment setup, timeout, or compilation fails."""

    def __init__(self, phase: str, message: str) -> None:
        super().__init__(message)
        self.phase = phase  # "env" | "timeout" | "build"


@dataclass(frozen=True)
class PullRequest:
    number: int
    head_sha: str
    base_ref: str
    draft: bool
    is_fork: bool
    author: str = ""
    author_type: str = ""
    head_repo: str | None = None
    base_repo: str | None = None
    head_repo_owner: str | None = None
    head_repo_owner_type: str | None = None
    goes_first: bool = False


class GitHubAPI(Protocol):
    def get_token(self, repo: str) -> str: ...
    def list_open_prs(self, repo: str) -> list[PullRequest]: ...
    def get_pr_head(self, repo: str, number: int) -> tuple[str, str, bool]: ...
    def list_pr_files(self, repo: str, number: int) -> list[str]: ...
    def get_branch_sha(self, repo: str, branch: str) -> str | None: ...
    def get_collaborator_permission(self, repo: str, username: str) -> str | None: ...
    def create_comment(self, repo: str, number: int, body: str) -> int: ...
    def get_comment(self, repo: str, comment_id: int) -> str: ...
    def update_comment(self, repo: str, comment_id: int, body: str) -> None: ...


def _extract_rate_limit_reset(status: int, headers: dict[str, str], now: float) -> float | None:
    if status not in (403, 429):
        return None
    if headers.get("retry-after"):
        try:
            return now + max(1.0, float(headers["retry-after"]))
        except ValueError:
            pass
    if headers.get("x-ratelimit-remaining") == "0" and headers.get("x-ratelimit-reset"):
        try:
            return float(headers["x-ratelimit-reset"])
        except ValueError:
            pass
    return None


class GitHubClient:
    """Minimal GitHub REST client supporting GitHub App or bearer-token auth."""

    def __init__(
        self,
        *,
        api_base: str = "https://api.github.com",
        token: str | None = None,
        app_id: str | None = None,
        private_key_path: Path | None = None,
        installation_id: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.api_base = api_base.rstrip("/")
        self._static_token = token.strip() if token else None
        self._app_id = app_id.strip() if app_id else None
        self._private_key_path = Path(private_key_path) if private_key_path else None
        self._installation_id = installation_id.strip() if installation_id else None
        self._timeout = timeout
        self._cached_tokens: dict[str, tuple[str, float]] = {}

        if not self._static_token and not (self._app_id and self._private_key_path):
            raise ValueError("configure either a GitHub App (app_id + private_key_path) or a bearer token")

    def _raw_request(
        self,
        method: str,
        url: str,
        *,
        bearer: str,
        body: dict[str, Any] | None = None,
    ) -> tuple[Any, dict[str, str]]:
        headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {bearer}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "quixote-tpch-pr-smoke",
        }
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                raw = resp.read()
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return (json.loads(raw.decode("utf-8")) if raw else None), resp_headers
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace").strip()
            resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
            reset = _extract_rate_limit_reset(exc.code, resp_headers, time.time())
            raise GitHubAPIError(exc.code, err_body or str(exc), rate_limit_reset=reset) from exc

    def get_token(self, repo: str, *, now: float | None = None) -> str:
        """Return a valid bearer token scoped to `repo` (`owner/name`)."""
        if self._static_token:
            return self._static_token
        current = time.time() if now is None else now
        cached = self._cached_tokens.get(repo)
        if cached and cached[1] - current > 300:
            return cached[0]

        assert self._app_id is not None and self._private_key_path is not None
        jwt = sign_jwt_rs256(self._app_id, self._private_key_path, now=int(current))
        owner, repo_name = _split_repo(repo)
        installation_id = self._installation_id
        if not installation_id:
            inst_data, _ = self._raw_request(
                "GET",
                f"{self.api_base}/repos/{owner}/{repo_name}/installation",
                bearer=jwt,
            )
            installation_id = str(inst_data["id"])
            self._installation_id = installation_id

        token_data, _ = self._raw_request(
            "POST",
            f"{self.api_base}/app/installations/{installation_id}/access_tokens",
            bearer=jwt,
            body={
                "repositories": [repo_name],
                "permissions": {"contents": "read", "pull_requests": "write"},
            },
        )
        token = str(token_data["token"])
        expires_at = _parse_iso8601_utc(token_data["expires_at"]) if token_data.get("expires_at") else current + 3000
        self._cached_tokens[repo] = (token, expires_at)
        return token

    def _paginated_get(self, repo: str, path: str) -> list[dict[str, Any]]:
        url = f"{self.api_base}{path}"
        items: list[dict[str, Any]] = []
        while url:
            token = self.get_token(repo)
            page, headers = self._raw_request("GET", url, bearer=token)
            if isinstance(page, list):
                items.extend(page)
            link = headers.get("link", "")
            match = _NEXT_LINK_RE.search(link)
            url = match.group(1) if match else ""
        return items

    def list_open_prs(self, repo: str) -> list[PullRequest]:
        owner, repo_name = _split_repo(repo)
        expected_repo = f"{owner}/{repo_name}".lower()
        raw_prs = self._paginated_get(repo, f"/repos/{owner}/{repo_name}/pulls?state=open&per_page=100")
        result: list[PullRequest] = []
        for raw in raw_prs:
            head = raw.get("head") or {}
            base = raw.get("base") or {}
            head_repo_obj = head.get("repo") or {}
            base_repo_obj = base.get("repo") or {}
            head_repo = head_repo_obj.get("full_name")
            base_repo = base_repo_obj.get("full_name")
            head_owner_obj = head_repo_obj.get("owner") or {}
            head_repo_owner = head_owner_obj.get("login")
            head_repo_owner_type = head_owner_obj.get("type")
            user = raw.get("user") or {}
            author = str(user.get("login") or "").strip()
            author_type = str(user.get("type") or "").strip()
            # Fail closed: treat missing head/base repo metadata or repo mismatch as a fork.
            is_fork = (
                not head_repo
                or not base_repo
                or str(head_repo).lower() != expected_repo
                or str(base_repo).lower() != expected_repo
            )
            result.append(
                PullRequest(
                    number=int(raw["number"]),
                    head_sha=str(head["sha"]),
                    base_ref=str(base.get("ref") or "main"),
                    draft=bool(raw.get("draft")),
                    is_fork=is_fork,
                    author=author,
                    author_type=author_type,
                    head_repo=str(head_repo) if head_repo else None,
                    base_repo=str(base_repo) if base_repo else None,
                    head_repo_owner=str(head_repo_owner) if head_repo_owner else None,
                    head_repo_owner_type=str(head_repo_owner_type) if head_repo_owner_type else None,
                    goes_first=any(label.get("name") == FIRST_LABEL for label in raw.get("labels") or []),
                )
            )
        return result

    def get_pr_head(self, repo: str, number: int) -> tuple[str, str, bool]:
        """The head commit of a PR, the branch that it targets, and whether it is open."""
        owner, repo_name = _split_repo(repo)
        raw, _ = self._raw_request("GET", f"{self.api_base}/repos/{owner}/{repo_name}/pulls/{number}", bearer=self.get_token(repo))
        return str(raw["head"]["sha"]), str(raw["base"]["ref"]), raw["state"] == "open"

    def list_pr_files(self, repo: str, number: int) -> list[str]:
        owner, repo_name = _split_repo(repo)
        raw_files = self._paginated_get(repo, f"/repos/{owner}/{repo_name}/pulls/{number}/files?per_page=100")
        paths: list[str] = []
        for entry in raw_files:
            if entry.get("filename"):
                paths.append(str(entry["filename"]))
            if entry.get("previous_filename"):
                paths.append(str(entry["previous_filename"]))
        return paths

    def get_branch_sha(self, repo: str, branch: str) -> str | None:
        owner, repo_name = _split_repo(repo)
        encoded = urllib.parse.quote(branch, safe="/")
        token = self.get_token(repo)
        try:
            ref_data, _ = self._raw_request(
                "GET",
                f"{self.api_base}/repos/{owner}/{repo_name}/git/ref/heads/{encoded}",
                bearer=token,
            )
        except GitHubAPIError as exc:
            if exc.status == 404:
                return None
            raise
        obj = ref_data.get("object") if isinstance(ref_data, dict) else None
        return str(obj["sha"]) if isinstance(obj, dict) and obj.get("sha") else None

    def get_collaborator_permission(self, repo: str, username: str) -> str | None:
        login = username.strip()
        if not login or login in (".", "..") or "/" in login or "\\" in login:
            return "none"
        owner, repo_name = _split_repo(repo)
        encoded = urllib.parse.quote(login, safe="")
        token = self.get_token(repo)
        try:
            data, _ = self._raw_request(
                "GET",
                f"{self.api_base}/repos/{owner}/{repo_name}/collaborators/{encoded}/permission",
                bearer=token,
            )
        except GitHubAPIError as exc:
            if exc.status == 404:
                return "none"
            raise
        if not isinstance(data, dict):
            return "none"
        permission = data.get("permission")
        return str(permission).strip().lower() if isinstance(permission, str) and permission.strip() else "none"

    def create_comment(self, repo: str, number: int, body: str) -> int:
        owner, repo_name = _split_repo(repo)
        token = self.get_token(repo)
        created, _ = self._raw_request(
            "POST",
            f"{self.api_base}/repos/{owner}/{repo_name}/issues/{number}/comments",
            bearer=token,
            body={"body": body},
        )
        return int(created["id"])

    def get_comment(self, repo: str, comment_id: int) -> str:
        owner, repo_name = _split_repo(repo)
        comment, _ = self._raw_request(
            "GET",
            f"{self.api_base}/repos/{owner}/{repo_name}/issues/comments/{comment_id}",
            bearer=self.get_token(repo),
        )
        return str(comment["body"])

    def update_comment(self, repo: str, comment_id: int, body: str) -> None:
        owner, repo_name = _split_repo(repo)
        self._raw_request(
            "PATCH",
            f"{self.api_base}/repos/{owner}/{repo_name}/issues/comments/{comment_id}",
            bearer=self.get_token(repo),
            body={"body": body},
        )


def _split_repo(repo: str) -> tuple[str, str]:
    parts = repo.strip().strip("/").split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"repository must be in 'owner/name' format, got {repo!r}")
    return parts[0], parts[1]


def is_docs_only(filenames: list[str]) -> bool:
    """True when every changed file is documentation, CI metadata, or repo prose."""
    if not filenames:
        return False
    for name in filenames:
        normalized = name.removeprefix("./")
        if normalized.startswith(_DOCS_ONLY_PREFIXES):
            continue
        if normalized.lower().endswith(".md"):
            continue
        if normalized in _DOCS_ONLY_FILES:
            continue
        return False
    return True


def is_non_engine_only(filenames: list[str]) -> bool:
    """True when no changed file can affect the compiled engine or Python bindings."""
    if not filenames:
        return False
    for name in filenames:
        normalized = name.removeprefix("./")
        if normalized.startswith(_NON_ENGINE_PREFIXES):
            continue
        # Scripts and programs of their own. Not so below experiments/, from where the engine's build can include a file.
        if normalized.rpartition("/")[0] == "benchmarks":
            continue
        if normalized.lower().endswith(".md"):
            continue
        if normalized in _DOCS_ONLY_FILES:
            continue
        return False
    return True


def _query_names_to_csv(names: list[str]) -> str | None:
    """Convert query names like ['Q03', 'Q18'] to a deduplicated numeric CSV '3,18'."""
    nums: list[str] = []
    seen: set[int] = set()
    for name in names:
        match = _QUERY_NUM_RE.match(name.strip())
        if not match:
            return None
        num = int(match.group(1))
        if num not in seen:
            seen.add(num)
            nums.append(str(num))
    return ",".join(nums) if nums else None


def touches_tpch_harness(filenames: list[str]) -> bool:
    return any(name.removeprefix("./").startswith("benchmarks/tpch/") for name in filenames)


def touches_clickbench_harness(filenames: list[str]) -> bool:
    return any(name.removeprefix("./").startswith("benchmarks/clickbench/") for name in filenames)


def _normalize_clickbench_queries(queries: str | None) -> tuple[str | None, int]:
    """Parse and deduplicate ClickBench query specs, returning `(normalized_csv, count)`."""
    if not queries or not queries.strip():
        return None, EXPECTED_CLICKBENCH_QUERIES
    unique_ids: list[int] = []
    seen: set[int] = set()
    for part in queries.split(","):
        part = part.strip()
        if not part:
            continue
        if part.upper().startswith("Q"):
            part = part[1:]
        if "-" in part:
            lo, hi = part.split("-", 1)
            qids = range(int(lo), int(hi) + 1)
        else:
            qids = (int(part),)
        for qid in qids:
            if qid not in seen:
                seen.add(qid)
                unique_ids.append(qid)
    if not unique_ids:
        raise ValueError(f"ClickBench query selection matched no queries: {queries!r}")
    return ",".join(str(qid) for qid in unique_ids), len(unique_ids)


def _parse_clickbench_query_count(queries: str | None) -> int:
    return _normalize_clickbench_queries(queries)[1]


@dataclass
class PRRecord:
    last_seen_sha: str
    sha_first_seen_at: float
    last_seen_base_ref: str = ""
    last_seen_at: float = 0.0
    last_attempt_at: float | None = None
    last_run_at: float | None = None
    last_benchmarked_sha: str | None = None
    last_benchmarked_base_ref: str | None = None
    last_skipped_sha: str | None = None
    last_skipped_base_ref: str | None = None
    last_conflict_sha: str | None = None
    last_conflict_base_ref: str | None = None
    last_conflict_base_sha: str | None = None
    comment_id: int | None = None
    inconclusive_attempts: int = 0
    infra_failures: int = 0
    pending_comment_sha: str | None = None
    pending_comment_base_ref: str | None = None
    pending_comment_file: str | None = None
    last_publish_attempt_at: float | None = None
    # Since when the PR has had commits without a result. A push does not change it, so the PR keeps its place.
    waiting_since: float | None = None
    outdated_comment_id: int | None = None  # The comment that already says that newer commits exist.


@dataclass
class PollerState:
    prs: dict[str, PRRecord] = field(default_factory=dict)
    rate_limit_until: float | None = None

    @classmethod
    def load(cls, path: Path) -> PollerState:
        if not path.exists():
            return cls()
        raw = json.loads(path.read_text(encoding="utf-8"))
        prs = {
            str(k): PRRecord(
                last_seen_sha=str(v["last_seen_sha"]),
                sha_first_seen_at=float(v["sha_first_seen_at"]),
                last_seen_base_ref=str(v.get("last_seen_base_ref") or ""),
                last_seen_at=float(v.get("last_seen_at") or v["sha_first_seen_at"]),
                last_attempt_at=None if v.get("last_attempt_at") is None else float(v["last_attempt_at"]),
                last_run_at=None if v.get("last_run_at") is None else float(v["last_run_at"]),
                last_benchmarked_sha=v.get("last_benchmarked_sha"),
                last_benchmarked_base_ref=v.get("last_benchmarked_base_ref"),
                last_skipped_sha=v.get("last_skipped_sha"),
                last_skipped_base_ref=v.get("last_skipped_base_ref"),
                last_conflict_sha=v.get("last_conflict_sha"),
                last_conflict_base_ref=v.get("last_conflict_base_ref"),
                last_conflict_base_sha=v.get("last_conflict_base_sha"),
                comment_id=None if v.get("comment_id") is None else int(v["comment_id"]),
                inconclusive_attempts=int(v.get("inconclusive_attempts") or 0),
                infra_failures=int(v.get("infra_failures") or 0),
                pending_comment_sha=v.get("pending_comment_sha"),
                pending_comment_base_ref=v.get("pending_comment_base_ref"),
                pending_comment_file=v.get("pending_comment_file"),
                last_publish_attempt_at=(
                    None if v.get("last_publish_attempt_at") is None else float(v["last_publish_attempt_at"])
                ),
                waiting_since=None if v.get("waiting_since") is None else float(v["waiting_since"]),
                outdated_comment_id=None if v.get("outdated_comment_id") is None else int(v["outdated_comment_id"]),
            )
            for k, v in (raw.get("prs") or {}).items()
        }
        rate_limit_until = raw.get("rate_limit_until")
        return cls(prs=prs, rate_limit_until=None if rate_limit_until is None else float(rate_limit_until))

    def prune_closed(self, open_pr_numbers: set[str], *, now: float, max_age_seconds: float = DEFAULT_PRUNE_CLOSED_SECONDS) -> None:
        stale = [
            key
            for key, rec in self.prs.items()
            if key not in open_pr_numbers and now - rec.last_seen_at > max_age_seconds
        ]
        for key in stale:
            del self.prs[key]

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "rate_limit_until": self.rate_limit_until,
            "prs": {k: asdict(v) for k, v in sorted(self.prs.items())},
        }
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(path)


def _check_pr_static_trust(
    pr: PullRequest,
    *,
    repo: str,
    allow_collaborator_forks: bool = False,
) -> tuple[bool, str]:
    """Check PR repository and author metadata before making permission API calls.

    Fails closed on missing repo metadata, mismatched base repo, disallowed forks,
    and missing or non-User PR authors (such as bots).
    """
    owner, repo_name = _split_repo(repo)
    expected_repo = f"{owner}/{repo_name}".lower()

    if not pr.base_repo or pr.base_repo.lower() != expected_repo:
        return False, "untrusted_base_repo"
    if not pr.head_repo:
        return False, "fork_pr"

    is_fork = pr.is_fork or pr.head_repo.lower() != expected_repo
    if is_fork:
        if not allow_collaborator_forks:
            return False, "fork_pr"
        if not pr.author or pr.author_type != "User":
            return False, "untrusted_author"
        if (
            not pr.head_repo_owner
            or pr.head_repo_owner_type != "User"
            or pr.head_repo_owner.lower() != pr.author.lower()
        ):
            return False, "untrusted_fork_owner"
    elif not pr.author or pr.author_type != "User":
        return False, "untrusted_author"

    return True, "static_ok"


def evaluate_pr_trust(
    pr: PullRequest,
    *,
    repo: str,
    author_permission: str | None,
    allow_collaborator_forks: bool = False,
) -> tuple[bool, str]:
    """Return `(trusted, reason)` after verifying repo metadata and live collaborator permission."""
    static_ok, reason = _check_pr_static_trust(
        pr,
        repo=repo,
        allow_collaborator_forks=allow_collaborator_forks,
    )
    if not static_ok:
        return False, reason
    if author_permission is None:
        return False, "permission_check_failed"
    if author_permission.strip().lower() not in TRUSTED_COLLABORATOR_PERMISSIONS:
        return False, "untrusted_author"
    return True, "trusted"


def _pause_seconds(record: PRRecord, cooldown_seconds: float) -> float:
    """How long a head waits after a run: twice as long after each noisy one, up to a limit."""
    doublings = min(max(0, record.inconclusive_attempts - 1), 16)  # Far past the limit, and still a number.
    return max(cooldown_seconds, min(cooldown_seconds * 2.0**doublings, MAX_COOLDOWN_SECONDS))


def evaluate_pr_eligibility(
    pr: PullRequest,
    record: PRRecord | None,
    *,
    now: float,
    settle_seconds: float = DEFAULT_SETTLE_SECONDS,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    include_drafts: bool = False,
    allow_collaborator_forks: bool = False,
    max_infra_failures: int = DEFAULT_MAX_INFRA_FAILURES,
    current_base_sha: str | None = None,
) -> tuple[bool, str, PRRecord | None]:
    """Decide whether a PR should be benchmarked on this tick.

    Returns `(eligible, reason, updated_record)`. Disallowed fork PRs are
    rejected before creating or mutating tracking state.
    """
    if pr.is_fork and not allow_collaborator_forks:
        return False, "fork_pr", record
    if pr.draft and not include_drafts:
        return False, "draft", record

    if record is None:
        rec = PRRecord(
            last_seen_sha=pr.head_sha,
            sha_first_seen_at=now,
            last_seen_base_ref=pr.base_ref,
            last_seen_at=now,
        )
    elif record.last_seen_sha != pr.head_sha or record.last_seen_base_ref != pr.base_ref:
        # New commit or retarget resets per-SHA cooldown and retry counters;
        # settle_seconds still debounces rapid pushes.
        had_result = (record.last_seen_sha, record.last_seen_base_ref) in (
            (record.last_benchmarked_sha, record.last_benchmarked_base_ref),
            (record.last_skipped_sha, record.last_skipped_base_ref),
        )
        rec = PRRecord(
            last_seen_sha=pr.head_sha,
            sha_first_seen_at=now,
            last_seen_base_ref=pr.base_ref,
            last_seen_at=now,
            last_benchmarked_sha=record.last_benchmarked_sha,
            last_benchmarked_base_ref=record.last_benchmarked_base_ref,
            last_skipped_sha=record.last_skipped_sha,
            last_skipped_base_ref=record.last_skipped_base_ref,
            last_conflict_sha=record.last_conflict_sha,
            last_conflict_base_ref=record.last_conflict_base_ref,
            last_conflict_base_sha=record.last_conflict_base_sha,
            comment_id=record.comment_id,
            inconclusive_attempts=0,
            infra_failures=0,
            waiting_since=now if had_result else record.waiting_since or record.sha_first_seen_at,
            outdated_comment_id=record.outdated_comment_id,
        )
    else:
        rec = PRRecord(**asdict(record))
        rec.last_seen_at = now

    if rec.last_benchmarked_sha == pr.head_sha and rec.last_benchmarked_base_ref == pr.base_ref:
        return False, "already_benchmarked", rec
    if rec.last_skipped_sha == pr.head_sha and rec.last_skipped_base_ref == pr.base_ref:
        return False, "docs_only", rec
    if (
        rec.last_conflict_sha == pr.head_sha
        and rec.last_conflict_base_ref == pr.base_ref
        and current_base_sha is not None
        and rec.last_conflict_base_sha == current_base_sha
    ):
        return False, "merge_conflict", rec
    if (
        rec.pending_comment_file
        and rec.pending_comment_sha == pr.head_sha
        and rec.pending_comment_base_ref == pr.base_ref
        and Path(rec.pending_comment_file).is_file()
    ):
        if rec.last_publish_attempt_at is not None and now - rec.last_publish_attempt_at < settle_seconds:
            return False, "publish_backoff", rec
        return True, "pending_comment", rec
    if rec.infra_failures >= max_infra_failures:
        return False, "retry_limit_reached", rec
    if now - rec.sha_first_seen_at < settle_seconds:
        return False, "settling", rec

    last_activity = max((t for t in (rec.last_run_at, rec.last_attempt_at) if t is not None), default=None)
    if last_activity is not None and now - last_activity < _pause_seconds(rec, cooldown_seconds):
        return False, "cooldown", rec
    return True, "eligible", rec


@dataclass(frozen=True)
class QueryComparison:
    query: str
    base_ms: float
    head_ms: float
    delta_ms: float
    delta_pct: float
    base_peak_bytes: int
    head_peak_bytes: int
    slower_rounds: int = 0
    faster_rounds: int = 0
    total_rounds: int = 1


@dataclass(frozen=True)
class SmallQuery:
    """A query of benchmarks/small_queries.py: median microseconds of base, and the change of head."""

    query: str
    threads: int
    plan_us: float
    plan_pct: float
    run_us: float
    run_pct: float


@dataclass(frozen=True)
class SmallQueries:
    queries: list[SmallQuery]
    # The geometric means of the changes.
    plan_pct: float
    run_pct: float
    # How many CPUs others kept busy meanwhile, if that was more than the limit. Then there is no verdict.
    noise_cpus: float | None = None

    @property
    def status(self) -> str | None:
        """Head is "slower" or "faster" if one of the two moved by more than the limit."""
        if self.noise_cpus is not None:
            return None
        if max(self.plan_pct, self.run_pct) > SMALL_QUERY_LIMIT_PCT:
            return "slower"
        return "faster" if min(self.plan_pct, self.run_pct) < -SMALL_QUERY_LIMIT_PCT else None


@dataclass(frozen=True)
class SmokeResult:
    status: str  # "no_regression" | "slower" | "faster" | "inconclusive" | "busy" | "failed"
    base_sha: str
    head_sha: str
    scale: str
    host: str
    threads: int
    rounds: int
    pinned: bool
    merged_sha: str | None = None
    base_label: str | None = None
    max_other_cpus: float | None = None
    # Mean busy CPUs of the whole machine without the benchmark. `max_other_cpus` covers the measured cores only.
    machine_other_cpus: float | None = None
    base_total_ms: float | None = None
    head_total_ms: float | None = None
    total_delta_ms: float | None = None
    total_delta_pct: float | None = None
    # Whether the total alone moved, by its threshold and beyond the scatter of its rounds: "slower", "faster" or None.
    # `status` is also "slower" or "faster" when single queries move consistently and the total did not.
    total_status: str | None = None
    base_peak_bytes: int | None = None
    head_peak_bytes: int | None = None
    base_round_totals_ms: list[float] = field(default_factory=list)
    head_round_totals_ms: list[float] = field(default_factory=list)
    queries: list[QueryComparison] = field(default_factory=list)
    regressed_queries: list[str] = field(default_factory=list)
    improved_queries: list[str] = field(default_factory=list)
    unconfirmed_queries: list[str] = field(default_factory=list)
    # How many builds of base and of head the verdict rests on, and the mean total of each if the whole suite ran again.
    builds: int = 1
    base_build_totals_ms: list[float] = field(default_factory=list)
    head_build_totals_ms: list[float] = field(default_factory=list)
    failure_side: str | None = None
    failure_phase: str | None = None  # "build" | "eval" | "env" | "timeout" | "infra"
    failure_detail: str | None = None
    passed_count: int = 0
    total_count: int = 0
    simd_ok: bool = True
    max_spilled_bytes: int = 0
    harness_modified_note: bool = False
    clickbench: SmokeResult | None = None
    small_queries: SmallQueries | None = None


def _failed_result(
    *,
    base_sha: str,
    head_sha: str,
    scale: str,
    host: str,
    threads: int,
    rounds: int,
    pinned: bool,
    side: str,
    phase: str,
    detail: str,
    max_other_cpus: float | None = None,
    simd_ok: bool = True,
) -> SmokeResult:
    return SmokeResult(
        status="failed",
        base_sha=base_sha,
        head_sha=head_sha,
        scale=scale,
        host=host,
        threads=threads,
        rounds=rounds,
        pinned=pinned,
        max_other_cpus=max_other_cpus,
        failure_side=side,
        failure_phase=phase,
        failure_detail=detail,
        simd_ok=simd_ok,
    )


def _validate_eval_report(
    report: dict[str, Any],
    side: str,
    *,
    expected_queries: int | None = EXPECTED_TPCH_QUERIES,
    check_simd: bool = True,
    allow_spill: bool = False,
) -> str | None:
    summary = report.get("summary") or {}
    total = int(summary.get("total") or 0)
    passed = int(summary.get("passed") or 0)
    failed = int(summary.get("failed") or 0)
    simd_ok = bool(summary.get("simd_ok")) if check_simd else True
    if expected_queries is not None and total != expected_queries:
        return f"{side} ran {total} queries, expected {expected_queries}"
    if failed > 0 or passed != total or total == 0:
        bad = [
            f"{q['query']}: {q.get('error') or q.get('status')}"
            for q in (report.get("queries") or [])
            if q.get("status") != "pass"
        ]
        detail = "; ".join(bad[:6]) or f"{passed}/{total} passed, {failed} failed"
        return f"{side} failed query validation ({detail})"
    seen_queries: set[str] = set()
    duplicate_queries: list[str] = []
    for q in report.get("queries") or []:
        qname = str(q.get("query") or "")
        if qname in seen_queries:
            if qname not in duplicate_queries:
                duplicate_queries.append(qname)
        else:
            seen_queries.add(qname)
    if duplicate_queries:
        return f"{side} reported duplicate queries: {', '.join(duplicate_queries[:6])}"
    if check_simd and not simd_ok:
        simd = report.get("simd") or {}
        issues = [*(simd.get("symmetry_gaps") or []), *(simd.get("errors") or [])]
        return f"{side} failed SIMD audit ({'; '.join(str(i) for i in issues[:4]) or simd.get('status')})"
    if not allow_spill:
        spilled = [
            f"{q['query']} ({q.get('total_spilled_bytes')} B)"
            for q in (report.get("queries") or [])
            if (q.get("total_spilled_bytes") or 0) > 0
        ]
        if spilled:
            return f"{side} spilled to disk: {', '.join(spilled[:6])}"
    return None


# Student's t at 1%, two-sided, by degrees of freedom. More degrees need no more than the last value.
_T_CRITICAL = {2: 9.925, 4: 4.604, 6: 3.707, 8: 3.355, 10: 3.169, 12: 3.055, 14: 2.977, 16: 2.921, 18: 2.878, 20: 2.845}


def _round_total_ms(report: dict[str, Any]) -> float:
    return round(sum(float(q["median_ms"]) for q in report["queries"]), 3)


def _total_change_pct(base_totals: list[float], head_totals: list[float]) -> float:
    base = statistics.mean(base_totals)
    return (statistics.mean(head_totals) / base - 1.0) * 100.0 if base > 0 else 0.0


def _total_verdict(base_totals: list[float], head_totals: list[float], total_regression_pct: float) -> str | None:
    """Whether head is "slower" or "faster" by the threshold and by more than its rounds and those of base scatter.

    The rounds of base are the control. They show what the host does to one and the same build. A second
    build of the same commit would show no more, because it is the same binary.
    """
    rounds = len(base_totals)
    change_pct = _total_change_pct(base_totals, head_totals)
    if rounds < 2 or abs(change_pct) < total_regression_pct:
        return None
    error = math.sqrt((statistics.variance(base_totals) + statistics.variance(head_totals)) / rounds)
    if abs(statistics.mean(head_totals) - statistics.mean(base_totals)) <= _T_CRITICAL.get(2 * rounds - 2, 2.845) * error:
        return None
    return "slower" if change_pct > 0 else "faster"


def compare_round_reports(
    base_rounds: list[dict[str, Any]],
    head_rounds: list[dict[str, Any]],
    *,
    base_sha: str,
    head_sha: str,
    host: str,
    threads: int,
    pinned: bool,
    other_cpus_samples: list[float] | None = None,
    expected_queries: int | None = EXPECTED_TPCH_QUERIES,
    total_regression_pct: float = DEFAULT_TOTAL_REGRESSION_PCT,
    query_regression_pct: float = DEFAULT_QUERY_REGRESSION_PCT,
    query_regression_ms: float = DEFAULT_QUERY_REGRESSION_MS,
    max_other_cpus: float = DEFAULT_MAX_OTHER_CPUS,
    already_validated: bool = False,
    check_simd: bool = True,
    allow_spill: bool = False,
) -> SmokeResult:
    """Aggregate interleaved benchmark reports for base and head into a verdict."""
    if not base_rounds or not head_rounds:
        raise ValueError("base_rounds and head_rounds must both be non-empty")
    if len(base_rounds) != len(head_rounds):
        raise ValueError("base_rounds and head_rounds must have equal length")

    scale = str(
        head_rounds[0].get("scale")
        or base_rounds[0].get("scale")
        or head_rounds[0].get("dataset")
        or base_rounds[0].get("dataset")
        or "?"
    )
    rounds = len(base_rounds)
    max_other = max(other_cpus_samples) if other_cpus_samples else None

    if not already_validated:
        for side_name, side_rounds in (("base", base_rounds), ("head", head_rounds)):
            for report in side_rounds:
                err = _validate_eval_report(
                    report,
                    side_name,
                    expected_queries=expected_queries,
                    check_simd=check_simd,
                    allow_spill=allow_spill,
                )
                if err is not None:
                    return _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=scale,
                        host=host,
                        threads=threads,
                        rounds=rounds,
                        pinned=pinned,
                        side=side_name,
                        phase="eval",
                        detail=err,
                        max_other_cpus=None if max_other is None else round(max_other, 2),
                        simd_ok=True if not check_simd else bool((report.get("summary") or {}).get("simd_ok")),
                    )

    base_by_q: dict[str, list[dict[str, Any]]] = {}
    head_by_q: dict[str, list[dict[str, Any]]] = {}
    order: list[str] = []
    for r in base_rounds:
        for q in r["queries"]:
            name = str(q["query"])
            if name not in base_by_q:
                order.append(name)
            base_by_q.setdefault(name, []).append(q)
    for r in head_rounds:
        for q in r["queries"]:
            head_by_q.setdefault(str(q["query"]), []).append(q)

    base_keys, head_keys = set(base_by_q), set(head_by_q)
    if base_keys != head_keys:
        missing = sorted(base_keys - head_keys)
        extra = sorted(head_keys - base_keys)
        parts = []
        if missing:
            parts.append(f"missing in head: {', '.join(missing)}")
        if extra:
            parts.append(f"extra in head: {', '.join(extra)}")
        return _failed_result(
            base_sha=base_sha,
            head_sha=head_sha,
            scale=scale,
            host=host,
            threads=threads,
            rounds=rounds,
            pinned=pinned,
            side="head",
            phase="eval",
            detail="query set mismatch (" + "; ".join(parts) + ")",
            max_other_cpus=None if max_other is None else round(max_other, 2),
        )

    min_slower_rounds = rounds if rounds <= 2 else (rounds // 2) + 1
    comparisons: list[QueryComparison] = []
    regressed: list[str] = []
    improved: list[str] = []
    base_peak = 0
    head_peak = 0
    max_spilled = 0
    for qname in order:
        b_list = base_by_q[qname]
        h_list = head_by_q[qname]
        b_med = statistics.median(float(x["median_ms"]) for x in b_list)
        h_med = statistics.median(float(x["median_ms"]) for x in h_list)
        d_ms = h_med - b_med
        d_pct = (d_ms / b_med * 100.0) if b_med > 0 else 0.0
        b_mem = max(int(x.get("peak_working_bytes") or 0) for x in b_list)
        h_mem = max(int(x.get("peak_working_bytes") or 0) for x in h_list)
        max_spilled = max(max_spilled, *(int(x.get("total_spilled_bytes") or 0) for x in h_list))
        base_peak = max(base_peak, b_mem)
        head_peak = max(head_peak, h_mem)
        slower_rounds = sum(1 for b, h in zip(b_list, h_list) if float(h["median_ms"]) > float(b["median_ms"]))
        faster_rounds = sum(1 for b, h in zip(b_list, h_list) if float(h["median_ms"]) < float(b["median_ms"]))
        comparisons.append(
            QueryComparison(
                query=qname,
                base_ms=round(b_med, 3),
                head_ms=round(h_med, 3),
                delta_ms=round(d_ms, 3),
                delta_pct=round(d_pct, 2),
                base_peak_bytes=b_mem,
                head_peak_bytes=h_mem,
                slower_rounds=slower_rounds,
                faster_rounds=faster_rounds,
                total_rounds=rounds,
            )
        )
        if d_pct > query_regression_pct and d_ms > query_regression_ms and slower_rounds >= min_slower_rounds:
            regressed.append(qname)
        elif d_pct < -query_regression_pct and d_ms < -query_regression_ms and faster_rounds >= min_slower_rounds:
            improved.append(qname)

    base_round_totals = [_round_total_ms(rep) for rep in base_rounds]
    head_round_totals = [_round_total_ms(rep) for rep in head_rounds]
    # The comment gives the change that the verdict is about, so both come from the same means.
    base_total = statistics.mean(base_round_totals)
    head_total = statistics.mean(head_round_totals)
    total_delta_ms = head_total - base_total
    total_delta_pct = _total_change_pct(base_round_totals, head_round_totals)
    total_status = _total_verdict(base_round_totals, head_round_totals, total_regression_pct)
    machine_other = [r["machine_other_cpus"] for r in (*base_rounds, *head_rounds) if r.get("machine_other_cpus") is not None]

    if max_other is not None and max_other > max_other_cpus:
        status = "inconclusive"
    elif total_status == "slower" or regressed:
        status = "slower"
    elif total_status == "faster" or improved:
        status = "faster"
    else:
        status = "no_regression"

    head_summary = head_rounds[-1].get("summary") or {}
    return SmokeResult(
        status=status,
        base_sha=base_sha,
        head_sha=head_sha,
        scale=scale,
        host=host,
        threads=threads,
        rounds=rounds,
        pinned=pinned,
        max_other_cpus=None if max_other is None else round(max_other, 2),
        machine_other_cpus=round(statistics.mean(machine_other), 1) if machine_other else None,
        base_total_ms=round(base_total, 3),
        head_total_ms=round(head_total, 3),
        total_delta_ms=round(total_delta_ms, 3),
        total_delta_pct=round(total_delta_pct, 2),
        total_status=total_status,
        base_peak_bytes=base_peak,
        head_peak_bytes=head_peak,
        base_round_totals_ms=base_round_totals,
        head_round_totals_ms=head_round_totals,
        queries=comparisons,
        regressed_queries=regressed,
        improved_queries=improved,
        passed_count=int(head_summary.get("passed") or len(comparisons)),
        total_count=int(head_summary.get("total") or len(comparisons)),
        simd_ok=True if not check_simd else bool(head_summary.get("simd_ok", True)),
        max_spilled_bytes=max_spilled,
    )


def _combine_suite_results(tpch: SmokeResult, clickbench: SmokeResult) -> SmokeResult:
    """Merge a TPC-H SmokeResult and a ClickBench SmokeResult into a combined verdict."""
    other_vals = [x for x in (tpch.max_other_cpus, clickbench.max_other_cpus) if x is not None]
    max_other = round(max(other_vals), 2) if other_vals else None
    if clickbench.status == "failed":
        detail = f"ClickBench: {clickbench.failure_detail}" if clickbench.failure_detail else "ClickBench failed"
        return replace(
            tpch,
            status="failed",
            failure_side=clickbench.failure_side,
            failure_phase=clickbench.failure_phase,
            failure_detail=detail,
            max_other_cpus=max_other,
            clickbench=clickbench,
        )
    if clickbench.status == "inconclusive":
        return replace(tpch, status="inconclusive", max_other_cpus=max_other, clickbench=clickbench)
    if "slower" in (tpch.status, clickbench.status):
        status = "slower"
    elif "faster" in (tpch.status, clickbench.status):
        status = "faster"
    else:
        status = "no_regression"
    return replace(tpch, status=status, max_other_cpus=max_other, clickbench=clickbench)


def compare_small_queries(base: list[dict[str, Any]], head: list[dict[str, Any]]) -> SmallQueries:
    """Compare the reports of benchmarks/small_queries.py, one for each round.

    Head is compared with base within each round. A processor can get 40% faster in the middle of these rounds, as soon as
    it has been busy for some time, and then the median over all rounds of one side can be a slow round, and that of the
    other a fast one.
    """

    def compare(threads: str, query: str, part: str) -> tuple[float, float]:
        rounds = [(b[threads][query][part], h[threads][query][part]) for b, h in zip(base, head, strict=True)]
        return statistics.median(before for before, _ in rounds), statistics.median(after / before for before, after in rounds)

    def percent(ratio: float) -> float:
        return round((ratio - 1.0) * 100.0, 2)

    queries, plan, run = [], [], []
    for threads in base[0]:
        for query in base[0][threads]:
            plan_us, plan_ratio = compare(threads, query, "plan")
            run_us, run_ratio = compare(threads, query, "run")
            queries.append(SmallQuery(query, int(threads), plan_us, percent(plan_ratio), run_us, percent(run_ratio)))
            plan.append(plan_ratio)
            run.append(run_ratio)
    return SmallQueries(queries, percent(statistics.geometric_mean(plan)), percent(statistics.geometric_mean(run)))


def _with_small_queries(result: SmokeResult, small: SmallQueries | None) -> SmokeResult:
    if small is None:
        return result
    status = result.status
    if small.status == "slower" and status in ("no_regression", "faster"):
        status = "slower"
    elif small.status == "faster" and status == "no_regression":
        status = "faster"
    return replace(result, status=status, small_queries=small)


def scrub_text(text: str, *, redact_paths: list[Path] | None = None) -> str:
    """Redact local filesystem paths and neutralize GitHub @mentions before posting."""
    cleaned = text
    candidates = [*(redact_paths or []), Path.home()]
    seen: set[str] = set()
    # Redact longer paths first so prefixes do not partially match nested paths.
    for path in sorted((str(p.resolve()) for p in candidates), key=len, reverse=True):
        if path and path != "/" and path not in seen:
            seen.add(path)
            cleaned = cleaned.replace(path, "<path>")
    return _MENTION_RE.sub("@\u200b\\1", cleaned)


def _fmt_sec(ms: float) -> str:
    return f"{ms / 1000.0:.2f} s"


def _fmt_abs_ms(ms: float) -> str:
    abs_ms = abs(ms)
    if abs_ms >= 1000.0:
        return f"{abs_ms / 1000.0:.2f} s"
    return f"{abs_ms:.0f} ms"


def _fmt_change(pct: float, *, more: str = "slower", less: str = "faster") -> str:
    """A head-against-base percentage in words, so that no reader has to know what the sign means."""
    if abs(pct) < 0.05:
        return "no change"
    return f"{abs(pct):.1f}% {more if pct > 0 else less}"


def _fmt_query_change(q: QueryComparison) -> str:
    change = _fmt_change(q.delta_pct)
    return change if change == "no change" else f"{change} ({_fmt_abs_ms(q.delta_ms)})"


def _fmt_headline(result: SmokeResult) -> str:
    """The verdict and the totals of a finished comparison, for the comment's first line.

    One regressed query makes `status` "slower" even when the totals are faster. The headline
    says which of the two it is, and gives each total as "faster" or "slower" in words.
    """
    cb = result.clickbench
    suites = [("TPC-H", result)] + ([("ClickBench", cb)] if cb is not None else [])
    measured = [(name, s, s.total_delta_pct) for name, s in suites if s.total_delta_pct is not None]
    flagged_slower = sum(len(s.regressed_queries) for _, s, _ in measured)
    flagged_faster = sum(len(s.improved_queries) for _, s, _ in measured)
    small = result.small_queries.status if result.small_queries is not None else None
    # Only a suite's own total counts here. In a combined result the TPC-H `status` is the
    # verdict of both suites, so it says nothing about the TPC-H total.
    if any(s.total_status == "slower" for _, s, _ in measured):
        verdict = "slower"
    elif flagged_slower:
        verdict = f"{flagged_slower} quer{'y' if flagged_slower == 1 else 'ies'} slower"
    elif any(s.total_status == "faster" for _, s, _ in measured):
        verdict = "faster"
    elif flagged_faster:
        verdict = f"{flagged_faster} quer{'y' if flagged_faster == 1 else 'ies'} faster"
    elif result.status == "faster" and small != "faster":
        verdict = "faster"
    else:
        verdict = "no regression"
    if small == "slower":
        verdict = f"{verdict}, small queries slower" if verdict.endswith("slower") else "small queries slower"
    elif small == "faster" and verdict == "no regression":
        verdict = "small queries faster"
    if cb is None:
        totals = [f"total {_fmt_change(pct)}" for _, _, pct in measured]
    else:
        totals = [f"{name} total {_fmt_change(pct)}" for name, _, pct in measured]
    return f"{verdict} ({', '.join(totals)})" if totals else verdict


def _fmt_noise(result: SmokeResult) -> list[str]:
    """What the host did by itself: how far the rounds of one and the same build lie apart, and who else was busy."""
    suites = [("TPC-H", result)] + ([("ClickBench", result.clickbench)] if result.clickbench is not None else [])
    parts = [
        f"{(max(s.base_round_totals_ms) / min(s.base_round_totals_ms) - 1.0) * 100.0:.1f}% ({name})"
        for name, s in suites if len(s.base_round_totals_ms) > 1 and min(s.base_round_totals_ms) > 0
    ]
    if not parts:
        return []
    busy = [s.machine_other_cpus for _, s in suites if s.machine_other_cpus is not None]
    machine = f"; other work kept {statistics.mean(busy):.1f} CPUs of the whole machine busy" if busy else ""
    return [f"- **Noise:** rounds of the base lie up to {' and '.join(parts)} apart{machine}"]


def _render_small_queries(small: SmallQueries | None) -> list[str]:
    if small is None:
        return []
    noise = f" (no verdict: other work kept {small.noise_cpus:.1f} CPUs busy)" if small.noise_cpus is not None else ""
    lines = [
        f"- **Small queries:** plan {_fmt_change(small.plan_pct)}, run {_fmt_change(small.run_pct)}{noise}",
        "",
        f"<details><summary>{len({q.query for q in small.queries})} queries over 1,000 rows, in µs</summary>",
        "",
        "| Query | Threads | Plan, base | Head | Run, base | Head |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for q in small.queries:
        lines.append(
            f"| {q.query} | {q.threads} | {q.plan_us:.1f} | {_fmt_change(q.plan_pct)} | {q.run_us:.1f} | {_fmt_change(q.run_pct)} |"
        )
    return [*lines, "", "</details>", ""]


def _fmt_mib(num_bytes: int) -> str:
    return f"{num_bytes / (1024 * 1024):,.0f} MiB"


def _render_failure_lines(
    result: SmokeResult,
    *,
    redact_paths: list[Path] | None = None,
) -> list[str]:
    lines: list[str] = []
    side = result.failure_side or "head"
    phase = result.failure_phase or "run"
    lines.append(f"- **Failure:** `{side}` failed during `{phase}`")
    if result.failure_detail:
        safe_detail = scrub_text(result.failure_detail.strip(), redact_paths=redact_paths)
        detail_lines = safe_detail.splitlines()
        if len(detail_lines) == 1:
            lines.append(f"- **Detail:** `{detail_lines[0].replace('`', chr(39))}`")
        else:
            fence = "~~~~"
            while any(fence in line for line in detail_lines[-40:]):
                fence += "~"
            lines.append("")
            lines.append("<details><summary>Error output</summary>")
            lines.append("")
            lines.append(f"{fence}text")
            lines.extend(detail_lines[-40:])
            lines.append(fence)
            lines.append("</details>")
    return lines


def _render_suite_metrics(
    suite: SmokeResult,
    *,
    mover_pct: float,
    mover_ms: float,
    redact_paths: list[Path] | None,
    is_clickbench: bool = False,
    heading_level: str = "####",
) -> list[str]:
    lines: list[str] = []
    if suite.status == "failed":
        lines.extend(_render_failure_lines(suite, redact_paths=redact_paths))
        return lines
    if suite.status == "inconclusive" and suite.base_total_ms is None:
        lines.append("- **Detail:** aborted early after background CPU load on the pinned cores exceeded the noise threshold.")
        return lines

    if suite.base_total_ms is not None and suite.head_total_ms is not None:
        assert suite.total_delta_ms is not None and suite.total_delta_pct is not None
        change = _fmt_change(suite.total_delta_pct)
        if change != "no change":
            change = f"{_fmt_abs_ms(suite.total_delta_ms)} / {change}"
        mean_of = f"{suite.builds} builds each" if suite.base_build_totals_ms else "the rounds"
        lines.append(
            f"- **Total, mean of {mean_of}:** {_fmt_sec(suite.base_total_ms)} -> {_fmt_sec(suite.head_total_ms)} (**{change}**)"
        )
    for name, base_ms, head_ms in (
        ("Build totals", suite.base_build_totals_ms, suite.head_build_totals_ms),
        ("Round totals of the first builds" if suite.builds > 1 else "Round totals", suite.base_round_totals_ms, suite.head_round_totals_ms),
    ):
        if base_ms and head_ms:
            base_r, head_r = (", ".join(_fmt_sec(x) for x in side) for side in (base_ms, head_ms))
            lines.append(f"- **{name}:** base `[{base_r}]` vs head `[{head_r}]`")
    if suite.builds > 1:
        lines.append(
            f"- **Builds:** the first pair of builds differed by more than a limit. So base and head were each built "
            f"{suite.builds} times with their code at other addresses, which alone can change times by up to 3%. "
            f"The verdict is about the mean over these builds."
        )
    if suite.base_peak_bytes is not None and suite.head_peak_bytes is not None:
        mem_pct = (
            ((suite.head_peak_bytes - suite.base_peak_bytes) / suite.base_peak_bytes * 100.0)
            if suite.base_peak_bytes > 0
            else 0.0
        )
        lines.append(
            f"- **Peak working memory:** {_fmt_mib(suite.base_peak_bytes)} -> "
            f"{_fmt_mib(suite.head_peak_bytes)} ({_fmt_change(mem_pct, more='more', less='less')})"
        )
    if is_clickbench:
        spill_text = f"{_fmt_mib(suite.max_spilled_bytes)} spill" if suite.max_spilled_bytes > 0 else "0 spill"
        lines.append(f"- **Checks:** {suite.passed_count}/{suite.total_count} golden answers pass, {spill_text}")
    else:
        lines.append(
            f"- **Checks:** {suite.passed_count}/{suite.total_count} golden answers pass, "
            f"SIMD audit {'pass' if suite.simd_ok else 'fail'}, {suite.max_spilled_bytes} spill"
        )
    suffix = f" (mean of {suite.builds} builds each)" if suite.builds > 1 else ""
    if suite.regressed_queries:
        lines.append(f"- **Queries flagged slower:** {', '.join(suite.regressed_queries)}{suffix}")
    if suite.unconfirmed_queries:
        lines.append(
            f"- **Cleared by more builds:** {', '.join(suite.unconfirmed_queries)} "
            f"(within the limits in the mean of {suite.builds} builds each)"
        )
    if suite.improved_queries:
        lines.append(f"- **Queries flagged faster:** {', '.join(suite.improved_queries)}{suffix}")

    movers = [
        q for q in suite.queries if abs(q.delta_pct) >= mover_pct and abs(q.delta_ms) >= mover_ms
    ]
    movers.sort(key=lambda q: q.delta_pct, reverse=True)
    if movers:
        lines.extend([
            "",
            f"{heading_level} Queries moving >= {mover_pct:g}% (and >= {mover_ms:g} ms)",
            "",
            "| Query | Base | Head | Change |",
            "| --- | ---: | ---: | ---: |",
        ])
        for q in movers:
            lines.append(
                f"| {q.query} | {_fmt_sec(q.base_ms)} | {_fmt_sec(q.head_ms)} | {_fmt_query_change(q)} |"
            )

    if suite.queries:
        label_prefix = "ClickBench " if is_clickbench else ""
        lines.extend([
            "",
            f"<details><summary>All {len(suite.queries)} {label_prefix}queries</summary>",
            "",
            "| Query | Base | Head | Change | Peak mem |",
            "| --- | ---: | ---: | ---: | ---: |",
        ])
        for q in suite.queries:
            lines.append(
                f"| {q.query} | {_fmt_sec(q.base_ms)} | {_fmt_sec(q.head_ms)} | "
                f"{_fmt_query_change(q)} | {_fmt_mib(q.head_peak_bytes)} |"
            )
        lines.append("")
        lines.append("</details>")
    return lines


def render_comment(
    result: SmokeResult,
    *,
    mover_pct: float = DEFAULT_MOVER_PCT,
    mover_ms: float = DEFAULT_MOVER_MS,
    redact_paths: list[Path] | None = None,
) -> str:
    """Render the PR smoke comment Markdown."""
    verdict_labels = {
        "no_regression": "no regression",
        "slower": "slower",
        "faster": "faster",
        "inconclusive": "inconclusive (noisy host)",
        "busy": "deferred (busy host)",
        "failed": "failed",
    }
    label = verdict_labels.get(result.status, result.status)
    pin_text = f"{result.threads} pinned physical cores" if result.pinned else f"{result.threads} threads (unpinned)"
    bg_text = f", bg CPU {result.max_other_cpus:.2f}" if result.max_other_cpus is not None else ", bg CPU unmonitored"
    if result.base_label:
        if result.merged_sha:
            rev_text = f"`{result.head_sha[:8]}` merged into `{result.base_label}` (`{result.base_sha[:8]}`)"
        else:
            rev_text = f"`{result.head_sha[:8]}` vs `{result.base_label}` (`{result.base_sha[:8]}`)"
    else:
        rev_text = f"`{result.head_sha[:8]}` vs `{result.base_sha[:8]}`"

    # A run that compared nothing, or that the host made unusable, keeps its plain label.
    headline = label if result.status in ("failed", "busy", "inconclusive") else _fmt_headline(result)
    cb = result.clickbench
    if cb is None:
        lines = [
            COMMENT_MARKER,
            f"### TPC-H smoke (SF {result.scale}, {result.threads}t): {headline}",
            "",
            f"{rev_text} on `{result.host}` "
            f"({pin_text}, {result.rounds} interleaved round{'s' if result.rounds != 1 else ''}{bg_text})",
            "",
        ]
        if result.harness_modified_note:
            lines.append("- **Note:** this PR modifies `benchmarks/tpch/`; both revisions ran with the baseline runner's queries.")
        if result.status == "busy":
            lines.append("- **Detail:** deferred because other processes kept the pinned cores busy.")
            return "\n".join(lines) + "\n"
        lines.extend(_fmt_noise(result))
        lines.extend(_render_small_queries(result.small_queries))
        lines.extend(
            _render_suite_metrics(
                result, mover_pct=mover_pct, mover_ms=mover_ms, redact_paths=redact_paths, is_clickbench=False
            )
        )
        return "\n".join(lines) + "\n"

    # Combined TPC-H + ClickBench comment.
    if headline == label:
        summary_parts: list[str] = []
        if result.total_delta_pct is not None:
            summary_parts.append(f"TPC-H total {_fmt_change(result.total_delta_pct)}")
        if cb.total_delta_pct is not None:
            summary_parts.append(f"ClickBench total {_fmt_change(cb.total_delta_pct)}")
        elif cb.status in ("failed", "inconclusive"):
            summary_parts.append(f"ClickBench {verdict_labels.get(cb.status, cb.status)}")
        if summary_parts:
            headline = f"{label} ({', '.join(summary_parts)})"
    lines = [
        COMMENT_MARKER,
        f"### PR smoke (TPC-H SF {result.scale} + ClickBench, {result.threads}t): {headline}",
        "",
        f"{rev_text} on `{result.host}` ({pin_text}{bg_text})",
        "",
    ]
    if result.harness_modified_note:
        lines.append("- **Note:** this PR modifies `benchmarks/tpch/`; both revisions ran with the baseline runner's queries.")
    if cb.harness_modified_note:
        lines.append("- **Note:** this PR modifies `benchmarks/clickbench/`; both revisions ran with the baseline runner's queries.")
    lines.extend(_fmt_noise(result))
    lines.extend(_render_small_queries(result.small_queries))

    tpch_section = replace(result, status="no_regression" if result.status == "failed" and result.base_total_ms is not None else result.status)
    lines.extend([
        "",
        f"#### TPC-H (SF {result.scale}, {result.rounds} interleaved round{'s' if result.rounds != 1 else ''})",
        "",
    ])
    lines.extend(
        _render_suite_metrics(
            tpch_section,
            mover_pct=mover_pct,
            mover_ms=mover_ms,
            redact_paths=redact_paths,
            is_clickbench=False,
            heading_level="#####",
        )
    )

    lines.extend([
        "",
        f"#### ClickBench ({cb.scale}, {cb.rounds} interleaved round{'s' if cb.rounds != 1 else ''})",
        "",
    ])
    lines.extend(
        _render_suite_metrics(
            cb,
            mover_pct=mover_pct,
            mover_ms=mover_ms,
            redact_paths=redact_paths,
            is_clickbench=True,
            heading_level="#####",
        )
    )
    return "\n".join(lines) + "\n"


def _sandboxed_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Minimal allowlisted environment for child build, git, and eval processes.

    Strips GitHub credentials, outer virtual environments, UV_PROJECT_ENVIRONMENT,
    PYTHONPATH, and PYTHONHOME so worktrees stay isolated from the poller.
    """
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        if key in _ALLOWED_ENV_EXACT or key.startswith("CCACHE_"):
            env[key] = value
    raw_path = os.environ.get("PATH", "")
    if raw_path:
        script_bin = str((Path(sys.prefix) / "bin").resolve())
        parts = [p for p in raw_path.split(os.pathsep) if p and str(Path(p).resolve()) != script_bin]
        env["PATH"] = os.pathsep.join(parts)
    if extra:
        env.update(extra)
    return env


def _isolated_git_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    base_extra = {
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    if extra:
        base_extra.update(extra)
    return _sandboxed_env(base_extra)


def _git_env_with_token(token: str | None, tmpdir: Path) -> dict[str, str]:
    if not token:
        return _isolated_git_env()
    askpass = tmpdir / "git-askpass.sh"
    askpass.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        '  *Username*) printf "%s\\n" "x-access-token" ;;\n'
        '  *) printf "%s\\n" "$QUIXOTE_GIT_TOKEN" ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    os.chmod(askpass, 0o700)
    return _isolated_git_env({
        "GIT_ASKPASS": str(askpass),
        "QUIXOTE_GIT_TOKEN": token,
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "credential.helper",
        "GIT_CONFIG_VALUE_0": "",
    })


def _git_cmd(*args: str) -> list[str]:
    return ["git", "-c", "core.hooksPath=/dev/null", *args]


def _terminate_process_group(proc: subprocess.Popen[str], grace_seconds: float = 5.0) -> None:
    """Gracefully terminate a session leader's process group so Ninja stops child jobs, then force kill."""
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.communicate(timeout=grace_seconds)
    except (subprocess.TimeoutExpired, BaseException):
        pass
    # Always force-kill the process group in case the wrapper exited while a silent descendant survived.
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    if proc.poll() is None:
        proc.communicate()


def _run_checked(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(proc)
        raise TimeoutError(f"command timed out after {timeout:g}s: {' '.join(cmd)}") from exc
    except BaseException:
        _terminate_process_group(proc)
        raise
    if proc.returncode != 0:
        tail = "\n".join((out or "").splitlines()[-40:])
        raise RuntimeError(f"command exited {proc.returncode}: {' '.join(cmd)}\n{tail}")
    return subprocess.CompletedProcess(cmd, proc.returncode, out, "")


def ensure_repo_clone(repo_dir: Path, repo_slug: str, token: str | None) -> None:
    if (repo_dir / ".git").exists():
        return
    repo_dir.parent.mkdir(parents=True, exist_ok=True)
    url = f"https://github.com/{repo_slug}.git"
    with tempfile.TemporaryDirectory() as tmp:
        env = _git_env_with_token(token, Path(tmp))
        _run_checked(_git_cmd("clone", "--no-checkout", url, str(repo_dir)), cwd=repo_dir.parent, env=env, timeout=600)


def fetch_pr_commits(
    repo_dir: Path,
    *,
    base_ref: str,
    pr_number: int,
    expected_head_sha: str,
    token: str | None,
) -> tuple[str, str]:
    """Fetch base branch and PR head, verify the exact head SHA, and build a post-merge commit.

    Returns `(base_sha, eval_head_sha)` where `base_sha` is the current tip of
    `origin/<base_ref>` and `eval_head_sha` is either `expected_head_sha` (when
    already up to date with `base_sha`) or a local merge commit combining
    `base_sha` and `expected_head_sha` pinned under `refs/smoke/pr/<pr_number>`.
    """
    with tempfile.TemporaryDirectory() as tmp:
        env = _git_env_with_token(token, Path(tmp))
        _run_checked(
            _git_cmd(
                "fetch",
                "--no-tags",
                "origin",
                f"+refs/heads/{base_ref}:refs/remotes/origin/{base_ref}",
                f"+refs/pull/{pr_number}/head:refs/remotes/origin/pr/{pr_number}",
            ),
            cwd=repo_dir,
            env=env,
            timeout=300,
        )
    git_env = _isolated_git_env()
    fetched = _run_checked(
        _git_cmd("rev-parse", "--verify", "--end-of-options", f"refs/remotes/origin/pr/{pr_number}^{{commit}}"),
        cwd=repo_dir,
        env=git_env,
    ).stdout.strip()
    if fetched != expected_head_sha:
        raise HeadMovedError(f"PR #{pr_number} head moved during fetch: expected {expected_head_sha}, got {fetched}")
    base_sha = _run_checked(
        _git_cmd("rev-parse", "--verify", "--end-of-options", f"refs/remotes/origin/{base_ref}^{{commit}}"),
        cwd=repo_dir,
        env=git_env,
    ).stdout.strip()

    # If the PR already contains origin/<base_ref>, benchmark head directly without a synthetic merge commit.
    is_anc = subprocess.run(
        _git_cmd("merge-base", "--is-ancestor", base_sha, expected_head_sha),
        cwd=repo_dir,
        env=git_env,
        capture_output=True,
        text=True,
        check=False,
    )
    if is_anc.returncode == 0:
        return base_sha, expected_head_sha
    if is_anc.returncode not in (0, 1):
        raise RuntimeError(f"git merge-base --is-ancestor failed ({is_anc.returncode}): {is_anc.stderr.strip()}")

    merge_proc = subprocess.Popen(
        _git_cmd("merge-tree", "--write-tree", "--no-messages", base_sha, expected_head_sha),
        cwd=repo_dir,
        env=git_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        merge_out, merge_err = merge_proc.communicate(timeout=120.0)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(merge_proc)
        raise TimeoutError("git merge-tree timed out") from exc
    except BaseException:
        _terminate_process_group(merge_proc)
        raise

    if merge_proc.returncode == 1:
        detail = (merge_out or merge_err).strip().splitlines()
        summary = "; ".join(line.strip() for line in detail[:4] if line.strip())
        raise MergeConflictError(
            f"PR #{pr_number} ({expected_head_sha[:8]}) conflicts with origin/{base_ref} ({base_sha[:8]}): {summary}",
            base_sha=base_sha,
        )
    if merge_proc.returncode != 0:
        raise RuntimeError(
            f"git merge-tree failed ({merge_proc.returncode}): {(merge_err or merge_out).strip()}"
        )
    tree_oid = merge_out.splitlines()[0].strip()
    commit_env = {
        **git_env,
        "GIT_AUTHOR_NAME": "quixote-smoke",
        "GIT_AUTHOR_EMAIL": "quixote-smoke@localhost",
        "GIT_AUTHOR_DATE": "1970-01-01T00:00:00Z",
        "GIT_COMMITTER_NAME": "quixote-smoke",
        "GIT_COMMITTER_EMAIL": "quixote-smoke@localhost",
        "GIT_COMMITTER_DATE": "1970-01-01T00:00:00Z",
    }
    merged_sha = _run_checked(
        _git_cmd(
            "commit-tree",
            tree_oid,
            "-p",
            base_sha,
            "-p",
            expected_head_sha,
            "-m",
            f"Smoke merge PR #{pr_number} ({expected_head_sha[:8]}) into {base_ref} ({base_sha[:8]})",
        ),
        cwd=repo_dir,
        env=commit_env,
    ).stdout.strip()
    _run_checked(
        _git_cmd("update-ref", f"refs/smoke/pr/{pr_number}", merged_sha),
        cwd=repo_dir,
        env=git_env,
    )
    return base_sha, merged_sha


def _tool_version_line(executable: str) -> str:
    path = shutil.which(executable)
    if not path:
        return "missing"
    proc = subprocess.run([path, "--version"], capture_output=True, text=True, check=False)
    first = (proc.stdout or proc.stderr).splitlines()
    return first[0].strip() if first else "unknown"


def _build_stamp(sha: str, shift: int = 0) -> str:
    payload = {
        "sha": sha,
        "shift": shift,
        "opt_flags": OPT_FLAGS,
        "compiler": _tool_version_line("c++"),
        "cmake": _tool_version_line("cmake"),
        "ccache": bool(shutil.which("ccache")),
    }
    return json.dumps(payload, sort_keys=True)


def _git_common_dir(path: Path, git_env: dict[str, str]) -> Path | None:
    try:
        out = _run_checked(
            _git_cmd("rev-parse", "--path-format=absolute", "--git-common-dir"),
            cwd=path,
            env=git_env,
        ).stdout.strip()
    except Exception:
        return None
    return Path(out).resolve() if out else None


def _worktree_matches_repo(repo_dir: Path, worktree_dir: Path, git_env: dict[str, str]) -> bool:
    if not (worktree_dir / ".git").exists():
        return False
    repo_common = _git_common_dir(repo_dir, git_env)
    wt_common = _git_common_dir(worktree_dir, git_env)
    return repo_common is not None and wt_common is not None and repo_common == wt_common


def _clear_stale_worktree_registration(common_dir: Path, worktree_dir: Path) -> None:
    """Remove only the admin entry in `common_dir/worktrees` pointing at `worktree_dir`."""
    wt_admin_root = common_dir / "worktrees"
    if not wt_admin_root.is_dir():
        return
    target_gitfile = worktree_dir.resolve() / ".git"
    for entry in wt_admin_root.iterdir():
        gitdir_file = entry / "gitdir"
        if not gitdir_file.is_file():
            continue
        try:
            recorded = Path(gitdir_file.read_text(encoding="utf-8").strip()).resolve()
        except OSError:
            continue
        if recorded == target_gitfile:
            shutil.rmtree(entry, ignore_errors=True)


def _remove_mismatched_worktree(worktree_dir: Path, git_env: dict[str, str]) -> None:
    """Unregister a replaced worktree from its owning repository and delete its directory."""
    if not worktree_dir.exists():
        return
    owner_common = _git_common_dir(worktree_dir, git_env) if (worktree_dir / ".git").exists() else None
    if owner_common is not None:
        try:
            _run_checked(
                _git_cmd(f"--git-dir={owner_common}", "worktree", "remove", "--force", str(worktree_dir)),
                cwd=worktree_dir.parent,
                env=git_env,
            )
            if not worktree_dir.exists():
                return
        except Exception:
            pass
    shutil.rmtree(worktree_dir)
    if owner_common is not None:
        _clear_stale_worktree_registration(owner_common, worktree_dir)


def prepare_worktree_and_build(
    repo_dir: Path,
    worktree_dir: Path,
    build_dir: Path,
    sha: str,
    *,
    shift: int = 0,
    build_jobs: int | None = None,
    build_timeout: float = 1800.0,
    prune_worktrees: bool = False,
) -> None:
    """Checkout `sha` in a worktree and build Quixote with -O2 -g0 -DNDEBUG using uv.

    `shift` moves the code by that many bytes; see BUILD_SHIFTS.
    """
    stamp_file = build_dir / ".built-stamp.json"
    expected_stamp = _build_stamp(sha, shift)
    worktree_dir.parent.mkdir(parents=True, exist_ok=True)
    build_dir.parent.mkdir(parents=True, exist_ok=True)
    git_env = _isolated_git_env()

    if not _worktree_matches_repo(repo_dir, worktree_dir, git_env):
        _remove_mismatched_worktree(worktree_dir, git_env)
        if prune_worktrees:
            _run_checked(_git_cmd("worktree", "prune"), cwd=repo_dir, env=git_env)
        else:
            repo_common = _git_common_dir(repo_dir, git_env)
            if repo_common is not None:
                _clear_stale_worktree_registration(repo_common, worktree_dir)
        _run_checked(_git_cmd("worktree", "add", "--detach", str(worktree_dir), sha), cwd=repo_dir, env=git_env)
    else:
        current = _run_checked(
            _git_cmd("rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"),
            cwd=worktree_dir,
            env=git_env,
        ).stdout.strip()
        venv_python = worktree_dir / ".venv" / "bin" / "python"
        if (
            current == sha
            and venv_python.exists()
            and stamp_file.exists()
            and stamp_file.read_text(encoding="utf-8").strip() == expected_stamp
        ):
            return
        _run_checked(_git_cmd("checkout", "--force", "--detach", sha), cwd=worktree_dir, env=git_env)
        _run_checked(_git_cmd("clean", "-fdx", "-e", ".venv", "-e", "build"), cwd=worktree_dir, env=git_env)

    if shift:
        source = worktree_dir / SHIFTED_SOURCE
        if not source.is_file():
            raise BuildPhaseError("infra", f"there is no {SHIFTED_SOURCE} to shift the code with")
        with source.open("a", encoding="utf-8") as text:
            text.write(f'\nasm(".text\\n.skip {shift}, 0x90\\n");\n')

    # Clear previous build directory so stale CMake cache entries and orphaned
    # object files cannot affect builds or simd_audit.py.
    if build_dir.exists():
        shutil.rmtree(build_dir)
    build_dir.mkdir(parents=True, exist_ok=True)

    jobs = build_jobs if build_jobs is not None else min(DEFAULT_THREADS, os.cpu_count() or 4)
    env = _sandboxed_env({"CMAKE_BUILD_PARALLEL_LEVEL": str(max(1, jobs))})
    has_ccache = bool(shutil.which("ccache", path=env.get("PATH")))
    if has_ccache:
        # Normalize paths to the worktree root so base and head worktrees share ccache hits.
        env["CCACHE_BASEDIR"] = str(worktree_dir.resolve())
        env["CCACHE_NOHASHDIR"] = "1"
        env["CCACHE_COMPILERCHECK"] = "content"
        env.setdefault("CCACHE_MAXSIZE", "8GiB")

    try:
        _run_checked(
            ["uv", "sync", "--managed-python", "--locked", "--no-install-project", "--group", "dev", "--group", "interop"],
            cwd=worktree_dir,
            env=env,
            timeout=600,
        )
    except TimeoutError as exc:
        raise BuildPhaseError("timeout", str(exc)) from exc
    except Exception as exc:
        raise BuildPhaseError("env", str(exc)) from exc

    install_cmd = [
        "uv",
        "pip",
        "install",
        "--python",
        ".venv",
        "--no-build-isolation",
        "--no-deps",
        "--reinstall-package",
        "quixote-engine",
        ".",
        "-C",
        f"build-dir={build_dir.resolve()}",
        "-C",
        "cmake.build-type=Release",
        "-C",
        f"cmake.define.CMAKE_CXX_FLAGS_RELEASE={OPT_FLAGS}",
        "-C",
        f"cmake.define.CMAKE_C_FLAGS_RELEASE={OPT_FLAGS}",
    ]
    if has_ccache:
        install_cmd.extend([
            "-C",
            "cmake.define.CMAKE_C_COMPILER_LAUNCHER=ccache",
            "-C",
            "cmake.define.CMAKE_CXX_COMPILER_LAUNCHER=ccache",
        ])
    if os.name == "posix" and shutil.which("nice"):
        install_cmd = ["nice", "-n", "10", *install_cmd]

    try:
        _run_checked(install_cmd, cwd=worktree_dir, env=env, timeout=build_timeout)
    except TimeoutError as exc:
        raise BuildPhaseError("timeout", str(exc)) from exc
    except Exception as exc:
        raise BuildPhaseError("build", str(exc)) from exc

    stamp_file.write_text(expected_stamp + "\n", encoding="utf-8")


def _other_cpus(cpus: list[int], busy_before: float | None, own: float, wall: float) -> float | None:
    """CPUs among `cpus`, or of the whole machine for an empty list, that others kept busy since `busy_before`."""
    busy_after = tpch_cpus.busy_cpu_seconds(cpus)
    if busy_before is None or busy_after is None:
        return None
    return max(0.0, busy_after - busy_before - own) / wall


def _run_eval_once(
    worktree_dir: Path,
    build_dir: Path,
    data_dir: Path,
    out_path: Path,
    *,
    trusted_eval_script: Path,
    threads: int,
    io_threads: int,
    runs_per_round: int,
    memory_limit: str,
    query_memory_limit: str,
    pinned_cpus: list[int],
    numa_node: int,
    eval_timeout: float,
    queries: str | None = None,
    no_warmup: bool = False,
) -> tuple[dict[str, Any], float | None]:
    watched = tpch_cpus.monitored_cpus(pinned_cpus)
    venv_dir = (worktree_dir / ".venv").resolve()
    cmd = [
        "uv",
        "run",
        "--no-project",
        "--active",
        "python",
        str(trusted_eval_script.resolve()),
        "--data-dir",
        str(data_dir.resolve()),
        "--mode",
        "benchmark",
        "--require-all",
        "--skip-hash-check",
        "--threads",
        str(threads),
        "--io-threads",
        str(io_threads),
        "--runs",
        str(runs_per_round),
        "--memory-limit",
        memory_limit,
        "--query-memory-limit",
        query_memory_limit,
        "--build-dir",
        str(build_dir.resolve()),
        "--source-root",
        str(worktree_dir.resolve()),
        "--json-out",
        str(out_path.resolve()),
    ]
    if queries:
        cmd.extend(["--queries", queries])
    if no_warmup:
        cmd.append("--no-warmup")
    if pinned_cpus:
        cpu_str = ",".join(str(c) for c in pinned_cpus)
        cmd = ["numactl", f"--physcpubind={cpu_str}", f"--membind={numa_node}", *cmd]

    started = time.monotonic()
    busy_before = tpch_cpus.busy_cpu_seconds(watched)
    machine_before = tpch_cpus.busy_cpu_seconds([])
    own_before = tpch_cpus.children_cpu_seconds()
    proc = subprocess.Popen(
        cmd,
        cwd=worktree_dir,
        env=_sandboxed_env({"VIRTUAL_ENV": str(venv_dir)}),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=eval_timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(proc)
        raise BuildPhaseError("eval_timeout", f"eval.py timed out after {eval_timeout:g}s") from exc
    except BaseException:
        _terminate_process_group(proc)
        raise

    wall = max(time.monotonic() - started, 1e-6)
    own = tpch_cpus.children_cpu_seconds() - own_before
    other_cpus_avg = _other_cpus(watched, busy_before, own, wall)
    machine_other_cpus = _other_cpus([], machine_before, own, wall)

    report: dict[str, Any] | None = None
    if out_path.exists():
        try:
            report = json.loads(out_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            report = None

    if proc.returncode != 0:
        if report is not None:
            detail = _validate_eval_report(report, "eval", expected_queries=None)
            if detail:
                raise RuntimeError(f"{detail} (exit {proc.returncode})")
        tail = "\n".join((out or "").splitlines()[-40:])
        raise RuntimeError(f"eval.py exited with status {proc.returncode}\n{tail}".strip())

    if report is None:
        raise RuntimeError(f"eval.py exited 0 without writing valid JSON to {out_path}")
    return {**report, "machine_other_cpus": machine_other_cpus}, other_cpus_avg


def _run_clickbench_once(
    worktree_dir: Path,
    data_dir: Path,
    out_path: Path,
    *,
    trusted_clickbench_script: Path,
    threads: int,
    io_threads: int,
    runs_per_round: int,
    memory_limit: str,
    query_memory_limit: str,
    max_spill_bytes: str,
    pinned_cpus: list[int],
    numa_node: int,
    eval_timeout: float,
    queries: str | None = None,
    no_warmup: bool = True,
) -> tuple[dict[str, Any], float | None]:
    watched = tpch_cpus.monitored_cpus(pinned_cpus)
    venv_dir = (worktree_dir / ".venv").resolve()
    cmd = [
        "uv",
        "run",
        "--no-project",
        "--active",
        "python",
        str(trusted_clickbench_script.resolve()),
        "--data-dir",
        str(data_dir.resolve()),
        "--threads",
        str(threads),
        "--io-threads",
        str(io_threads),
        "--runs",
        str(runs_per_round),
        "--memory-limit",
        memory_limit,
        "--query-memory-limit",
        query_memory_limit,
        "--max-spill-bytes",
        max_spill_bytes,
        "--allow-failures",
        "--require-all",
        "--out",
        str(out_path.resolve()),
    ]
    if queries:
        cmd.extend(["--queries", queries])
    if no_warmup:
        cmd.append("--no-warmup")
    if pinned_cpus:
        cpu_str = ",".join(str(c) for c in pinned_cpus)
        cmd = ["numactl", f"--physcpubind={cpu_str}", f"--membind={numa_node}", *cmd]

    started = time.monotonic()
    busy_before = tpch_cpus.busy_cpu_seconds(watched)
    machine_before = tpch_cpus.busy_cpu_seconds([])
    own_before = tpch_cpus.children_cpu_seconds()
    proc = subprocess.Popen(
        cmd,
        cwd=worktree_dir,
        env=_sandboxed_env({"VIRTUAL_ENV": str(venv_dir)}),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=eval_timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(proc)
        raise BuildPhaseError("eval_timeout", f"bench_quixote.py timed out after {eval_timeout:g}s") from exc
    except BaseException:
        _terminate_process_group(proc)
        raise
    wall = max(time.monotonic() - started, 1e-6)
    own = tpch_cpus.children_cpu_seconds() - own_before
    other_cpus_avg = _other_cpus(watched, busy_before, own, wall)
    machine_other_cpus = _other_cpus([], machine_before, own, wall)

    report: dict[str, Any] | None = None
    if out_path.exists():
        try:
            report = json.loads(out_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            report = None

    if proc.returncode != 0:
        if report is not None:
            detail = _validate_eval_report(
                report, "clickbench", expected_queries=None, check_simd=False, allow_spill=True
            )
            if detail:
                raise RuntimeError(f"{detail} (exit {proc.returncode})")
        tail = "\n".join((out or "").splitlines()[-40:])
        raise RuntimeError(f"bench_quixote.py exited with status {proc.returncode}\n{tail}".strip())

    if report is None:
        raise RuntimeError(f"bench_quixote.py exited 0 without writing valid JSON to {out_path}")
    return {**report, "machine_other_cpus": machine_other_cpus}, other_cpus_avg


def _run_small_queries(worktree_dir: Path, *, cpus: list[int], numa_node: int) -> dict[str, Any]:
    """Run benchmarks/small_queries.py once with the build in `worktree_dir`."""
    script = REPO_ROOT / "benchmarks" / "small_queries.py"
    cmd = ["uv", "run", "--no-project", "--active", "python", str(script), "--threads", *map(str, SMALL_QUERY_THREADS)]
    if cpus:
        cmd = ["numactl", f"--physcpubind={','.join(map(str, cpus))}", f"--membind={numa_node}", *cmd]
    env = _sandboxed_env({"VIRTUAL_ENV": str((worktree_dir / ".venv").resolve())})
    try:
        out = _run_checked(cmd, cwd=worktree_dir, env=env, timeout=60).stdout
    except TimeoutError as exc:
        raise BuildPhaseError("eval_timeout", "small_queries.py did not end within a minute") from exc
    return json.loads(out.splitlines()[-1])


def default_host_label() -> str:
    return f"{sys.platform}-{platform.machine()}"


@dataclass(frozen=True)
class _Suite:
    """What the first pair of builds showed in one suite, and how to run it again."""

    name: str
    result: SmokeResult
    run_once: Any  # (side, name of the report, queries as CSV or None) -> (report, CPUs that others kept busy)
    expected_queries: int | None
    check_simd: bool
    allow_spill: bool


def _judge_by_more_builds(
    suites: list[_Suite],
    *,
    build: Any,
    before_step: Callable[[], None] = lambda: None,
    rounds: int,
    preheat: bool,
    max_other_cpus: float | None,
    total_regression_pct: float,
    query_regression_pct: float,
    query_regression_ms: float,
) -> list[SmokeResult]:
    """Build base and head again with shifted code, and judge the suites that moved by the mean over all builds.

    `build(side, shift)` replaces the build of one side. A suite whose total moved runs again as a whole, and
    otherwise only its flagged queries do. With `preheat`, base first runs them once untimed. A failure or a noisy
    round ends this, and stands in the last result.
    """
    results = [suite.result for suite in suites]
    # Here the limit alone counts, and not the scatter of the rounds. A comment with "3% slower" and no verdict on it
    # would leave the question to its reader.
    total_moved = [abs(result.total_delta_pct or 0.0) >= total_regression_pct for result in results]
    moved = [i for i, result in enumerate(results) if total_moved[i] or result.status in ("slower", "faster")]
    builds: dict[int, dict[str, list[list[dict[str, Any]]]]] = {i: {"base": [], "head": []} for i in moved}
    other: dict[int, list[float]] = {i: [x for x in (results[i].max_other_cpus,) if x is not None] for i in moved}

    def failed(i: int, side: str, phase: str, detail: str, *, simd_ok: bool = True) -> list[SmokeResult]:
        first = suites[i].result
        failure = _failed_result(
            base_sha=first.base_sha,
            head_sha=first.head_sha,
            scale=first.scale,
            host=first.host,
            threads=first.threads,
            rounds=first.rounds,
            pinned=first.pinned,
            side=side,
            phase=phase,
            detail=detail,
            max_other_cpus=round(max(other[i]), 2) if other[i] else None,
            simd_ok=simd_ok,
        )
        return [*results[:i], failure]

    for number, shift in enumerate(BUILD_SHIFTS if moved else (), start=2):
        # This can take half an hour, and all other pull requests wait for it.
        what = " and ".join(f"{suites[i].name} (total {_fmt_change(suites[i].result.total_delta_pct or 0.0)})" for i in moved)
        print(f"{suites[0].result.head_sha[:8]}: {what} moved; pair of builds {number} of {1 + len(BUILD_SHIFTS)}", flush=True)
        for side in ("base", "head"):
            before_step()
            try:
                build(side, shift)
            except Exception as exc:
                # The same source has built before, so this is not the pull request's fault.
                return failed(moved[0], side, "infra", str(exc))
        for i in moved:
            suite = suites[i]
            flagged = [*suite.result.regressed_queries, *suite.result.improved_queries]
            queries = None if total_moved[i] else _query_names_to_csv(flagged)
            expected = suite.expected_queries if queries is None else len(flagged)
            for reports in builds[i].values():
                reports.append([])
            for idx in range(-1 if preheat else 0, rounds):
                for side in ("base",) if idx < 0 else ("base", "head") if idx % 2 == 0 else ("head", "base"):
                    before_step()
                    try:
                        report, busy = suite.run_once(side, f"shift{shift}-r{idx}-{side}", queries)
                    except BuildPhaseError as exc:
                        return failed(i, side, exc.phase, str(exc))
                    except Exception as exc:
                        return failed(i, side, "eval", str(exc))
                    if idx < 0:
                        continue
                    if busy is not None:
                        other[i].append(busy)
                        if max_other_cpus is not None and busy > max_other_cpus:
                            first = suite.result
                            return [
                                *results[:i],
                                SmokeResult(
                                    status="inconclusive",
                                    base_sha=first.base_sha,
                                    head_sha=first.head_sha,
                                    scale=first.scale,
                                    host=first.host,
                                    threads=first.threads,
                                    rounds=first.rounds,
                                    pinned=first.pinned,
                                    max_other_cpus=round(max(other[i]), 2),
                                ),
                            ]
                    err = _validate_eval_report(
                        report,
                        side,
                        expected_queries=expected,
                        check_simd=suite.check_simd,
                        allow_spill=suite.allow_spill,
                    )
                    if err is not None:
                        simd_ok = not suite.check_simd or bool((report.get("summary") or {}).get("simd_ok"))
                        return failed(i, side, "eval", err, simd_ok=simd_ok)
                    builds[i][side][-1].append(report)

    for i in moved:
        results[i] = _mean_over_builds(
            results[i],
            builds[i]["base"],
            builds[i]["head"],
            total_regression_pct=total_regression_pct,
            query_regression_pct=query_regression_pct,
            query_regression_ms=query_regression_ms,
        )
        if other[i]:
            results[i] = replace(results[i], max_other_cpus=round(max(other[i]), 2))
    return results


def _mean_over_builds(
    result: SmokeResult,
    base_builds: list[list[dict[str, Any]]],
    head_builds: list[list[dict[str, Any]]],
    *,
    total_regression_pct: float,
    query_regression_pct: float,
    query_regression_ms: float,
) -> SmokeResult:
    """The verdict of `result`, which has the first build of each side, together with the reports of the other builds."""

    def mean_ms(first_ms: float, builds: list[list[dict[str, Any]]], query: str) -> float:
        medians = (
            statistics.median(float(q["median_ms"]) for report in reports for q in report["queries"] if q["query"] == query)
            for reports in builds
        )
        return round(statistics.mean([first_ms, *medians]), 3)

    ran_again = {str(q["query"]) for q in base_builds[0][0]["queries"]}
    queries: list[QueryComparison] = []
    slower: list[str] = []
    faster: list[str] = []
    for q in result.queries:
        if q.query in ran_again:
            base_ms, head_ms = mean_ms(q.base_ms, base_builds, q.query), mean_ms(q.head_ms, head_builds, q.query)
            delta_ms = round(head_ms - base_ms, 3)
            delta_pct = round(delta_ms / base_ms * 100.0, 2) if base_ms > 0 else 0.0
            q = replace(q, base_ms=base_ms, head_ms=head_ms, delta_ms=delta_ms, delta_pct=delta_pct)
            if abs(delta_pct) > query_regression_pct and abs(delta_ms) > query_regression_ms:
                (slower if delta_ms > 0 else faster).append(q.query)
        queries.append(q)

    totals: dict[str, Any] = {}
    if len(ran_again) == len(result.queries):
        assert result.base_total_ms is not None and result.head_total_ms is not None
        base_totals, head_totals = (
            [first, *(round(statistics.mean(_round_total_ms(r) for r in reports), 3) for reports in builds)]
            for first, builds in ((result.base_total_ms, base_builds), (result.head_total_ms, head_builds))
        )
        change_pct = _total_change_pct(base_totals, head_totals)
        base_total, head_total = statistics.mean(base_totals), statistics.mean(head_totals)
        totals = {
            "base_total_ms": round(base_total, 3),
            "head_total_ms": round(head_total, 3),
            "total_delta_ms": round(head_total - base_total, 3),
            "total_delta_pct": round(change_pct, 2),
            "total_status": None if abs(change_pct) < total_regression_pct else "slower" if change_pct > 0 else "faster",
            "base_build_totals_ms": base_totals,
            "head_build_totals_ms": head_totals,
        }
    total_status = totals.get("total_status")
    flagged = [*result.regressed_queries, *result.improved_queries]
    return replace(
        result,
        status="slower" if total_status == "slower" or slower else "faster" if total_status or faster else "no_regression",
        queries=queries,
        regressed_queries=slower,
        improved_queries=faster,
        unconfirmed_queries=[q for q in flagged if q not in slower and q not in faster],
        builds=1 + len(base_builds),
        **totals,
    )


def run_paired_comparison(
    repo_dir: Path,
    work_dir: Path,
    data_dir: Path,
    *,
    base_sha: str,
    head_sha: str,
    eval_head_sha: str | None = None,
    base_label: str | None = None,
    threads: int = DEFAULT_THREADS,
    io_threads: int = DEFAULT_IO_THREADS,
    rounds: int = DEFAULT_ROUNDS,
    runs_per_round: int = DEFAULT_RUNS_PER_ROUND,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    query_memory_limit: str = DEFAULT_QUERY_MEMORY_LIMIT,
    pin: str = "physical",
    numa_node: int = 0,
    max_other_cpus: float | None = DEFAULT_MAX_OTHER_CPUS,
    quiet_timeout: float = 30.0,
    build_jobs: int | None = None,
    host_label: str | None = None,
    prune_worktrees: bool = False,
    expected_queries: int | None = EXPECTED_TPCH_QUERIES,
    total_regression_pct: float = DEFAULT_TOTAL_REGRESSION_PCT,
    query_regression_pct: float = DEFAULT_QUERY_REGRESSION_PCT,
    query_regression_ms: float = DEFAULT_QUERY_REGRESSION_MS,
    preheat_queries: str | None = None,
    preheat_runs: int = DEFAULT_PREHEAT_RUNS,
    per_round_warmup: bool = False,
    confirm_rounds: int = DEFAULT_CONFIRM_ROUNDS,
    clickbench_data_dir: Path | None = None,
    clickbench_rounds: int | None = None,
    clickbench_queries: str | None = None,
    clickbench_memory_limit: str = DEFAULT_CLICKBENCH_MEMORY_LIMIT,
    clickbench_query_memory_limit: str = DEFAULT_CLICKBENCH_QUERY_MEMORY_LIMIT,
    clickbench_max_spill_bytes: str = DEFAULT_CLICKBENCH_MAX_SPILL_BYTES,
    clickbench_expected_queries: int | None = None,
    before_step: Callable[[], None] = lambda: None,
) -> SmokeResult:
    """Build base and head in worktrees and run interleaved TPC-H (and optional ClickBench) rounds.

    `before_step` runs before each build and each round, outside of what is timed. What it raises ends the comparison.
    """
    host = host_label or default_host_label()
    manifest_path = data_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"TPC-H dataset manifest not found: {manifest_path}")
    scale = str(json.loads(manifest_path.read_text(encoding="utf-8")).get("scale", "?"))
    cb_dataset = "?"
    if clickbench_data_dir is not None:
        cb_manifest_path = clickbench_data_dir / "manifest.json"
        if not cb_manifest_path.exists():
            raise FileNotFoundError(f"ClickBench dataset manifest not found: {cb_manifest_path}")
        cb_dataset = str(json.loads(cb_manifest_path.read_text(encoding="utf-8")).get("dataset", "?"))

    head_checkout_sha = eval_head_sha or head_sha
    merged_sha = head_checkout_sha if head_checkout_sha != head_sha else None

    small_queries: SmallQueries | None = None

    def _tag(res: SmokeResult) -> SmokeResult:
        return _with_small_queries(replace(res, merged_sha=merged_sha, base_label=base_label), small_queries)

    pinned_cpus: list[int] = []
    if pin == "physical":
        if sys.platform != "linux":
            raise RuntimeError("--pin physical is supported only on Linux; pass --pin none on this platform")
        if not shutil.which("numactl"):
            raise RuntimeError("--pin physical requires numactl; install numactl or pass --pin none")
        cores = tpch_cpus.physical_cores(numa_node)
        if len(cores) < threads:
            raise RuntimeError(f"NUMA node {numa_node} has only {len(cores)} physical cores, need {threads}")
        # Prefer the highest-numbered cores to stay off CPU 0 (interrupts/timers).
        pinned_cpus = cores[-threads:]

    watched = tpch_cpus.monitored_cpus(pinned_cpus)
    if max_other_cpus is not None:
        if tpch_cpus.busy_cpu_seconds(watched) is None:
            raise RuntimeError(
                "--max-other-cpus needs /proc/stat to measure other processes, "
                "and this system has none; pass --no-noise-limit to run unmonitored"
            )
        try:
            tpch_cpus.wait_until_quiet(watched, max_other_cpus, quiet_timeout)
        except RuntimeError:
            return _tag(
                SmokeResult(
                    status="busy",
                    base_sha=base_sha,
                    head_sha=head_sha,
                    scale=scale,
                    host=host,
                    threads=threads,
                    rounds=rounds,
                    pinned=bool(pinned_cpus),
                )
            )

    wt_base = work_dir / "worktrees" / "base"
    wt_head = work_dir / "worktrees" / "head"
    bld_base = work_dir / "builds" / "base"
    bld_head = work_dir / "builds" / "head"
    trusted_eval = REPO_ROOT / "benchmarks" / "tpch" / "eval.py"

    for side_name, wt, bld, sha in (("base", wt_base, bld_base, base_sha), ("head", wt_head, bld_head, head_checkout_sha)):
        before_step()
        try:
            prepare_worktree_and_build(
                repo_dir, wt, bld, sha, build_jobs=build_jobs, prune_worktrees=prune_worktrees
            )
        except BuildPhaseError as exc:
            return _tag(
                _failed_result(
                    base_sha=base_sha,
                    head_sha=head_sha,
                    scale=scale,
                    host=host,
                    threads=threads,
                    rounds=rounds,
                    pinned=bool(pinned_cpus),
                    side=side_name,
                    phase=exc.phase,
                    detail=str(exc),
                )
            )
        except Exception as exc:
            return _tag(
                _failed_result(
                    base_sha=base_sha,
                    head_sha=head_sha,
                    scale=scale,
                    host=host,
                    threads=threads,
                    rounds=rounds,
                    pinned=bool(pinned_cpus),
                    side=side_name,
                    phase="infra",
                    detail=str(exc),
                )
            )

    small_reports: dict[str, list[dict[str, Any]]] = {"base": [], "head": []}
    before_step()
    # On fast and slow cores in turns, such a query takes one time or the other.
    small_cpus = tpch_cpus.equal_cores(pinned_cpus, max(SMALL_QUERY_THREADS))
    small_watched = tpch_cpus.monitored_cpus(small_cpus)
    # Around all processes, because each of them is too short to count what others do.
    small_started = time.monotonic()
    small_busy = tpch_cpus.busy_cpu_seconds(small_watched)
    small_own = tpch_cpus.children_cpu_seconds()
    for idx in range(SMALL_QUERY_ROUNDS):
        for side_name, wt in (("base", wt_base), ("head", wt_head))[:: -1 if idx % 2 else 1]:
            try:
                report = _run_small_queries(wt, cpus=small_cpus, numa_node=numa_node)
            except Exception as exc:
                return _tag(
                    _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=scale,
                        host=host,
                        threads=threads,
                        rounds=rounds,
                        pinned=bool(pinned_cpus),
                        side=side_name,
                        phase=exc.phase if isinstance(exc, BuildPhaseError) else "eval",
                        detail=f"small queries: {exc}",
                    )
                )
            small_reports[side_name].append(report)
    small_queries = compare_small_queries(small_reports["base"], small_reports["head"])
    small_other = _other_cpus(
        small_watched, small_busy, tpch_cpus.children_cpu_seconds() - small_own, max(time.monotonic() - small_started, 1e-6)
    )
    if max_other_cpus is not None and small_other is not None and small_other > max_other_cpus:
        small_queries = replace(small_queries, noise_cpus=round(small_other, 2))

    base_reports: list[dict[str, Any]] = []
    head_reports: list[dict[str, Any]] = []
    other_samples: list[float] = []
    with tempfile.TemporaryDirectory(prefix="quixote-smoke-") as tmp:
        tmp_path = Path(tmp)
        if preheat_queries:
            # Run a short untimed pass on base to settle Turbo Boost / CPU thermals before Round 0.
            before_step()
            try:
                _run_eval_once(
                    wt_base,
                    bld_base,
                    data_dir,
                    tmp_path / "preheat.json",
                    trusted_eval_script=trusted_eval,
                    threads=threads,
                    io_threads=io_threads,
                    runs_per_round=max(1, preheat_runs),
                    memory_limit=memory_limit,
                    query_memory_limit=query_memory_limit,
                    pinned_cpus=pinned_cpus,
                    numa_node=numa_node,
                    eval_timeout=600.0,
                    queries=preheat_queries,
                )
            except BuildPhaseError as exc:
                return _tag(
                    _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=scale,
                        host=host,
                        threads=threads,
                        rounds=rounds,
                        pinned=bool(pinned_cpus),
                        side="base",
                        phase=exc.phase,
                        detail=str(exc),
                    )
                )
            except Exception as exc:
                return _tag(
                    _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=scale,
                        host=host,
                        threads=threads,
                        rounds=rounds,
                        pinned=bool(pinned_cpus),
                        side="base",
                        phase="eval",
                        detail=str(exc),
                    )
                )
        for idx in range(rounds):
            # Interleave AB, BA, ... to balance ordering and cancel linear drift.
            pair = (("base", wt_base, bld_base), ("head", wt_head, bld_head))
            if idx % 2 == 1:
                pair = (pair[1], pair[0])
            for side_name, wt, bld in pair:
                before_step()
                out_json = tmp_path / f"r{idx}-{side_name}.json"
                try:
                    report, other_avg = _run_eval_once(
                        wt,
                        bld,
                        data_dir,
                        out_json,
                        trusted_eval_script=trusted_eval,
                        threads=threads,
                        io_threads=io_threads,
                        runs_per_round=runs_per_round,
                        memory_limit=memory_limit,
                        query_memory_limit=query_memory_limit,
                        pinned_cpus=pinned_cpus,
                        numa_node=numa_node,
                        eval_timeout=1800.0,
                        no_warmup=not per_round_warmup,
                    )
                except BuildPhaseError as exc:
                    return _tag(
                        _failed_result(
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=scale,
                            host=host,
                            threads=threads,
                            rounds=rounds,
                            pinned=bool(pinned_cpus),
                            side=side_name,
                            phase=exc.phase,
                            detail=str(exc),
                        )
                    )
                except Exception as exc:
                    return _tag(
                        _failed_result(
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=scale,
                            host=host,
                            threads=threads,
                            rounds=rounds,
                            pinned=bool(pinned_cpus),
                            side=side_name,
                            phase="eval",
                            detail=str(exc),
                        )
                    )
                if other_avg is not None:
                    other_samples.append(other_avg)
                    if max_other_cpus is not None and other_avg > max_other_cpus:
                        # Stop immediately rather than burning 16 cores on a noisy box.
                        return _tag(
                            SmokeResult(
                                status="inconclusive",
                                base_sha=base_sha,
                                head_sha=head_sha,
                                scale=scale,
                                host=host,
                                threads=threads,
                                rounds=idx + 1,
                                pinned=bool(pinned_cpus),
                                max_other_cpus=round(max(other_samples), 2),
                            )
                        )
                err = _validate_eval_report(report, side_name, expected_queries=expected_queries)
                if err is not None:
                    return _tag(
                        _failed_result(
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=scale,
                            host=host,
                            threads=threads,
                            rounds=rounds,
                            pinned=bool(pinned_cpus),
                            side=side_name,
                            phase="eval",
                            detail=err,
                            max_other_cpus=round(max(other_samples), 2) if other_samples else None,
                            simd_ok=bool((report.get("summary") or {}).get("simd_ok")),
                        )
                    )
                if side_name == "base":
                    base_reports.append(report)
                else:
                    head_reports.append(report)

    tpch_result = compare_round_reports(
        base_reports,
        head_reports,
        base_sha=base_sha,
        head_sha=head_sha,
        host=host,
        threads=threads,
        pinned=bool(pinned_cpus),
        other_cpus_samples=other_samples if max_other_cpus is not None else None,
        expected_queries=expected_queries,
        total_regression_pct=total_regression_pct,
        query_regression_pct=query_regression_pct,
        query_regression_ms=query_regression_ms,
        max_other_cpus=DEFAULT_MAX_OTHER_CPUS if max_other_cpus is None else max_other_cpus,
        already_validated=True,
    )

    def judge(suites: list[_Suite]) -> list[SmokeResult]:
        def build(side_name: str, shift: int) -> None:
            wt, bld, sha = (wt_base, bld_base, base_sha) if side_name == "base" else (wt_head, bld_head, head_checkout_sha)
            prepare_worktree_and_build(
                repo_dir, wt, bld, sha, shift=shift, build_jobs=build_jobs, prune_worktrees=prune_worktrees
            )

        if confirm_rounds <= 0:
            return [suite.result for suite in suites]
        return _judge_by_more_builds(
            suites,
            build=build,
            before_step=before_step,
            rounds=confirm_rounds,
            preheat=bool(preheat_queries),
            max_other_cpus=max_other_cpus,
            total_regression_pct=total_regression_pct,
            query_regression_pct=query_regression_pct,
            query_regression_ms=query_regression_ms,
        )

    def run_tpch_again(side_name: str, name: str, queries_csv: str | None) -> tuple[dict[str, Any], float | None]:
        with tempfile.TemporaryDirectory(prefix="quixote-smoke-") as tmp:
            return _run_eval_once(
                wt_base if side_name == "base" else wt_head,
                bld_base if side_name == "base" else bld_head,
                data_dir,
                Path(tmp) / f"{name}.json",
                trusted_eval_script=trusted_eval,
                threads=threads,
                io_threads=io_threads,
                runs_per_round=runs_per_round,
                memory_limit=memory_limit,
                query_memory_limit=query_memory_limit,
                pinned_cpus=pinned_cpus,
                numa_node=numa_node,
                eval_timeout=1800.0,
                queries=queries_csv,
                no_warmup=not per_round_warmup,
            )

    tpch_suite = _Suite("TPC-H", tpch_result, run_tpch_again, expected_queries, check_simd=True, allow_spill=False)
    if tpch_result.status in ("failed", "busy", "inconclusive"):
        return _tag(tpch_result)
    if clickbench_data_dir is None:
        return _tag(judge([tpch_suite])[0])

    cb_rounds = DEFAULT_CLICKBENCH_ROUNDS if clickbench_rounds is None else max(1, clickbench_rounds)
    normalized_cb_queries, parsed_cb_count = _normalize_clickbench_queries(clickbench_queries)
    cb_expected = clickbench_expected_queries if clickbench_expected_queries is not None else parsed_cb_count
    trusted_cb = REPO_ROOT / "benchmarks" / "clickbench" / "bench_quixote.py"
    cb_base_reports: list[dict[str, Any]] = []
    cb_head_reports: list[dict[str, Any]] = []
    cb_other_samples: list[float] = []
    with tempfile.TemporaryDirectory(prefix="quixote-smoke-cb-") as cb_tmp:
        cb_tmp_path = Path(cb_tmp)
        # An untimed pass of base comes first; see --preheat-queries.
        for idx in range(-1 if preheat_queries else 0, cb_rounds):
            preheat = idx < 0
            pair = (("base", wt_base), ("head", wt_head))
            if preheat:
                pair = pair[:1]
            elif idx % 2 == 1:
                pair = (pair[1], pair[0])
            for side_name, wt in pair:
                before_step()
                out_json = cb_tmp_path / f"cb-r{idx}-{side_name}.json"
                try:
                    report, other_avg = _run_clickbench_once(
                        wt,
                        clickbench_data_dir,
                        out_json,
                        trusted_clickbench_script=trusted_cb,
                        threads=threads,
                        io_threads=io_threads,
                        runs_per_round=1 if preheat else runs_per_round,
                        memory_limit=clickbench_memory_limit,
                        query_memory_limit=clickbench_query_memory_limit,
                        max_spill_bytes=clickbench_max_spill_bytes,
                        pinned_cpus=pinned_cpus,
                        numa_node=numa_node,
                        eval_timeout=1800.0,
                        queries=normalized_cb_queries,
                        no_warmup=preheat or not per_round_warmup,
                    )
                except BuildPhaseError as exc:
                    cb_fail = _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=cb_dataset,
                        host=host,
                        threads=threads,
                        rounds=cb_rounds,
                        pinned=bool(pinned_cpus),
                        side=side_name,
                        phase=exc.phase,
                        detail=str(exc),
                        max_other_cpus=round(max(cb_other_samples), 2) if cb_other_samples else None,
                    )
                    return _tag(_combine_suite_results(tpch_result, cb_fail))
                except Exception as exc:
                    cb_fail = _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=cb_dataset,
                        host=host,
                        threads=threads,
                        rounds=cb_rounds,
                        pinned=bool(pinned_cpus),
                        side=side_name,
                        phase="eval",
                        detail=str(exc),
                        max_other_cpus=round(max(cb_other_samples), 2) if cb_other_samples else None,
                    )
                    return _tag(_combine_suite_results(tpch_result, cb_fail))
                if preheat:
                    continue
                if other_avg is not None:
                    cb_other_samples.append(other_avg)
                    if max_other_cpus is not None and other_avg > max_other_cpus:
                        cb_inc = SmokeResult(
                            status="inconclusive",
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=cb_dataset,
                            host=host,
                            threads=threads,
                            rounds=idx + 1,
                            pinned=bool(pinned_cpus),
                            max_other_cpus=round(max(cb_other_samples), 2),
                        )
                        return _tag(_combine_suite_results(tpch_result, cb_inc))
                err = _validate_eval_report(
                    report,
                    side_name,
                    expected_queries=cb_expected,
                    check_simd=False,
                    allow_spill=True,
                )
                if err is not None:
                    cb_fail = _failed_result(
                        base_sha=base_sha,
                        head_sha=head_sha,
                        scale=cb_dataset,
                        host=host,
                        threads=threads,
                        rounds=cb_rounds,
                        pinned=bool(pinned_cpus),
                        side=side_name,
                        phase="eval",
                        detail=err,
                        max_other_cpus=round(max(cb_other_samples), 2) if cb_other_samples else None,
                    )
                    return _tag(_combine_suite_results(tpch_result, cb_fail))
                if side_name == "base":
                    cb_base_reports.append(report)
                else:
                    cb_head_reports.append(report)

    cb_result = compare_round_reports(
        cb_base_reports,
        cb_head_reports,
        base_sha=base_sha,
        head_sha=head_sha,
        host=host,
        threads=threads,
        pinned=bool(pinned_cpus),
        other_cpus_samples=cb_other_samples if max_other_cpus is not None else None,
        expected_queries=cb_expected,
        total_regression_pct=total_regression_pct,
        query_regression_pct=query_regression_pct,
        query_regression_ms=query_regression_ms,
        max_other_cpus=DEFAULT_MAX_OTHER_CPUS if max_other_cpus is None else max_other_cpus,
        already_validated=True,
        check_simd=False,
        allow_spill=True,
    )
    if cb_result.status in ("failed", "inconclusive"):
        return _tag(_combine_suite_results(tpch_result, cb_result))

    def run_clickbench_again(side_name: str, name: str, queries_csv: str | None) -> tuple[dict[str, Any], float | None]:
        with tempfile.TemporaryDirectory(prefix="quixote-smoke-cb-") as tmp:
            return _run_clickbench_once(
                wt_base if side_name == "base" else wt_head,
                clickbench_data_dir,
                Path(tmp) / f"{name}.json",
                trusted_clickbench_script=trusted_cb,
                threads=threads,
                io_threads=io_threads,
                runs_per_round=runs_per_round,
                memory_limit=clickbench_memory_limit,
                query_memory_limit=clickbench_query_memory_limit,
                max_spill_bytes=clickbench_max_spill_bytes,
                pinned_cpus=pinned_cpus,
                numa_node=numa_node,
                eval_timeout=1800.0,
                queries=normalized_cb_queries if queries_csv is None else queries_csv,
                no_warmup=not per_round_warmup,
            )

    tpch_result, *rest = judge([tpch_suite, _Suite("ClickBench", cb_result, run_clickbench_again, cb_expected, check_simd=False, allow_spill=True)])
    if not rest:  # The TPC-H runs of a further build failed or were noisy.
        return _tag(tpch_result)
    return _tag(_combine_suite_results(tpch_result, rest[0]))


def _is_pr_attributable_failure(result: SmokeResult) -> bool:
    return (
        result.status == "failed"
        and result.failure_side == "head"
        and result.failure_phase in ("build", "eval", "eval_timeout")
    )


def _mark_comment_outdated(client: GitHubAPI, repo: str, rec: PRRecord) -> None:
    """Say in the last result that newer commits exist. Otherwise it looks as if nothing measures them."""
    if rec.comment_id is None or rec.outdated_comment_id == rec.comment_id:
        return
    note = (
        f"> **There are newer commits,** which this result for `{(rec.last_benchmarked_sha or '')[:8]}` does not cover. "
        "A newer result comes as a new comment."
    )
    try:
        head, separator, rest = client.get_comment(repo, rec.comment_id).partition("\n\n")
        client.update_comment(repo, rec.comment_id, f"{head}\n\n{note}{separator}{rest}")
    except (GitHubAPIError, OSError, http.client.HTTPException) as exc:  # The measurements matter more.
        print(f"comment {rec.comment_id}: could not mark it as outdated ({exc!r})", flush=True)
        if not isinstance(exc, GitHubAPIError) or exc.status != 404:
            return  # The next tick tries again, unless somebody deleted the comment.
    rec.outdated_comment_id = rec.comment_id


def _ask_to_go_first(path: Path | None, until: float) -> None:
    """Tell other benchmarks on the machine to leave it to the waiting PRs until the Unix time `until`."""
    if path is not None:
        path.write_text(f"{int(until)}\n", encoding="ascii")


def poll_once(
    client: GitHubAPI,
    *,
    repo: str,
    work_dir: Path,
    data_dir: Path,
    state_path: Path,
    threads: int = DEFAULT_THREADS,
    io_threads: int = DEFAULT_IO_THREADS,
    rounds: int = DEFAULT_ROUNDS,
    runs_per_round: int = DEFAULT_RUNS_PER_ROUND,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    query_memory_limit: str = DEFAULT_QUERY_MEMORY_LIMIT,
    pin: str = "physical",
    numa_node: int = 0,
    settle_seconds: float = DEFAULT_SETTLE_SECONDS,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    include_drafts: bool = False,
    allow_collaborator_forks: bool = False,
    max_runs: int = 1,
    max_other_cpus: float | None = DEFAULT_MAX_OTHER_CPUS,
    max_infra_failures: int = DEFAULT_MAX_INFRA_FAILURES,
    dry_run: bool = False,
    build_jobs: int | None = None,
    host_label: str | None = None,
    total_regression_pct: float = DEFAULT_TOTAL_REGRESSION_PCT,
    query_regression_pct: float = DEFAULT_QUERY_REGRESSION_PCT,
    query_regression_ms: float = DEFAULT_QUERY_REGRESSION_MS,
    mover_pct: float = DEFAULT_MOVER_PCT,
    preheat_queries: str | None = None,
    preheat_runs: int = DEFAULT_PREHEAT_RUNS,
    per_round_warmup: bool = False,
    confirm_rounds: int = DEFAULT_CONFIRM_ROUNDS,
    clickbench_data_dir: Path | None = None,
    clickbench_rounds: int | None = None,
    clickbench_queries: str | None = None,
    clickbench_memory_limit: str = DEFAULT_CLICKBENCH_MEMORY_LIMIT,
    clickbench_query_memory_limit: str = DEFAULT_CLICKBENCH_QUERY_MEMORY_LIMIT,
    clickbench_max_spill_bytes: str = DEFAULT_CLICKBENCH_MAX_SPILL_BYTES,
    go_first_file: Path | None = None,
    now_fn: Any = time.time,
    compare_fn: Any = run_paired_comparison,
    fetch_fn: Any = fetch_pr_commits,
    ensure_clone_fn: Any = ensure_repo_clone,
) -> list[dict[str, Any]]:
    """Run one polling tick: discover PRs, apply settle/cooldown rules, benchmark eligible PRs."""
    state = PollerState.load(state_path)
    now = float(now_fn())
    if state.rate_limit_until is not None and now < state.rate_limit_until:
        if not dry_run:
            _ask_to_go_first(go_first_file, 0)
        print(f"rate limited until {int(state.rate_limit_until)}; skipping tick", flush=True)
        return []

    try:
        open_prs = client.list_open_prs(repo)
    except GitHubAPIError as exc:
        if exc.rate_limit_reset is not None:
            state.rate_limit_until = exc.rate_limit_reset
            state.save(state_path)
        raise

    state.rate_limit_until = None
    open_keys = {str(pr.number) for pr in open_prs}
    state.prune_closed(open_keys, now=now)

    eligible: list[tuple[PullRequest, PRRecord]] = []
    branch_tips: dict[str, str | None] = {}
    author_permissions: dict[str, str | None] = {}
    for pr in open_prs:
        key = str(pr.number)
        existing = state.prs.get(key)
        static_ok, static_reason = _check_pr_static_trust(
            pr,
            repo=repo,
            allow_collaborator_forks=allow_collaborator_forks,
        )
        if not static_ok:
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): {static_reason}", flush=True)
            continue
        if pr.draft and not include_drafts:
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): draft", flush=True)
            continue

        author_key = pr.author.lower()
        if author_key not in author_permissions:
            try:
                author_permissions[author_key] = client.get_collaborator_permission(repo, pr.author)
            except GitHubAPIError as exc:
                if exc.rate_limit_reset is not None:
                    state.rate_limit_until = exc.rate_limit_reset
                    state.save(state_path)
                    raise
                print(
                    f"PR #{pr.number} ({pr.head_sha[:8]}): permission check failed for {pr.author!r} ({exc}); failing closed",
                    flush=True,
                )
                author_permissions[author_key] = None
            except Exception as exc:
                print(
                    f"PR #{pr.number} ({pr.head_sha[:8]}): permission check failed for {pr.author!r} ({exc}); failing closed",
                    flush=True,
                )
                author_permissions[author_key] = None

        trusted, trust_reason = evaluate_pr_trust(
            pr,
            repo=repo,
            author_permission=author_permissions[author_key],
            allow_collaborator_forks=allow_collaborator_forks,
        )
        if not trusted:
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): {trust_reason}", flush=True)
            continue

        current_base_sha: str | None = None
        if (
            existing is not None
            and not (pr.draft and not include_drafts)
            and (not pr.is_fork or allow_collaborator_forks)
            and not (
                existing.last_benchmarked_sha == pr.head_sha
                and existing.last_benchmarked_base_ref == pr.base_ref
            )
            and not (
                existing.last_skipped_sha == pr.head_sha
                and existing.last_skipped_base_ref == pr.base_ref
            )
            and existing.last_conflict_sha == pr.head_sha
            and existing.last_conflict_base_ref == pr.base_ref
            and existing.last_conflict_base_sha is not None
        ):
            if pr.base_ref not in branch_tips:
                try:
                    branch_tips[pr.base_ref] = client.get_branch_sha(repo, pr.base_ref)
                except GitHubAPIError as exc:
                    if exc.rate_limit_reset is not None:
                        state.rate_limit_until = exc.rate_limit_reset
                        state.save(state_path)
                        raise
                    branch_tips[pr.base_ref] = None
            current_base_sha = branch_tips[pr.base_ref]
        ok, reason, updated = evaluate_pr_eligibility(
            pr,
            existing,
            now=now,
            settle_seconds=settle_seconds,
            cooldown_seconds=cooldown_seconds,
            include_drafts=include_drafts,
            allow_collaborator_forks=allow_collaborator_forks,
            max_infra_failures=max_infra_failures,
            current_base_sha=current_base_sha,
        )
        if updated is not None:
            state.prs[key] = updated
        print(f"PR #{pr.number} ({pr.head_sha[:8]}): {reason}", flush=True)
        if ok and updated is not None:
            eligible.append((pr, updated))
        if updated is not None and reason not in ("already_benchmarked", "docs_only") and not dry_run:
            _mark_comment_outdated(client, repo, updated)

    state.save(state_path)

    def _eligible_sort_key(pair: tuple[PullRequest, PRRecord]) -> tuple[int, int, int, int, float, int]:
        pr, rec = pair
        has_pending = bool(
            rec.pending_comment_file
            and rec.pending_comment_sha == pr.head_sha
            and rec.pending_comment_base_ref == pr.base_ref
            and Path(rec.pending_comment_file).is_file()
        )
        # Flush pending comments first, and then take the PRs that someone put first with a label. A head that never ran
        # goes before one that a noisy host sent back, which would else take its place again and again. Then PRs
        # targeting main go ahead of stacked feature-branch PRs. Among these, the PR goes first that has waited longest
        # for a result, whatever was pushed to it meanwhile.
        return (
            0 if has_pending else 1,
            0 if pr.goes_first else 1,
            0 if rec.last_attempt_at is None else 1,
            0 if pr.base_ref == "main" else 1,
            (rec.waiting_since or rec.sha_first_seen_at) if rec.last_attempt_at is None else rec.last_attempt_at,
            pr.number,
        )

    eligible.sort(key=_eligible_sort_key)

    outcomes: list[dict[str, Any]] = []
    repo_dir = work_dir / "repo"
    runs_completed = 0
    taken = 0
    redact_paths = [work_dir, data_dir, repo_dir, REPO_ROOT]
    if clickbench_data_dir is not None:
        redact_paths.append(clickbench_data_dir)

    for pr, rec in eligible:
        if runs_completed >= max_runs:
            break
        if not dry_run:
            _ask_to_go_first(go_first_file, float(now_fn()) + GO_FIRST_SECONDS)
        taken += 1
        key = str(pr.number)
        prev_last_attempt_at = rec.last_attempt_at
        try:
            if (
                rec.pending_comment_file
                and rec.pending_comment_sha == pr.head_sha
                and rec.pending_comment_base_ref == pr.base_ref
                and Path(rec.pending_comment_file).is_file()
            ):
                if dry_run:
                    outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "dry_run_pending_comment"})
                    continue
                comment_body = Path(rec.pending_comment_file).read_text(encoding="utf-8")
                comment_id = client.create_comment(repo, pr.number, comment_body)
                rec.last_benchmarked_sha = pr.head_sha
                rec.last_benchmarked_base_ref = pr.base_ref
                rec.comment_id = comment_id
                rec.pending_comment_sha = None
                rec.pending_comment_base_ref = None
                rec.pending_comment_file = None
                rec.last_publish_attempt_at = None
                rec.inconclusive_attempts = 0
                rec.infra_failures = 0
                state.prs[key] = rec
                state.save(state_path)
                outcomes.append({
                    "pr": pr.number,
                    "head_sha": pr.head_sha,
                    "comment_id": comment_id,
                    "action": "commented_pending",
                })
                continue

            files = client.list_pr_files(repo, pr.number)
            if is_non_engine_only(files):
                docs_only = is_docs_only(files)
                rec.last_skipped_sha = pr.head_sha
                rec.last_skipped_base_ref = pr.base_ref
                state.prs[key] = rec
                state.save(state_path)
                reason_text = "docs only" if docs_only else "non-engine only"
                action = "skipped_docs_only" if docs_only else "skipped_non_engine"
                print(f"PR #{pr.number} ({pr.head_sha[:8]}): skipped ({reason_text})", flush=True)
                outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": action})
                continue

            if dry_run:
                print(f"PR #{pr.number} ({pr.head_sha[:8]}): dry-run would benchmark", flush=True)
                outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "dry_run"})
                runs_completed += 1
                continue

            token = client.get_token(repo)
            ensure_clone_fn(repo_dir, repo, token)
            base_sha, eval_head_sha = fetch_fn(
                repo_dir,
                base_ref=pr.base_ref,
                pr_number=pr.number,
                expected_head_sha=pr.head_sha,
                token=token,
            )
            rec.last_conflict_sha = None
            rec.last_conflict_base_ref = None
            rec.last_conflict_base_sha = None
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): benchmarking against {pr.base_ref} ({base_sha[:8]})", flush=True)

            def stop_if_outdated(pr: PullRequest = pr, *, finished: bool = False) -> None:
                # The next PR should not wait for a result that nobody needs. Without an answer the run goes on.
                try:
                    head_sha, base_ref, is_open = client.get_pr_head(repo, pr.number)
                except (GitHubAPIError, OSError, http.client.HTTPException):
                    return
                if (head_sha, base_ref) != (pr.head_sha, pr.base_ref):
                    raise HeadMovedError(f"{pr.head_sha[:8]} is outdated, now {head_sha[:8]} into {base_ref}")
                if not is_open and not finished:
                    raise HeadMovedError(f"closed during the run of {pr.head_sha[:8]}")

            begun = False

            def before_step(rec: PRRecord = rec, key: str = key) -> None:
                nonlocal begun
                if not begun:
                    # Persist the attempt before the first build, so crashes do not spin immediately. A run that is
                    # stopped earlier only waited for the machine, and that is no attempt.
                    begun = True
                    rec.last_attempt_at = float(now_fn())
                    state.prs[key] = rec
                    state.save(state_path)
                stop_if_outdated()

            result = compare_fn(
                repo_dir,
                work_dir,
                data_dir,
                base_sha=base_sha,
                head_sha=pr.head_sha,
                eval_head_sha=eval_head_sha,
                base_label=f"origin/{pr.base_ref}",
                threads=threads,
                io_threads=io_threads,
                rounds=rounds,
                runs_per_round=runs_per_round,
                memory_limit=memory_limit,
                query_memory_limit=query_memory_limit,
                pin=pin,
                numa_node=numa_node,
                max_other_cpus=max_other_cpus,
                build_jobs=build_jobs,
                host_label=host_label,
                prune_worktrees=True,
                total_regression_pct=total_regression_pct,
                query_regression_pct=query_regression_pct,
                query_regression_ms=query_regression_ms,
                preheat_queries=preheat_queries,
                preheat_runs=preheat_runs,
                per_round_warmup=per_round_warmup,
                confirm_rounds=confirm_rounds,
                clickbench_data_dir=clickbench_data_dir,
                clickbench_rounds=clickbench_rounds,
                clickbench_queries=clickbench_queries,
                clickbench_memory_limit=clickbench_memory_limit,
                clickbench_query_memory_limit=clickbench_query_memory_limit,
                clickbench_max_spill_bytes=clickbench_max_spill_bytes,
                before_step=before_step,
            )
            # The push can come in the last round. If the PR was closed then, its finished result still counts.
            stop_if_outdated(finished=True)
            if touches_tpch_harness(files) and not result.harness_modified_note:
                result = replace(result, harness_modified_note=True)
            if (
                result.clickbench is not None
                and touches_clickbench_harness(files)
                and not result.clickbench.harness_modified_note
            ):
                result = replace(result, clickbench=replace(result.clickbench, harness_modified_note=True))

            runs_dir = work_dir / "runs"
            runs_dir.mkdir(parents=True, exist_ok=True)
            (runs_dir / f"pr-{pr.number}-{pr.head_sha[:8]}.json").write_text(
                json.dumps(asdict(result), indent=2) + "\n",
                encoding="utf-8",
            )

            finished_at = float(now_fn())
            if result.status == "busy":
                # Do not burn the full per-PR cooldown when no build or benchmark ran.
                rec.last_attempt_at = prev_last_attempt_at
                state.prs[key] = rec
                state.save(state_path)
                print(f"PR #{pr.number} ({pr.head_sha[:8]}): deferred (host busy)", flush=True)
                outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "deferred_busy"})
                taken -= 1  # It can run in the next tick.
                break

            # Count every completed comparison toward max_runs before publication so
            # comment-posting errors cannot trigger extra builds in the same tick.
            runs_completed += 1

            if result.status == "failed" and not _is_pr_attributable_failure(result):
                rec.infra_failures += 1
                rec.last_attempt_at = finished_at
                state.prs[key] = rec
                state.save(state_path)
                detail_lines = (result.failure_detail or "").strip().splitlines()
                detail_suffix = f": {detail_lines[-1]}" if detail_lines else ""
                print(
                    f"PR #{pr.number} ({pr.head_sha[:8]}): infra/base failure "
                    f"({result.failure_side}/{result.failure_phase}), attempt {rec.infra_failures}/{max_infra_failures}"
                    f"{detail_suffix}",
                    flush=True,
                )
                outcomes.append({
                    "pr": pr.number,
                    "head_sha": pr.head_sha,
                    "action": "infra_failure",
                    "detail": result.failure_detail,
                })
                continue

            if result.status == "inconclusive":
                # A noisy run says nothing about the change. So the head stays in the queue until one gets through.
                rec.inconclusive_attempts += 1
                rec.last_run_at = finished_at
                state.prs[key] = rec
                state.save(state_path)
                print(
                    f"PR #{pr.number} ({pr.head_sha[:8]}): noisy host in attempt {rec.inconclusive_attempts}, "
                    f"next one in {_pause_seconds(rec, cooldown_seconds) / 60:.0f} minutes at the earliest",
                    flush=True,
                )
                outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "deferred_noisy"})
                continue

            # Persist completion time and rendered comment before publishing so a
            # transient posting failure retries publication instead of re-benchmarking.
            comment_body = render_comment(result, mover_pct=mover_pct, redact_paths=redact_paths)
            pending_md = runs_dir / f"pr-{pr.number}-{pr.head_sha[:8]}.md"
            pending_md.write_text(comment_body, encoding="utf-8")
            rec.last_run_at = finished_at
            rec.pending_comment_sha = pr.head_sha
            rec.pending_comment_base_ref = pr.base_ref
            rec.pending_comment_file = str(pending_md)
            state.prs[key] = rec
            state.save(state_path)

            comment_id = client.create_comment(repo, pr.number, comment_body)
            rec.last_benchmarked_sha = pr.head_sha
            rec.last_benchmarked_base_ref = pr.base_ref
            rec.comment_id = comment_id
            rec.pending_comment_sha = None
            rec.pending_comment_base_ref = None
            rec.pending_comment_file = None
            rec.last_publish_attempt_at = None
            rec.inconclusive_attempts = 0
            rec.infra_failures = 0
            state.prs[key] = rec
            state.save(state_path)

            outcomes.append({
                "pr": pr.number,
                "head_sha": pr.head_sha,
                "base_sha": base_sha,
                "status": result.status,
                "comment_id": comment_id,
                "action": "commented",
            })
        except MergeConflictError as exc:
            rec.last_attempt_at = prev_last_attempt_at
            rec.last_conflict_sha = pr.head_sha
            rec.last_conflict_base_ref = pr.base_ref
            rec.last_conflict_base_sha = exc.base_sha or None
            state.prs[key] = rec
            state.save(state_path)
            print(f"PR #{pr.number}: {exc}; skipping until updated", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "merge_conflict"})
        except HeadMovedError as exc:
            rec.last_attempt_at = prev_last_attempt_at
            state.prs[key] = rec
            state.save(state_path)
            print(f"PR #{pr.number}: {exc}; going on with the next one", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "head_moved"})
        except GitHubAPIError as exc:
            if exc.rate_limit_reset is not None:
                state.rate_limit_until = exc.rate_limit_reset
                state.save(state_path)
                print(f"PR #{pr.number}: rate limited until {int(exc.rate_limit_reset)}", flush=True)
                outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "rate_limited"})
                break
            now_err = float(now_fn())
            if rec.pending_comment_file and rec.pending_comment_sha == pr.head_sha and rec.pending_comment_base_ref == pr.base_ref:
                rec.last_publish_attempt_at = now_err
            else:
                rec.infra_failures += 1
                rec.last_attempt_at = now_err
            state.prs[key] = rec
            state.save(state_path)
            print(f"PR #{pr.number}: GitHub error ({exc}); continuing", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "error", "error": str(exc)})
        except Exception as exc:
            now_err = float(now_fn())
            if rec.pending_comment_file and rec.pending_comment_sha == pr.head_sha and rec.pending_comment_base_ref == pr.base_ref:
                rec.last_publish_attempt_at = now_err
            else:
                rec.infra_failures += 1
                rec.last_attempt_at = now_err
            state.prs[key] = rec
            state.save(state_path)
            print(f"PR #{pr.number}: error ({exc}); continuing", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "error", "error": str(exc)})

    if not dry_run:
        # While GitHub does not answer, no PR can run.
        still_waits = taken < len(eligible) and state.rate_limit_until is None
        _ask_to_go_first(go_first_file, float(now_fn()) + GO_FIRST_SECONDS if still_waits else 0)
    return outcomes


def _build_github_client(args: argparse.Namespace) -> GitHubClient:
    token = args.github_token or os.environ.get("QUIXOTE_BENCH_GITHUB_TOKEN") or os.environ.get("GITHUB_TOKEN")
    app_id = args.github_app_id or os.environ.get("QUIXOTE_BENCH_GITHUB_APP_ID")
    key_file = args.github_app_key or os.environ.get("QUIXOTE_BENCH_GITHUB_APP_PRIVATE_KEY_FILE")
    inst_id = args.github_installation_id or os.environ.get("QUIXOTE_BENCH_GITHUB_INSTALLATION_ID")
    return GitHubClient(
        api_base=args.github_api_base,
        token=None if (app_id and key_file) else token,
        app_id=app_id,
        private_key_path=Path(key_file) if key_file else None,
        installation_id=inst_id,
    )


def _add_bench_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--data-dir", type=Path, required=True, help="Pre-generated TPC-H dataset directory")
    parser.add_argument("--work-dir", type=Path, required=True, help="Persistent workspace for clone/worktrees/builds")
    parser.add_argument("--threads", type=int, default=DEFAULT_THREADS)
    parser.add_argument("--io-threads", type=int, default=DEFAULT_IO_THREADS)
    parser.add_argument("--rounds", type=int, default=DEFAULT_ROUNDS, help="Interleaved base/head rounds (default: 3)")
    parser.add_argument("--runs-per-round", type=int, default=DEFAULT_RUNS_PER_ROUND)
    parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT)
    parser.add_argument("--query-memory-limit", default=DEFAULT_QUERY_MEMORY_LIMIT)
    parser.add_argument("--pin", choices=("physical", "none"), default="physical")
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--max-other-cpus", type=float, default=DEFAULT_MAX_OTHER_CPUS)
    parser.add_argument(
        "--machine-lock",
        type=Path,
        default=None,
        help="Hold this lock file for each comparison, builds included. Give the same file to the `--lock` of all suites on the machine.",
    )
    parser.add_argument(
        "--no-noise-limit",
        action="store_true",
        help="Run without /proc/stat background CPU checks (marks comments as unmonitored)",
    )
    parser.add_argument("--build-jobs", type=int, default=None, help="Override CMAKE_BUILD_PARALLEL_LEVEL")
    parser.add_argument("--host-label", default=None, help="Host label shown in comment (default: generic platform)")
    parser.add_argument("--total-regression-pct", type=float, default=DEFAULT_TOTAL_REGRESSION_PCT)
    parser.add_argument("--query-regression-pct", type=float, default=DEFAULT_QUERY_REGRESSION_PCT)
    parser.add_argument("--query-regression-ms", type=float, default=DEFAULT_QUERY_REGRESSION_MS)
    parser.add_argument("--mover-pct", type=float, default=DEFAULT_MOVER_PCT)
    parser.add_argument(
        "--preheat-queries",
        default=None,
        help="Optional comma-separated query numbers to run untimed on base before Round 0 to settle CPU thermals (e.g. 8,9,21). "
        "Base then also runs untimed before the rounds of ClickBench, and before those of each further pair of builds: if the "
        "files of both suites do not fit into memory together, the first run of a suite reads them again, and base would pay for it. "
        "Name all queries then, as the first round of TPC-H is warmed up only with these.",
    )
    parser.add_argument("--preheat-runs", type=int, default=DEFAULT_PREHEAT_RUNS)
    parser.add_argument(
        "--per-round-warmup",
        action="store_true",
        help="Run an extra untimed full-suite warmup inside each eval round",
    )
    parser.add_argument(
        "--confirm-rounds",
        type=int,
        default=DEFAULT_CONFIRM_ROUNDS,
        help="Rounds with each further pair of builds, after a total or a query moved by more than its limit (0 disables)",
    )
    parser.add_argument(
        "--clickbench-data-dir",
        type=Path,
        default=None,
        help="Optional prepared ClickBench dataset directory to run on the same built worktrees",
    )
    parser.add_argument(
        "--clickbench-rounds",
        type=int,
        default=DEFAULT_CLICKBENCH_ROUNDS,
        help="Interleaved base/head ClickBench rounds when --clickbench-data-dir is set",
    )
    parser.add_argument(
        "--clickbench-queries",
        default=None,
        help="Optional ClickBench query subset, e.g. 0-42",
    )
    parser.add_argument("--clickbench-memory-limit", default=DEFAULT_CLICKBENCH_MEMORY_LIMIT)
    parser.add_argument("--clickbench-query-memory-limit", default=DEFAULT_CLICKBENCH_QUERY_MEMORY_LIMIT)
    parser.add_argument("--clickbench-max-spill-bytes", default=DEFAULT_CLICKBENCH_MAX_SPILL_BYTES)


def _compare_alone(machine_lock: Path | None, *args: Any, **kwargs: Any) -> SmokeResult:
    """Run a comparison while no other benchmark that takes `machine_lock` runs."""
    if machine_lock is None:
        return run_paired_comparison(*args, **kwargs)
    with machine_lock.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return run_paired_comparison(*args, **kwargs)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p_cmp = sub.add_parser("compare", help="Run a paired base vs head TPC-H comparison locally")
    _add_bench_args(p_cmp)
    p_cmp.add_argument("--repo-dir", type=Path, default=REPO_ROOT, help="Git repository containing base and head")
    p_cmp.add_argument("--base", required=True, help="Base revision (SHA, ref, or merge-base)")
    p_cmp.add_argument("--head", required=True, help="Head revision (SHA or ref)")
    p_cmp.add_argument("--lock-file", type=Path, default=None, help="Default: <work-dir>/poller.lock")
    p_cmp.add_argument("--json-out", type=Path, default=None)
    p_cmp.add_argument("--markdown-out", type=Path, default=None)

    p_poll = sub.add_parser("poll", help="Poll open PRs and post TPC-H smoke comments")
    _add_bench_args(p_poll)
    p_poll.add_argument("--repo", required=True, help="GitHub repository (owner/name)")
    p_poll.add_argument("--state-file", type=Path, default=None, help="Default: <work-dir>/state.json")
    p_poll.add_argument("--lock-file", type=Path, default=None, help="Default: <work-dir>/poller.lock")
    p_poll.add_argument("--settle-seconds", type=float, default=DEFAULT_SETTLE_SECONDS)
    p_poll.add_argument("--cooldown-seconds", type=float, default=DEFAULT_COOLDOWN_SECONDS)
    p_poll.add_argument("--include-drafts", action="store_true")
    p_poll.add_argument(
        "--allow-collaborator-forks",
        action="store_true",
        help="Also benchmark personal forks owned by a GitHub User with live write, maintain, or admin permission",
    )
    p_poll.add_argument("--max-runs", type=int, default=1, help="Max PRs benchmarked per tick")
    p_poll.add_argument("--dry-run", action="store_true", help="Evaluate PRs without building or commenting")
    p_poll.add_argument(
        "--go-first-file",
        type=Path,
        default=None,
        help="While PRs wait, write the Unix time into this file until which other benchmarks on the machine should let them go first",
    )
    p_poll.add_argument("--github-api-base", default="https://api.github.com")
    p_poll.add_argument("--github-app-id", default=None)
    p_poll.add_argument("--github-app-key", default=None)
    p_poll.add_argument("--github-installation-id", default=None)
    p_poll.add_argument("--github-token", default=None)

    args = parser.parse_args(argv)

    work_dir = args.work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    lock_path = (args.lock_file or (work_dir / "poller.lock")).resolve()
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    prev_sigterm = signal.getsignal(signal.SIGTERM)

    def _handle_sigterm(signum: int, _frame: Any) -> None:
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        with lock_path.open("a+") as lock_fd:
            try:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                if args.command == "poll":
                    print("another poller or compare run holds the workspace lock; exiting cleanly", flush=True)
                    return 0
                print(f"another compare or poll run holds the workspace lock: {lock_path}", file=sys.stderr, flush=True)
                return 2

            if args.command == "compare":
                repo_dir = args.repo_dir.resolve()
                git_env = _isolated_git_env()
                base_sha = _run_checked(
                    _git_cmd("rev-parse", "--verify", "--end-of-options", f"{args.base}^{{commit}}"),
                    cwd=repo_dir,
                    env=git_env,
                ).stdout.strip()
                head_sha = _run_checked(
                    _git_cmd("rev-parse", "--verify", "--end-of-options", f"{args.head}^{{commit}}"),
                    cwd=repo_dir,
                    env=git_env,
                ).stdout.strip()
                data_dir = args.data_dir.resolve()
                cb_data_dir = args.clickbench_data_dir.resolve() if args.clickbench_data_dir else None
                result = _compare_alone(
                    args.machine_lock,
                    repo_dir,
                    work_dir,
                    data_dir,
                    base_sha=base_sha,
                    head_sha=head_sha,
                    threads=args.threads,
                    io_threads=args.io_threads,
                    rounds=args.rounds,
                    runs_per_round=args.runs_per_round,
                    memory_limit=args.memory_limit,
                    query_memory_limit=args.query_memory_limit,
                    pin=args.pin,
                    numa_node=args.numa_node,
                    max_other_cpus=None if args.no_noise_limit else args.max_other_cpus,
                    build_jobs=args.build_jobs,
                    host_label=args.host_label,
                    total_regression_pct=args.total_regression_pct,
                    query_regression_pct=args.query_regression_pct,
                    query_regression_ms=args.query_regression_ms,
                    preheat_queries=args.preheat_queries,
                    preheat_runs=args.preheat_runs,
                    per_round_warmup=args.per_round_warmup,
                    confirm_rounds=args.confirm_rounds,
                    clickbench_data_dir=cb_data_dir,
                    clickbench_rounds=args.clickbench_rounds,
                    clickbench_queries=args.clickbench_queries,
                    clickbench_memory_limit=args.clickbench_memory_limit,
                    clickbench_query_memory_limit=args.clickbench_query_memory_limit,
                    clickbench_max_spill_bytes=args.clickbench_max_spill_bytes,
                )
                redact_paths = [work_dir, data_dir, repo_dir, REPO_ROOT]
                if cb_data_dir is not None:
                    redact_paths.append(cb_data_dir)
                markdown = render_comment(result, mover_pct=args.mover_pct, redact_paths=redact_paths)
                print(markdown, flush=True)
                if args.json_out:
                    args.json_out.parent.mkdir(parents=True, exist_ok=True)
                    args.json_out.write_text(json.dumps(asdict(result), indent=2) + "\n", encoding="utf-8")
                if args.markdown_out:
                    args.markdown_out.parent.mkdir(parents=True, exist_ok=True)
                    args.markdown_out.write_text(markdown, encoding="utf-8")
                return 1 if result.status == "failed" else 0

            state_path = (args.state_file or (work_dir / "state.json")).resolve()
            client = _build_github_client(args)
            poll_once(
                client,
                repo=args.repo,
                work_dir=work_dir,
                data_dir=args.data_dir.resolve(),
                state_path=state_path,
                compare_fn=partial(_compare_alone, args.machine_lock),
                threads=args.threads,
                io_threads=args.io_threads,
                rounds=args.rounds,
                runs_per_round=args.runs_per_round,
                memory_limit=args.memory_limit,
                query_memory_limit=args.query_memory_limit,
                pin=args.pin,
                numa_node=args.numa_node,
                settle_seconds=args.settle_seconds,
                cooldown_seconds=args.cooldown_seconds,
                include_drafts=args.include_drafts,
                allow_collaborator_forks=args.allow_collaborator_forks,
                max_runs=args.max_runs,
                max_other_cpus=None if args.no_noise_limit else args.max_other_cpus,
                dry_run=args.dry_run,
                go_first_file=args.go_first_file,
                build_jobs=args.build_jobs,
                host_label=args.host_label,
                total_regression_pct=args.total_regression_pct,
                query_regression_pct=args.query_regression_pct,
                query_regression_ms=args.query_regression_ms,
                mover_pct=args.mover_pct,
                preheat_queries=args.preheat_queries,
                preheat_runs=args.preheat_runs,
                per_round_warmup=args.per_round_warmup,
                confirm_rounds=args.confirm_rounds,
                clickbench_data_dir=args.clickbench_data_dir.resolve() if args.clickbench_data_dir else None,
                clickbench_rounds=args.clickbench_rounds,
                clickbench_queries=args.clickbench_queries,
                clickbench_memory_limit=args.clickbench_memory_limit,
                clickbench_query_memory_limit=args.clickbench_query_memory_limit,
                clickbench_max_spill_bytes=args.clickbench_max_spill_bytes,
            )
    except BaseException:
        if args.command == "poll" and not args.dry_run:
            # No PR can run now. The next tick asks again if one waits.
            _ask_to_go_first(args.go_first_file, 0)
        raise
    finally:
        signal.signal(signal.SIGTERM, prev_sigterm)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
