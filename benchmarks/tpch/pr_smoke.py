"""Poll open PRs and post paired TPC-H smoke-test comments.

Two subcommands:
  compare  Build and run paired interleaved TPC-H measurements for base vs head.
  poll     Poll GitHub for settled same-repo PRs, run compare, and upsert a
           sticky PR comment.

Authentication uses a GitHub App (JWT signed via `openssl`, exchanged for a
repository-scoped installation token) or a direct bearer token via GITHUB_TOKEN.
Standard library only.
"""
from __future__ import annotations

import argparse
import base64
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import resource
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Protocol

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import cpus as tpch_cpus
from benchmarks.tpch import suite as tpch_suite

COMMENT_MARKER = "<!-- quixote-tpch-smoke -->"
OPT_FLAGS = "-O2 -g0 -DNDEBUG"

DEFAULT_THREADS = 16
DEFAULT_IO_THREADS = 8
DEFAULT_ROUNDS = 3
DEFAULT_RUNS_PER_ROUND = 1
DEFAULT_MEMORY_LIMIT = "16 GiB"
DEFAULT_QUERY_MEMORY_LIMIT = "8 GiB"

DEFAULT_SETTLE_SECONDS = 300
DEFAULT_COOLDOWN_SECONDS = 1800

DEFAULT_TOTAL_REGRESSION_PCT = 3.0
DEFAULT_QUERY_REGRESSION_PCT = 5.0
DEFAULT_QUERY_REGRESSION_MS = 50.0
DEFAULT_FASTER_PCT = -3.0
DEFAULT_MOVER_PCT = 3.0
DEFAULT_MOVER_MS = 20.0
DEFAULT_MAX_OTHER_CPUS = 0.5

_DOCS_ONLY_FILES = frozenset({"LICENSE", "NOTICE", ".gitignore", ".gitattributes"})
_DOCS_ONLY_PREFIXES = ("docs/", ".github/")
_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')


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
    """Raised when a PR's fetched head commit no longer matches the polled SHA."""


@dataclass(frozen=True)
class PullRequest:
    number: int
    title: str
    head_sha: str
    base_ref: str
    base_sha: str
    draft: bool
    is_fork: bool
    updated_at: str
    url: str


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
            reset = None
            if resp_headers.get("x-ratelimit-remaining") == "0" and resp_headers.get("x-ratelimit-reset"):
                try:
                    reset = float(resp_headers["x-ratelimit-reset"])
                except ValueError:
                    reset = None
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
            body={"repositories": [repo_name]},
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
        raw_prs = self._paginated_get(repo, f"/repos/{owner}/{repo_name}/pulls?state=open&per_page=100")
        result: list[PullRequest] = []
        for raw in raw_prs:
            head = raw.get("head") or {}
            base = raw.get("base") or {}
            head_repo = (head.get("repo") or {}).get("full_name")
            base_repo = (base.get("repo") or {}).get("full_name")
            # Fail closed: treat missing head/base repo metadata as a fork.
            is_fork = not head_repo or not base_repo or head_repo.lower() != base_repo.lower()
            result.append(
                PullRequest(
                    number=int(raw["number"]),
                    title=str(raw.get("title") or ""),
                    head_sha=str(head["sha"]),
                    base_ref=str(base.get("ref") or "main"),
                    base_sha=str(base.get("sha") or ""),
                    draft=bool(raw.get("draft")),
                    is_fork=is_fork,
                    updated_at=str(raw.get("updated_at") or ""),
                    url=str(raw.get("html_url") or ""),
                )
            )
        return result

    def list_pr_files(self, repo: str, number: int) -> list[str]:
        owner, repo_name = _split_repo(repo)
        raw_files = self._paginated_get(repo, f"/repos/{owner}/{repo_name}/pulls/{number}/files?per_page=100")
        return [str(f["filename"]) for f in raw_files if f.get("filename")]

    def find_sticky_comment(self, repo: str, number: int, marker: str = COMMENT_MARKER) -> int | None:
        owner, repo_name = _split_repo(repo)
        comments = self._paginated_get(repo, f"/repos/{owner}/{repo_name}/issues/{number}/comments?per_page=100")
        for comment in comments:
            if marker in str(comment.get("body") or ""):
                return int(comment["id"])
        return None

    def upsert_sticky_comment(
        self,
        repo: str,
        number: int,
        body: str,
        *,
        comment_id: int | None = None,
        marker: str = COMMENT_MARKER,
    ) -> int:
        owner, repo_name = _split_repo(repo)
        token = self.get_token(repo)
        if comment_id is not None:
            try:
                updated, _ = self._raw_request(
                    "PATCH",
                    f"{self.api_base}/repos/{owner}/{repo_name}/issues/comments/{comment_id}",
                    bearer=token,
                    body={"body": body},
                )
                return int(updated["id"])
            except GitHubAPIError as exc:
                if exc.status != 404:
                    raise
        existing_id = self.find_sticky_comment(repo, number, marker=marker)
        if existing_id is not None:
            updated, _ = self._raw_request(
                "PATCH",
                f"{self.api_base}/repos/{owner}/{repo_name}/issues/comments/{existing_id}",
                bearer=token,
                body={"body": body},
            )
            return int(updated["id"])
        created, _ = self._raw_request(
            "POST",
            f"{self.api_base}/repos/{owner}/{repo_name}/issues/{number}/comments",
            bearer=token,
            body={"body": body},
        )
        return int(created["id"])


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


@dataclass
class PRRecord:
    last_seen_sha: str
    sha_first_seen_at: float
    last_run_at: float | None = None
    last_benchmarked_sha: str | None = None
    last_skipped_sha: str | None = None
    comment_id: int | None = None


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
                last_run_at=None if v.get("last_run_at") is None else float(v["last_run_at"]),
                last_benchmarked_sha=v.get("last_benchmarked_sha"),
                last_skipped_sha=v.get("last_skipped_sha"),
                comment_id=None if v.get("comment_id") is None else int(v["comment_id"]),
            )
            for k, v in (raw.get("prs") or {}).items()
        }
        rate_limit_until = raw.get("rate_limit_until")
        return cls(prs=prs, rate_limit_until=None if rate_limit_until is None else float(rate_limit_until))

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


def evaluate_pr_eligibility(
    pr: PullRequest,
    record: PRRecord | None,
    *,
    now: float,
    settle_seconds: float = DEFAULT_SETTLE_SECONDS,
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
    include_drafts: bool = False,
) -> tuple[bool, str, PRRecord | None]:
    """Decide whether a PR should be benchmarked on this tick.

    Returns `(eligible, reason, updated_record)`. Fork PRs are rejected before
    creating or mutating tracking state.
    """
    if pr.is_fork:
        return False, "fork_pr", record
    if pr.draft and not include_drafts:
        return False, "draft", record

    if record is None:
        rec = PRRecord(last_seen_sha=pr.head_sha, sha_first_seen_at=now)
    elif record.last_seen_sha != pr.head_sha:
        rec = PRRecord(
            last_seen_sha=pr.head_sha,
            sha_first_seen_at=now,
            last_run_at=record.last_run_at,
            last_benchmarked_sha=record.last_benchmarked_sha,
            last_skipped_sha=record.last_skipped_sha,
            comment_id=record.comment_id,
        )
    else:
        rec = PRRecord(**asdict(record))

    if rec.last_benchmarked_sha == pr.head_sha:
        return False, "already_benchmarked", rec
    if rec.last_skipped_sha == pr.head_sha:
        return False, "docs_only", rec
    if now - rec.sha_first_seen_at < settle_seconds:
        return False, "settling", rec
    if rec.last_run_at is not None and now - rec.last_run_at < cooldown_seconds:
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


@dataclass(frozen=True)
class SmokeResult:
    status: str  # "no_regression" | "slower" | "faster" | "inconclusive" | "failed"
    base_sha: str
    head_sha: str
    scale: str
    host: str
    threads: int
    rounds: int
    pinned: bool
    max_other_cpus: float | None = None
    base_total_ms: float | None = None
    head_total_ms: float | None = None
    total_delta_ms: float | None = None
    total_delta_pct: float | None = None
    base_peak_bytes: int | None = None
    head_peak_bytes: int | None = None
    queries: list[QueryComparison] = field(default_factory=list)
    regressed_queries: list[str] = field(default_factory=list)
    failure_side: str | None = None
    failure_phase: str | None = None
    failure_detail: str | None = None
    passed_count: int = 0
    total_count: int = 22
    simd_ok: bool = True
    max_spilled_bytes: int = 0


def _validate_eval_report(report: dict[str, Any], side: str) -> str | None:
    summary = report.get("summary") or {}
    total = int(summary.get("total") or 0)
    passed = int(summary.get("passed") or 0)
    failed = int(summary.get("failed") or 0)
    simd_ok = bool(summary.get("simd_ok"))
    if failed > 0 or passed != total or total == 0:
        bad = [
            f"{q['query']}: {q.get('error') or q.get('status')}"
            for q in (report.get("queries") or [])
            if q.get("status") != "pass"
        ]
        detail = "; ".join(bad[:6]) or f"{passed}/{total} passed, {failed} failed"
        return f"{side} failed query validation ({detail})"
    if not simd_ok:
        simd = report.get("simd") or {}
        issues = [*(simd.get("symmetry_gaps") or []), *(simd.get("errors") or [])]
        return f"{side} failed SIMD audit ({'; '.join(str(i) for i in issues[:4]) or simd.get('status')})"
    spilled = [
        f"{q['query']} ({q.get('total_spilled_bytes')} B)"
        for q in (report.get("queries") or [])
        if (q.get("total_spilled_bytes") or 0) > 0
    ]
    if spilled:
        return f"{side} spilled to disk: {', '.join(spilled[:6])}"
    return None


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
    total_regression_pct: float = DEFAULT_TOTAL_REGRESSION_PCT,
    query_regression_pct: float = DEFAULT_QUERY_REGRESSION_PCT,
    query_regression_ms: float = DEFAULT_QUERY_REGRESSION_MS,
    faster_pct: float = DEFAULT_FASTER_PCT,
    max_other_cpus: float = DEFAULT_MAX_OTHER_CPUS,
) -> SmokeResult:
    """Aggregate interleaved `eval.py` reports for base and head into a verdict."""
    if not base_rounds or not head_rounds:
        raise ValueError("base_rounds and head_rounds must both be non-empty")

    scale = str(head_rounds[0].get("scale") or base_rounds[0].get("scale") or "?")
    rounds = min(len(base_rounds), len(head_rounds))
    max_other = max(other_cpus_samples) if other_cpus_samples else None

    for side_name, side_rounds in (("base", base_rounds), ("head", head_rounds)):
        for report in side_rounds:
            err = _validate_eval_report(report, side_name)
            if err is not None:
                return SmokeResult(
                    status="failed",
                    base_sha=base_sha,
                    head_sha=head_sha,
                    scale=scale,
                    host=host,
                    threads=threads,
                    rounds=rounds,
                    pinned=pinned,
                    max_other_cpus=max_other,
                    failure_side=side_name,
                    failure_phase="eval",
                    failure_detail=err,
                    simd_ok=bool((report.get("summary") or {}).get("simd_ok")),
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

    comparisons: list[QueryComparison] = []
    regressed: list[str] = []
    base_peak = 0
    head_peak = 0
    for qname in order:
        if qname not in head_by_q:
            return SmokeResult(
                status="failed",
                base_sha=base_sha,
                head_sha=head_sha,
                scale=scale,
                host=host,
                threads=threads,
                rounds=rounds,
                pinned=pinned,
                max_other_cpus=max_other,
                failure_side="head",
                failure_phase="eval",
                failure_detail=f"missing query {qname} in head report",
            )
        b_med = statistics.median(float(x["median_ms"]) for x in base_by_q[qname])
        h_med = statistics.median(float(x["median_ms"]) for x in head_by_q[qname])
        d_ms = h_med - b_med
        d_pct = (d_ms / b_med * 100.0) if b_med > 0 else 0.0
        b_mem = max(int(x.get("peak_working_bytes") or 0) for x in base_by_q[qname])
        h_mem = max(int(x.get("peak_working_bytes") or 0) for x in head_by_q[qname])
        base_peak = max(base_peak, b_mem)
        head_peak = max(head_peak, h_mem)
        comparisons.append(
            QueryComparison(
                query=qname,
                base_ms=round(b_med, 3),
                head_ms=round(h_med, 3),
                delta_ms=round(d_ms, 3),
                delta_pct=round(d_pct, 2),
                base_peak_bytes=b_mem,
                head_peak_bytes=h_mem,
            )
        )
        if d_pct > query_regression_pct and d_ms > query_regression_ms:
            regressed.append(qname)

    base_total = sum(c.base_ms for c in comparisons)
    head_total = sum(c.head_ms for c in comparisons)
    total_delta_ms = head_total - base_total
    total_delta_pct = (total_delta_ms / base_total * 100.0) if base_total > 0 else 0.0

    if max_other is not None and max_other > max_other_cpus:
        status = "inconclusive"
    elif total_delta_pct > total_regression_pct or regressed:
        status = "slower"
    elif total_delta_pct < faster_pct:
        status = "faster"
    else:
        status = "no_regression"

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
        base_total_ms=round(base_total, 3),
        head_total_ms=round(head_total, 3),
        total_delta_ms=round(total_delta_ms, 3),
        total_delta_pct=round(total_delta_pct, 2),
        base_peak_bytes=base_peak,
        head_peak_bytes=head_peak,
        queries=comparisons,
        regressed_queries=regressed,
        passed_count=len(comparisons),
        total_count=len(comparisons),
        simd_ok=True,
        max_spilled_bytes=0,
    )


def _fmt_sec(ms: float) -> str:
    return f"{ms / 1000.0:.2f} s"


def _fmt_delta_ms(ms: float) -> str:
    sign = "+" if ms >= 0 else "-"
    abs_ms = abs(ms)
    if abs_ms >= 1000.0:
        return f"{sign}{abs_ms / 1000.0:.2f} s"
    return f"{sign}{abs_ms:.0f} ms"


def _fmt_pct(pct: float) -> str:
    if abs(pct) < 0.05:
        pct = 0.0
    return f"{pct:+.1f}%"


def _fmt_mib(num_bytes: int) -> str:
    return f"{num_bytes / (1024 * 1024):,.0f} MiB"


def render_comment(
    result: SmokeResult,
    *,
    mover_pct: float = DEFAULT_MOVER_PCT,
    mover_ms: float = DEFAULT_MOVER_MS,
) -> str:
    """Render the sticky PR comment Markdown."""
    verdict_labels = {
        "no_regression": "no regression",
        "slower": "slower",
        "faster": "faster",
        "inconclusive": "inconclusive (noisy host)",
        "failed": "failed",
    }
    label = verdict_labels.get(result.status, result.status)
    headline_suffix = ""
    if result.total_delta_pct is not None and result.status != "failed":
        headline_suffix = f" ({_fmt_pct(result.total_delta_pct)})"

    pin_text = f"{result.threads} pinned physical cores" if result.pinned else f"{result.threads} threads (unpinned)"
    bg_text = f", bg CPU {result.max_other_cpus:.2f}" if result.max_other_cpus is not None else ""
    lines = [
        COMMENT_MARKER,
        f"### TPC-H smoke (SF {result.scale}, {result.threads}t): {label}{headline_suffix}",
        "",
        f"`{result.head_sha[:8]}` vs merge-base `{result.base_sha[:8]}` on `{result.host}` "
        f"({pin_text}, {result.rounds} interleaved round{'s' if result.rounds != 1 else ''}{bg_text})",
        "",
    ]

    if result.status == "failed":
        side = result.failure_side or "head"
        phase = result.failure_phase or "run"
        lines.append(f"- **Failure:** `{side}` failed during `{phase}`")
        if result.failure_detail:
            detail_lines = result.failure_detail.strip().splitlines()
            if len(detail_lines) == 1:
                lines.append(f"- **Detail:** {detail_lines[0]}")
            else:
                lines.append("")
                lines.append("<details><summary>Error output</summary>")
                lines.append("")
                lines.append("```text")
                lines.extend(detail_lines[-40:])
                lines.append("```")
                lines.append("</details>")
        return "\n".join(lines) + "\n"

    assert result.base_total_ms is not None and result.head_total_ms is not None
    assert result.total_delta_ms is not None and result.total_delta_pct is not None
    lines.append(
        f"- **Total median:** {_fmt_sec(result.base_total_ms)} -> {_fmt_sec(result.head_total_ms)} "
        f"(**{_fmt_delta_ms(result.total_delta_ms)} / {_fmt_pct(result.total_delta_pct)}**)"
    )
    if result.base_peak_bytes is not None and result.head_peak_bytes is not None:
        mem_pct = (
            ((result.head_peak_bytes - result.base_peak_bytes) / result.base_peak_bytes * 100.0)
            if result.base_peak_bytes > 0
            else 0.0
        )
        lines.append(
            f"- **Peak working memory:** {_fmt_mib(result.base_peak_bytes)} -> "
            f"{_fmt_mib(result.head_peak_bytes)} ({_fmt_pct(mem_pct)})"
        )
    lines.append(
        f"- **Checks:** {result.passed_count}/{result.total_count} golden answers pass, "
        f"SIMD audit {'pass' if result.simd_ok else 'fail'}, {result.max_spilled_bytes} spill"
    )
    if result.regressed_queries:
        lines.append(f"- **Regressed queries:** {', '.join(result.regressed_queries)}")

    movers = [
        q for q in result.queries if abs(q.delta_pct) >= mover_pct and abs(q.delta_ms) >= mover_ms
    ]
    movers.sort(key=lambda q: q.delta_pct, reverse=True)
    if movers:
        lines.extend([
            "",
            f"#### Queries moving >= {mover_pct:g}% (and >= {mover_ms:g} ms)",
            "",
            "| Query | Base | Head | Delta |",
            "| --- | ---: | ---: | ---: |",
        ])
        for q in movers:
            lines.append(
                f"| {q.query} | {_fmt_sec(q.base_ms)} | {_fmt_sec(q.head_ms)} | "
                f"{_fmt_pct(q.delta_pct)} ({_fmt_delta_ms(q.delta_ms)}) |"
            )

    if result.queries:
        lines.extend([
            "",
            f"<details><summary>All {len(result.queries)} queries</summary>",
            "",
            "| Query | Base | Head | Delta | Peak mem |",
            "| --- | ---: | ---: | ---: | ---: |",
        ])
        for q in result.queries:
            lines.append(
                f"| {q.query} | {_fmt_sec(q.base_ms)} | {_fmt_sec(q.head_ms)} | "
                f"{_fmt_pct(q.delta_pct)} ({_fmt_delta_ms(q.delta_ms)}) | {_fmt_mib(q.head_peak_bytes)} |"
            )
        lines.append("")
        lines.append("</details>")

    return "\n".join(lines) + "\n"


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    if extra:
        env.update(extra)
    return env


def _git_env_with_token(token: str | None, tmpdir: Path) -> dict[str, str]:
    env = _clean_env({"GIT_TERMINAL_PROMPT": "0"})
    if not token:
        return env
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
    env["GIT_ASKPASS"] = str(askpass)
    env["QUIXOTE_GIT_TOKEN"] = token
    # Clear any host credential.helper so git authenticates with the scoped App token.
    env["GIT_CONFIG_COUNT"] = "1"
    env["GIT_CONFIG_KEY_0"] = "credential.helper"
    env["GIT_CONFIG_VALUE_0"] = ""
    return env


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
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise RuntimeError(f"command timed out after {timeout:g}s: {' '.join(cmd)}") from exc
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
        _run_checked(["git", "clone", "--no-checkout", url, str(repo_dir)], cwd=repo_dir.parent, env=env, timeout=600)


def fetch_pr_commits(
    repo_dir: Path,
    *,
    base_ref: str,
    pr_number: int,
    expected_head_sha: str,
    token: str | None,
) -> str:
    """Fetch base branch and PR head, verify the exact head SHA, and return merge-base."""
    with tempfile.TemporaryDirectory() as tmp:
        env = _git_env_with_token(token, Path(tmp))
        _run_checked(
            [
                "git",
                "fetch",
                "--no-tags",
                "origin",
                f"+refs/heads/{base_ref}:refs/remotes/origin/{base_ref}",
                f"+refs/pull/{pr_number}/head:refs/remotes/origin/pr/{pr_number}",
            ],
            cwd=repo_dir,
            env=env,
            timeout=300,
        )
    fetched = _run_checked(
        ["git", "rev-parse", f"refs/remotes/origin/pr/{pr_number}"],
        cwd=repo_dir,
    ).stdout.strip()
    if fetched != expected_head_sha:
        raise HeadMovedError(f"PR #{pr_number} head moved during fetch: expected {expected_head_sha}, got {fetched}")
    return _run_checked(
        ["git", "merge-base", f"refs/remotes/origin/{base_ref}", expected_head_sha],
        cwd=repo_dir,
    ).stdout.strip()


def prepare_worktree_and_build(
    repo_dir: Path,
    worktree_dir: Path,
    build_dir: Path,
    sha: str,
    *,
    build_jobs: int | None = None,
    build_timeout: float = 1800.0,
) -> None:
    """Checkout `sha` in a persistent worktree and build Quixote with -O2 -g0 -DNDEBUG."""
    stamp_file = build_dir / ".built-sha"
    worktree_dir.parent.mkdir(parents=True, exist_ok=True)
    build_dir.parent.mkdir(parents=True, exist_ok=True)

    if not (worktree_dir / ".git").exists():
        _run_checked(["git", "worktree", "prune"], cwd=repo_dir)
        _run_checked(["git", "worktree", "add", "--detach", str(worktree_dir), sha], cwd=repo_dir)
    else:
        current = _run_checked(["git", "rev-parse", "HEAD"], cwd=worktree_dir).stdout.strip()
        venv_python = worktree_dir / ".venv" / "bin" / "python"
        if (
            current == sha
            and venv_python.exists()
            and stamp_file.exists()
            and stamp_file.read_text(encoding="utf-8").strip() == sha
        ):
            return
        _run_checked(["git", "checkout", "--force", "--detach", sha], cwd=worktree_dir)
        _run_checked(["git", "clean", "-fdx", "-e", ".venv", "-e", "build"], cwd=worktree_dir)

    env = _clean_env()
    if build_jobs is not None:
        env["CMAKE_BUILD_PARALLEL_LEVEL"] = str(build_jobs)

    _run_checked(
        ["uv", "sync", "--managed-python", "--locked", "--no-install-project", "--group", "dev", "--group", "interop"],
        cwd=worktree_dir,
        env=env,
        timeout=600,
    )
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
    if shutil.which("ccache"):
        install_cmd.extend([
            "-C",
            "cmake.define.CMAKE_C_COMPILER_LAUNCHER=ccache",
            "-C",
            "cmake.define.CMAKE_CXX_COMPILER_LAUNCHER=ccache",
        ])
    _run_checked(install_cmd, cwd=worktree_dir, env=env, timeout=build_timeout)
    stamp_file.parent.mkdir(parents=True, exist_ok=True)
    stamp_file.write_text(sha + "\n", encoding="utf-8")


def _run_eval_once(
    worktree_dir: Path,
    build_dir: Path,
    data_dir: Path,
    out_path: Path,
    *,
    threads: int,
    io_threads: int,
    runs_per_round: int,
    memory_limit: str,
    query_memory_limit: str,
    pinned_cpus: list[int],
    numa_node: int,
    max_background_cpus: float | None,
    quiet_timeout: float,
    eval_timeout: float,
) -> tuple[dict[str, Any], float | None]:
    watched = tpch_suite.monitored_cpus(pinned_cpus)
    if max_background_cpus is not None and tpch_suite.busy_cpu_seconds(watched) is not None:
        try:
            tpch_suite.wait_until_quiet(watched, max_background_cpus, quiet_timeout)
        except RuntimeError:
            # Proceed so we still measure and let `other_cpus_avg` classify noise honestly.
            pass

    cmd = [
        "uv",
        "run",
        "--no-sync",
        "python",
        "benchmarks/tpch/eval.py",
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
        "--json-out",
        str(out_path.resolve()),
    ]
    if pinned_cpus:
        cpu_str = ",".join(str(c) for c in pinned_cpus)
        cmd = ["numactl", f"--physcpubind={cpu_str}", f"--membind={numa_node}", *cmd]

    started = time.monotonic()
    busy_before = tpch_suite.busy_cpu_seconds(watched)
    own_before = _children_cpu_seconds()
    proc = subprocess.Popen(
        cmd,
        cwd=worktree_dir,
        env=_clean_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=eval_timeout)
    except subprocess.TimeoutExpired as exc:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise RuntimeError(f"eval.py timed out after {eval_timeout:g}s") from exc

    wall = max(time.monotonic() - started, 1e-6)
    other_cpus_avg: float | None = None
    if busy_before is not None:
        busy_after = tpch_suite.busy_cpu_seconds(watched)
        if busy_after is not None:
            own = _children_cpu_seconds() - own_before
            other_s = max(0.0, (busy_after - busy_before) - own)
            other_cpus_avg = other_s / wall

    if out_path.exists():
        report = json.loads(out_path.read_text(encoding="utf-8"))
        if proc.returncode != 0:
            # Prefer structured failure info from eval.py JSON if available.
            return report, other_cpus_avg
        return report, other_cpus_avg
    if proc.returncode != 0:
        tail = "\n".join((out or "").splitlines()[-40:])
        raise RuntimeError(f"eval.py exited {proc.returncode}\n{tail}")
    raise RuntimeError(f"eval.py exited 0 without writing {out_path}")


def _children_cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def run_paired_comparison(
    repo_dir: Path,
    work_dir: Path,
    data_dir: Path,
    *,
    base_sha: str,
    head_sha: str,
    threads: int = DEFAULT_THREADS,
    io_threads: int = DEFAULT_IO_THREADS,
    rounds: int = DEFAULT_ROUNDS,
    runs_per_round: int = DEFAULT_RUNS_PER_ROUND,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    query_memory_limit: str = DEFAULT_QUERY_MEMORY_LIMIT,
    pin: str = "physical",
    numa_node: int = 0,
    max_other_cpus: float = DEFAULT_MAX_OTHER_CPUS,
    noisy_retries: int = 1,
    quiet_timeout: float = 120.0,
    build_jobs: int | None = None,
    host_label: str | None = None,
) -> SmokeResult:
    """Build base and head in persistent worktrees and run interleaved TPC-H rounds."""
    host = host_label or socket.gethostname()
    manifest_path = data_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"TPC-H dataset manifest not found: {manifest_path}")
    scale = str(json.loads(manifest_path.read_text(encoding="utf-8")).get("scale", "?"))

    pinned_cpus: list[int] = []
    if pin == "physical" and sys.platform == "linux" and shutil.which("numactl"):
        cores = tpch_cpus.physical_cores(numa_node)
        if len(cores) < threads:
            raise RuntimeError(f"NUMA node {numa_node} has only {len(cores)} physical cores, need {threads}")
        pinned_cpus = cores[:threads]

    wt_base = work_dir / "worktrees" / "base"
    wt_head = work_dir / "worktrees" / "head"
    bld_base = work_dir / "builds" / "base"
    bld_head = work_dir / "builds" / "head"

    for side_name, wt, bld, sha in (("base", wt_base, bld_base, base_sha), ("head", wt_head, bld_head, head_sha)):
        try:
            prepare_worktree_and_build(repo_dir, wt, bld, sha, build_jobs=build_jobs)
        except Exception as exc:
            return SmokeResult(
                status="failed",
                base_sha=base_sha,
                head_sha=head_sha,
                scale=scale,
                host=host,
                threads=threads,
                rounds=rounds,
                pinned=bool(pinned_cpus),
                failure_side=side_name,
                failure_phase="build",
                failure_detail=str(exc),
            )

    last_result: SmokeResult | None = None
    for attempt in range(noisy_retries + 1):
        base_reports: list[dict[str, Any]] = []
        head_reports: list[dict[str, Any]] = []
        other_samples: list[float] = []
        with tempfile.TemporaryDirectory(prefix="quixote-smoke-") as tmp:
            tmp_path = Path(tmp)
            for idx in range(rounds):
                # Interleave AB, BA, AB... to cancel linear host/thermal drift.
                pair = (("base", wt_base, bld_base), ("head", wt_head, bld_head))
                if idx % 2 == 1:
                    pair = (pair[1], pair[0])
                for side_name, wt, bld in pair:
                    out_json = tmp_path / f"r{idx}-{side_name}.json"
                    try:
                        report, other_avg = _run_eval_once(
                            wt,
                            bld,
                            data_dir,
                            out_json,
                            threads=threads,
                            io_threads=io_threads,
                            runs_per_round=runs_per_round,
                            memory_limit=memory_limit,
                            query_memory_limit=query_memory_limit,
                            pinned_cpus=pinned_cpus,
                            numa_node=numa_node,
                            max_background_cpus=max_other_cpus,
                            quiet_timeout=quiet_timeout,
                            eval_timeout=1800.0,
                        )
                    except Exception as exc:
                        return SmokeResult(
                            status="failed",
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=scale,
                            host=host,
                            threads=threads,
                            rounds=rounds,
                            pinned=bool(pinned_cpus),
                            failure_side=side_name,
                            failure_phase="eval",
                            failure_detail=str(exc),
                        )
                    if other_avg is not None:
                        other_samples.append(other_avg)
                    if side_name == "base":
                        base_reports.append(report)
                    else:
                        head_reports.append(report)
                    err = _validate_eval_report(report, side_name)
                    if err is not None:
                        return SmokeResult(
                            status="failed",
                            base_sha=base_sha,
                            head_sha=head_sha,
                            scale=scale,
                            host=host,
                            threads=threads,
                            rounds=rounds,
                            pinned=bool(pinned_cpus),
                            max_other_cpus=round(max(other_samples), 2) if other_samples else None,
                            failure_side=side_name,
                            failure_phase="eval",
                            failure_detail=err,
                            simd_ok=bool((report.get("summary") or {}).get("simd_ok")),
                        )

        last_result = compare_round_reports(
            base_reports,
            head_reports,
            base_sha=base_sha,
            head_sha=head_sha,
            host=host,
            threads=threads,
            pinned=bool(pinned_cpus),
            other_cpus_samples=other_samples,
            max_other_cpus=max_other_cpus,
        )
        if last_result.status != "inconclusive" or attempt == noisy_retries:
            return last_result
        time.sleep(30.0)

    assert last_result is not None
    return last_result


class GitHubAPI(Protocol):
    def get_token(self, repo: str) -> str: ...
    def list_open_prs(self, repo: str) -> list[PullRequest]: ...
    def list_pr_files(self, repo: str, number: int) -> list[str]: ...
    def upsert_sticky_comment(
        self, repo: str, number: int, body: str, *, comment_id: int | None = None, marker: str = COMMENT_MARKER
    ) -> int: ...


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
    max_runs: int = 1,
    max_other_cpus: float = DEFAULT_MAX_OTHER_CPUS,
    dry_run: bool = False,
    build_jobs: int | None = None,
    host_label: str | None = None,
    now_fn: Any = time.time,
    compare_fn: Any = run_paired_comparison,
    fetch_fn: Any = fetch_pr_commits,
    ensure_clone_fn: Any = ensure_repo_clone,
) -> list[dict[str, Any]]:
    """Run one polling tick: discover PRs, apply settle/cooldown rules, benchmark eligible PRs."""
    state = PollerState.load(state_path)
    now = float(now_fn())
    if state.rate_limit_until is not None and now < state.rate_limit_until:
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
    eligible: list[tuple[PullRequest, PRRecord]] = []
    for pr in open_prs:
        key = str(pr.number)
        ok, reason, updated = evaluate_pr_eligibility(
            pr,
            state.prs.get(key),
            now=now,
            settle_seconds=settle_seconds,
            cooldown_seconds=cooldown_seconds,
            include_drafts=include_drafts,
        )
        if updated is not None:
            state.prs[key] = updated
        print(f"PR #{pr.number} ({pr.head_sha[:8]}): {reason}", flush=True)
        if ok and updated is not None:
            eligible.append((pr, updated))

    state.save(state_path)
    eligible.sort(key=lambda pair: (pair[1].sha_first_seen_at, pair[0].number))

    outcomes: list[dict[str, Any]] = []
    repo_dir = work_dir / "repo"
    runs_completed = 0

    for pr, rec in eligible:
        if runs_completed >= max_runs:
            break
        files = client.list_pr_files(repo, pr.number)
        if is_docs_only(files):
            rec.last_skipped_sha = pr.head_sha
            state.prs[str(pr.number)] = rec
            state.save(state_path)
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): skipped (docs only)", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "skipped_docs_only"})
            continue

        if dry_run:
            print(f"PR #{pr.number} ({pr.head_sha[:8]}): dry-run would benchmark", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "dry_run"})
            runs_completed += 1
            continue

        token = client.get_token(repo)
        ensure_clone_fn(repo_dir, repo, token)
        try:
            base_sha = fetch_fn(
                repo_dir,
                base_ref=pr.base_ref,
                pr_number=pr.number,
                expected_head_sha=pr.head_sha,
                token=token,
            )
        except HeadMovedError as exc:
            print(f"PR #{pr.number}: {exc}; deferring to next tick", flush=True)
            outcomes.append({"pr": pr.number, "head_sha": pr.head_sha, "action": "head_moved"})
            continue
        result = compare_fn(
            repo_dir,
            work_dir,
            data_dir,
            base_sha=base_sha,
            head_sha=pr.head_sha,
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
        )
        comment_body = render_comment(result)
        comment_id = client.upsert_sticky_comment(
            repo,
            pr.number,
            comment_body,
            comment_id=rec.comment_id,
        )
        finished_at = float(now_fn())
        rec.last_run_at = finished_at
        if result.status != "inconclusive":
            rec.last_benchmarked_sha = pr.head_sha
        rec.comment_id = comment_id
        state.prs[str(pr.number)] = rec
        state.save(state_path)

        runs_dir = work_dir / "runs"
        runs_dir.mkdir(parents=True, exist_ok=True)
        (runs_dir / f"pr-{pr.number}-{pr.head_sha[:8]}.json").write_text(
            json.dumps(asdict(result), indent=2) + "\n",
            encoding="utf-8",
        )
        outcomes.append(
            {
                "pr": pr.number,
                "head_sha": pr.head_sha,
                "base_sha": base_sha,
                "status": result.status,
                "comment_id": comment_id,
                "action": "commented",
            }
        )
        runs_completed += 1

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
    parser.add_argument("--rounds", type=int, default=DEFAULT_ROUNDS, help="Interleaved base/head rounds")
    parser.add_argument("--runs-per-round", type=int, default=DEFAULT_RUNS_PER_ROUND)
    parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT)
    parser.add_argument("--query-memory-limit", default=DEFAULT_QUERY_MEMORY_LIMIT)
    parser.add_argument("--pin", choices=("physical", "none"), default="physical")
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--max-other-cpus", type=float, default=DEFAULT_MAX_OTHER_CPUS)
    parser.add_argument("--build-jobs", type=int, default=None, help="Override CMAKE_BUILD_PARALLEL_LEVEL")
    parser.add_argument("--host-label", default=None, help="Host name shown in comment")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p_cmp = sub.add_parser("compare", help="Run a paired base vs head TPC-H comparison locally")
    _add_bench_args(p_cmp)
    p_cmp.add_argument("--repo-dir", type=Path, default=REPO_ROOT, help="Git repository containing base and head")
    p_cmp.add_argument("--base", required=True, help="Base revision (SHA, ref, or merge-base)")
    p_cmp.add_argument("--head", required=True, help="Head revision (SHA or ref)")
    p_cmp.add_argument("--json-out", type=Path, default=None)
    p_cmp.add_argument("--markdown-out", type=Path, default=None)

    p_poll = sub.add_parser("poll", help="Poll open PRs and post sticky TPC-H smoke comments")
    _add_bench_args(p_poll)
    p_poll.add_argument("--repo", required=True, help="GitHub repository (owner/name)")
    p_poll.add_argument("--state-file", type=Path, default=None, help="Default: <work-dir>/state.json")
    p_poll.add_argument("--lock-file", type=Path, default=None, help="Default: <work-dir>/poller.lock")
    p_poll.add_argument("--settle-seconds", type=float, default=DEFAULT_SETTLE_SECONDS)
    p_poll.add_argument("--cooldown-seconds", type=float, default=DEFAULT_COOLDOWN_SECONDS)
    p_poll.add_argument("--include-drafts", action="store_true")
    p_poll.add_argument("--max-runs", type=int, default=1, help="Max PRs benchmarked per tick")
    p_poll.add_argument("--dry-run", action="store_true", help="Evaluate PRs without building or commenting")
    p_poll.add_argument("--github-api-base", default="https://api.github.com")
    p_poll.add_argument("--github-app-id", default=None)
    p_poll.add_argument("--github-app-key", default=None)
    p_poll.add_argument("--github-installation-id", default=None)
    p_poll.add_argument("--github-token", default=None)

    args = parser.parse_args(argv)

    if args.command == "compare":
        repo_dir = args.repo_dir.resolve()
        base_sha = _run_checked(["git", "rev-parse", args.base], cwd=repo_dir).stdout.strip()
        head_sha = _run_checked(["git", "rev-parse", args.head], cwd=repo_dir).stdout.strip()
        result = run_paired_comparison(
            repo_dir,
            args.work_dir.resolve(),
            args.data_dir.resolve(),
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
            max_other_cpus=args.max_other_cpus,
            build_jobs=args.build_jobs,
            host_label=args.host_label,
        )
        markdown = render_comment(result)
        print(markdown, flush=True)
        if args.json_out:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps(asdict(result), indent=2) + "\n", encoding="utf-8")
        if args.markdown_out:
            args.markdown_out.parent.mkdir(parents=True, exist_ok=True)
            args.markdown_out.write_text(markdown, encoding="utf-8")
        return 1 if result.status == "failed" else 0

    work_dir = args.work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    state_path = (args.state_file or (work_dir / "state.json")).resolve()
    lock_path = (args.lock_file or (work_dir / "poller.lock")).resolve()
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    with lock_path.open("a+") as lock_fd:
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another poller run holds the lock; exiting cleanly", flush=True)
            return 0
        client = _build_github_client(args)
        poll_once(
            client,
            repo=args.repo,
            work_dir=work_dir,
            data_dir=args.data_dir.resolve(),
            state_path=state_path,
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
            max_runs=args.max_runs,
            max_other_cpus=args.max_other_cpus,
            dry_run=args.dry_run,
            build_jobs=args.build_jobs,
            host_label=args.host_label,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
