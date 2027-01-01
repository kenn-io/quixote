"""Tests for benchmarks/tpch/pr_smoke.py."""
from __future__ import annotations

import base64
import fcntl
from http.server import BaseHTTPRequestHandler, HTTPServer
import http.client
import json
import math
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import threading
import time
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import pr_smoke


def _b64url_decode(segment: str) -> bytes:
    pad = "=" * ((4 - len(segment) % 4) % 4)
    return base64.urlsafe_b64decode(segment + pad)


def _eval_report(
    timings_ms: dict[str, float],
    *,
    scale: str = "100",
    peak_bytes: int = 512 * 1024 * 1024,
    failed_query: str | None = None,
    simd_ok: bool = True,
    spilled_query: str | None = None,
) -> dict[str, Any]:
    queries = []
    passed = 0
    failed = 0
    for qname, ms in timings_ms.items():
        if qname == failed_query:
            failed += 1
            queries.append({
                "query": qname,
                "status": "fail",
                "median_ms": None,
                "peak_working_bytes": 0,
                "total_spilled_bytes": 0,
                "error": "row mismatch",
            })
        else:
            passed += 1
            queries.append({
                "query": qname,
                "status": "pass",
                "median_ms": ms,
                "peak_working_bytes": peak_bytes,
                "total_spilled_bytes": 4096 if qname == spilled_query else 0,
                "error": None,
            })
    return {
        "scale": scale,
        "threads": 16,
        "summary": {
            "passed": passed,
            "failed": failed,
            "unimplemented": 0,
            "total": len(queries),
            "simd_ok": simd_ok,
            "simd_status": "pass" if simd_ok else "fail",
        },
        "simd": {
            "ok": simd_ok,
            "status": "pass" if simd_ok else "fail",
            "symmetry_gaps": [],
            "errors": [] if simd_ok else ["missing AVX2"],
        },
        "queries": queries,
    }


def _small_report(run_us: float = 50.0) -> dict[str, Any]:
    return {threads: {query: {"plan": 20.0, "run": run_us} for query in ("SELECT 1", "join")} for threads in ("1", "8")}


@pytest.fixture(autouse=True)
def small_runs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The sides that ran the small queries, one after the other. Their times are equal."""
    runs: list[str] = []

    def run(wt: Path, **kwargs: Any) -> dict[str, Any]:
        runs.append(wt.name)
        return _small_report()

    monkeypatch.setattr(pr_smoke, "_run_small_queries", run)
    return runs


class _PrHeads:
    """For a client whose pull requests stay open and get no new commit during a run."""

    def get_pr_head(self, repo: str, number: int) -> tuple[str, str, bool]:
        return next((pr.head_sha, pr.base_ref, True) for pr in self.list_open_prs(repo) if pr.number == number)


def _make_pr(
    number: int = 42,
    head_sha: str = "aaaa1111bbbb2222cccc3333dddd4444eeee5555",
    *,
    draft: bool = False,
    is_fork: bool = False,
    base_ref: str = "main",
    author: str = "alice",
    author_type: str = "User",
    head_repo: str | None = None,
    base_repo: str | None = "acme/quixote",
    head_repo_owner: str | None = None,
    head_repo_owner_type: str | None = None,
    goes_first: bool = False,
) -> pr_smoke.PullRequest:
    resolved_head_repo = head_repo if head_repo is not None else ("outsider/quixote" if is_fork else "acme/quixote")
    resolved_head_owner = head_repo_owner if head_repo_owner is not None else ("outsider" if is_fork else "acme")
    resolved_head_owner_type = (
        head_repo_owner_type if head_repo_owner_type is not None else ("User" if is_fork else "Organization")
    )
    return pr_smoke.PullRequest(
        number=number,
        head_sha=head_sha,
        base_ref=base_ref,
        draft=draft,
        is_fork=is_fork,
        author=author,
        author_type=author_type,
        head_repo=resolved_head_repo,
        base_repo=base_repo,
        head_repo_owner=resolved_head_owner,
        head_repo_owner_type=resolved_head_owner_type,
        goes_first=goes_first,
    )


def test_standalone_uv_run_needs_no_project_dependencies(tmp_path: Path) -> None:
    """PEP 723 inline metadata lets `uv run pr_smoke.py` start without pyarrow or .venv."""
    env = {k: v for k, v in os.environ.items() if k not in ("VIRTUAL_ENV", "PYTHONPATH", "UV_PROJECT_ENVIRONMENT")}
    proc = subprocess.run(
        ["uv", "run", str(REPO_ROOT / "benchmarks" / "tpch" / "pr_smoke.py"), "--help"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "compare" in proc.stdout and "poll" in proc.stdout


def test_sign_jwt_rs256_produces_verifiable_signature(tmp_path: Path) -> None:
    priv = tmp_path / "app.pem"
    pub = tmp_path / "app.pub.pem"
    subprocess.run(["openssl", "genrsa", "-out", str(priv), "2048"], check=True, capture_output=True)
    subprocess.run(["openssl", "rsa", "-in", str(priv), "-pubout", "-out", str(pub)], check=True, capture_output=True)

    token = pr_smoke.sign_jwt_rs256("123456", priv, now=1_700_000_000)
    header_b64, payload_b64, sig_b64 = token.split(".")
    assert json.loads(_b64url_decode(header_b64)) == {"alg": "RS256", "typ": "JWT"}
    assert json.loads(_b64url_decode(payload_b64)) == {"iat": 1_699_999_940, "exp": 1_700_000_540, "iss": "123456"}

    sig_file = tmp_path / "sig.bin"
    sig_file.write_bytes(_b64url_decode(sig_b64))
    verify = subprocess.run(
        ["openssl", "dgst", "-sha256", "-verify", str(pub), "-signature", str(sig_file)],
        input=f"{header_b64}.{payload_b64}".encode("ascii"),
        capture_output=True,
        check=False,
    )
    assert verify.returncode == 0, verify.stderr.decode()


def test_sign_jwt_rs256_rejects_missing_key_and_empty_app_id(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="App ID"):
        pr_smoke.sign_jwt_rs256("  ", tmp_path / "missing.pem")
    with pytest.raises(FileNotFoundError):
        pr_smoke.sign_jwt_rs256("42", tmp_path / "missing.pem")


def test_github_client_app_auth_fork_comment_and_errors(tmp_path: Path) -> None:
    priv = tmp_path / "app.pem"
    subprocess.run(["openssl", "genrsa", "-out", str(priv), "2048"], check=True, capture_output=True)

    recorded: list[tuple[str, str, str, Any]] = []
    comments: list[dict[str, Any]] = [
        {"id": 100, "body": f"quoting {pr_smoke.COMMENT_MARKER}", "user": {"login": "alice", "type": "User"}}
    ]
    next_comment_id = [500]
    token_mint_count = [0]
    server_port = [0]
    fail_post_500 = [False]

    class FakeGitHub(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

        def _send(self, code: int, payload: Any, headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def _read_body(self) -> Any:
            n = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(n).decode("utf-8")) if n else None

        def do_GET(self) -> None:  # noqa: N802
            auth = self.headers.get("Authorization", "")
            recorded.append(("GET", self.path, auth, None))
            if self.path == "/repos/acme/quixote/installation":
                self._send(200, {"id": 9876})
                return
            if self.path == "/repos/acme/quixote/pulls?state=open&per_page=100":
                host = f"http://127.0.0.1:{server_port[0]}"
                self._send(
                    200,
                    [
                        {
                            "number": 10,
                            "draft": False,
                            "labels": [{"name": "run-windows"}, {"name": "smoke-first"}],
                            "user": {"login": "alice", "type": "User"},
                            "head": {
                                "sha": "1111" * 10,
                                "repo": {"full_name": "acme/quixote", "owner": {"login": "acme", "type": "Organization"}},
                            },
                            "base": {"ref": "main", "repo": {"full_name": "acme/quixote"}},
                        }
                    ],
                    headers={"Link": f'<{host}/repos/acme/quixote/pulls?state=open&per_page=100&page=2>; rel="next"'},
                )
                return
            if self.path == "/repos/acme/quixote/pulls?state=open&per_page=100&page=2":
                self._send(
                    200,
                    [
                        {
                            "number": 11,
                            "draft": False,
                            "labels": [{"name": "run-windows"}],
                            "user": {"login": "outsider", "type": "User"},
                            "head": {
                                "sha": "2222" * 10,
                                "repo": {"full_name": "outsider/quixote", "owner": {"login": "outsider", "type": "User"}},
                            },
                            "base": {"ref": "main", "repo": {"full_name": "acme/quixote"}},
                        },
                        {
                            "number": 12,
                            "draft": False,
                            "user": {"login": "ghost", "type": "User"},
                            "head": {"sha": "3333" * 10, "repo": None},
                            "base": {"ref": "main", "repo": {"full_name": "acme/quixote"}},
                        },
                    ],
                )
                return
            if self.path == "/repos/acme/quixote/collaborators/alice/permission":
                self._send(200, {"permission": "write", "role_name": "write"})
                return
            if self.path == "/repos/acme/quixote/collaborators/outsider/permission":
                self._send(200, {"permission": "read", "role_name": "read"})
                return
            if self.path == "/repos/acme/quixote/collaborators/dependabot%5Bbot%5D/permission":
                self._send(200, {"permission": "none", "role_name": ""})
                return
            if self.path == "/repos/acme/quixote/collaborators/missing-user/permission":
                self._send(404, {"message": "Not Found"})
                return
            if self.path == "/repos/acme/quixote/collaborators/error-user/permission":
                self._send(500, {"message": "server error"})
                return
            if self.path == "/repos/acme/quixote/issues/10/comments?per_page=100":
                self._send(200, comments)
                return
            if self.path.startswith("/repos/acme/quixote/issues/comments/"):
                found = [c for c in comments if c["id"] == int(self.path.rsplit("/", 1)[1])]
                self._send(200, found[0]) if found else self._send(404, {"message": "Not Found"})
                return
            if self.path == "/repos/acme/quixote/git/ref/heads/main":
                self._send(200, {"object": {"sha": "5169a2bb" * 5}})
                return
            if self.path == "/repos/acme/quixote/pulls/99/files?per_page=100":
                self._send(429, {"message": "secondary limit"}, headers={"Retry-After": "120"})
                return
            self._send(404, {"message": f"unexpected GET {self.path}"})

        def do_PATCH(self) -> None:  # noqa: N802
            body = self._read_body()
            recorded.append(("PATCH", self.path, self.headers.get("Authorization", ""), body))
            found = [c for c in comments if self.path == f"/repos/acme/quixote/issues/comments/{c['id']}"]
            if not found:
                self._send(404, {"message": "Not Found"})
                return
            found[0]["body"] = body["body"]
            self._send(200, found[0])

        def do_POST(self) -> None:  # noqa: N802
            auth = self.headers.get("Authorization", "")
            body = self._read_body()
            recorded.append(("POST", self.path, auth, body))
            if self.path == "/app/installations/9876/access_tokens":
                token_mint_count[0] += 1
                self._send(201, {"token": f"ghs_test_token_{token_mint_count[0]}", "expires_at": "2099-01-01T00:00:00Z"})
                return
            if self.path == "/repos/acme/quixote/issues/10/comments":
                if fail_post_500[0]:
                    self._send(500, {"message": "server error"})
                    return
                cid = next_comment_id[0]
                next_comment_id[0] += 1
                rec = {"id": cid, "body": body["body"], "user": {"login": "quixote-smoke[bot]", "type": "Bot"}}
                comments.append(rec)
                self._send(201, rec)
                return
            self._send(404, {"message": f"unexpected POST {self.path}"})

    server = HTTPServer(("127.0.0.1", 0), FakeGitHub)
    server_port[0] = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = pr_smoke.GitHubClient(
            api_base=f"http://127.0.0.1:{server.server_port}",
            app_id="777",
            private_key_path=priv,
        )
        prs = client.list_open_prs("acme/quixote")
        assert [(p.number, p.is_fork, p.author, p.author_type, p.head_repo, p.head_repo_owner) for p in prs] == [
            (10, False, "alice", "User", "acme/quixote", "acme"),
            (11, True, "outsider", "User", "outsider/quixote", "outsider"),
            (12, True, "ghost", "User", None, None),
        ]
        assert [p.number for p in prs if p.goes_first] == [10]
        assert client.get_collaborator_permission("acme/quixote", "alice") == "write"
        assert client.get_collaborator_permission("acme/quixote", "outsider") == "read"
        assert client.get_collaborator_permission("acme/quixote", "dependabot[bot]") == "none"
        assert client.get_collaborator_permission("acme/quixote", "missing-user") == "none"
        assert client.get_collaborator_permission("acme/quixote", "  ") == "none"
        assert client.get_collaborator_permission("acme/quixote", "..") == "none"
        assert client.get_collaborator_permission("acme/quixote", "../admin") == "none"
        with pytest.raises(pr_smoke.GitHubAPIError) as exc_perm_500:
            client.get_collaborator_permission("acme/quixote", "error-user")
        assert exc_perm_500.value.status == 500
        assert client.get_branch_sha("acme/quixote", "main") == "5169a2bb" * 5
        assert client.get_branch_sha("acme/quixote", "missing") is None

        # Each create_comment call posts a fresh comment without touching earlier ones.
        cid1 = client.create_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv1")
        cid2 = client.create_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv2")
        assert (cid1, cid2) == (500, 501)
        assert [c["id"] for c in comments] == [100, 500, 501]
        assert comments[0]["body"] == f"quoting {pr_smoke.COMMENT_MARKER}"
        assert comments[1]["body"].endswith("v1")
        assert comments[2]["body"].endswith("v2")

        client.update_comment("acme/quixote", cid1, client.get_comment("acme/quixote", cid1) + " outdated")
        assert [c["body"].rsplit("\n", 1)[-1] for c in comments[1:]] == ["v1 outdated", "v2"]
        with pytest.raises(pr_smoke.GitHubAPIError) as exc_gone:
            client.get_comment("acme/quixote", 499)
        assert exc_gone.value.status == 404

        # Server errors propagate to the caller.
        fail_post_500[0] = True
        with pytest.raises(pr_smoke.GitHubAPIError) as exc_500:
            client.create_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv3")
        assert exc_500.value.status == 500
        fail_post_500[0] = False

        # Secondary rate limit (429 + Retry-After) exposes rate_limit_reset.
        with pytest.raises(pr_smoke.GitHubAPIError) as exc_429:
            client.list_pr_files("acme/quixote", 99)
        assert exc_429.value.status == 429 and exc_429.value.rate_limit_reset is not None

        # Verify request contracts in the main test thread.
        assert token_mint_count[0] == 1
        inst_reqs = [r for r in recorded if r[1] == "/repos/acme/quixote/installation"]
        assert len(inst_reqs) == 1 and inst_reqs[0][2].startswith("Bearer ") and inst_reqs[0][2].count(".") == 2
        token_reqs = [r for r in recorded if r[1] == "/app/installations/9876/access_tokens"]
        assert len(token_reqs) == 1
        assert token_reqs[0][3] == {
            "repositories": ["quixote"],
            "permissions": {"contents": "read", "pull_requests": "write"},
        }
        pr_reqs = [r for r in recorded if r[1].startswith("/repos/acme/quixote/pulls?")]
        assert all(r[2] == "Bearer ghs_test_token_1" for r in pr_reqs)
    finally:
        server.shutdown()
        server.server_close()


def test_is_docs_only_and_harness_touch_classification() -> None:
    assert pr_smoke.is_docs_only(["docs/user/sql.md", "README.md", ".github/workflows/ci.yml"]) is True
    assert pr_smoke.is_docs_only(["LICENSE", "NOTICE"]) is True
    assert pr_smoke.is_docs_only([]) is False
    assert pr_smoke.is_docs_only(["docs/user/sql.md", "src/engine/scan.cc"]) is False
    assert pr_smoke.is_docs_only(["benchmarks/tpch/queries.py"]) is False
    assert pr_smoke.is_non_engine_only(["docs/user/sql.md", "tests/tools/test_foo.py"]) is True
    assert pr_smoke.is_non_engine_only(["benchmarks/clickbench/benchdb_runner.py", "tests/tools/test_clickbench_benchdb_runner.py"]) is True
    assert pr_smoke.is_non_engine_only(["benchmarks/tpch/pr_smoke.py", "examples/basic.py", "scripts/workspace.py"]) is True
    assert pr_smoke.is_non_engine_only(["benchmarks/whole_set.py", "benchmarks/query_probe.cc", "benchmarks/CMakeLists.txt", "docs/benchmarking.md"]) is True
    assert pr_smoke.is_non_engine_only(["benchmarks/whole_set.py", "src/sql/planner.cc"]) is False
    assert pr_smoke.is_non_engine_only([]) is False
    assert pr_smoke.is_non_engine_only(["tests/python/test_sql.py", "src/sql/planner.cc"]) is False
    assert pr_smoke.is_non_engine_only(["CMakeLists.txt"]) is False
    assert pr_smoke.touches_tpch_harness(["benchmarks/tpch/queries.py"]) is True
    assert pr_smoke.touches_tpch_harness(["src/engine/scan.cc"]) is False


def test_the_head_of_a_pr_and_its_files_with_the_origin_of_a_rename() -> None:
    class FakeServer(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

        def _send(self, code: int, payload: Any) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/repos/acme/quixote/pulls/5/files?per_page=100":
                self._send(200, [{"filename": "docs/moved.md", "previous_filename": "src/engine/scan.cc"}])
            elif self.path == "/repos/acme/quixote/pulls/6/files?per_page=100":
                self._send(200, [{"filename": "docs/new.md", "previous_filename": "docs/old.md"}])
            elif self.path == "/repos/acme/quixote/pulls/5":
                self._send(200, {"state": "open", "head": {"sha": "abc", "ref": "fix/scan"}, "base": {"sha": "def", "ref": "main"}})
            elif self.path == "/repos/acme/quixote/pulls/6":
                self._send(200, {"state": "closed", "head": {"sha": "123", "ref": "docs/new"}, "base": {"sha": "def", "ref": "next"}})
            else:
                self._send(404, {"message": self.path})

    server = HTTPServer(("127.0.0.1", 0), FakeServer)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = pr_smoke.GitHubClient(api_base=f"http://127.0.0.1:{server.server_port}", token="ghp_alice")
        assert client.get_pr_head("acme/quixote", 5) == ("abc", "main", True)
        assert client.get_pr_head("acme/quixote", 6) == ("123", "next", False)
        # Rename from src/ -> docs/ must NOT be treated as docs-only; docs/ -> docs/ IS docs-only.
        files_moved_src = client.list_pr_files("acme/quixote", 5)
        assert pr_smoke.is_docs_only(files_moved_src) is False
        files_moved_docs = client.list_pr_files("acme/quixote", 6)
        assert pr_smoke.is_docs_only(files_moved_docs) is True
    finally:
        server.shutdown()
        server.server_close()


def test_eligibility_invalidates_cached_decision_when_base_ref_changes() -> None:
    pr_main = _make_pr(head_sha="sha1", base_ref="main")
    rec = pr_smoke.PRRecord(
        last_seen_sha="sha1",
        sha_first_seen_at=1000.0,
        last_seen_base_ref="main",
        last_seen_at=1000.0,
        last_run_at=1500.0,
        last_benchmarked_sha="sha1",
        last_benchmarked_base_ref="main",
    )
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr_main, rec, now=2000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "already_benchmarked")

    # Retargeting PR to release-0.2 invalidates cached decision, resets cooldown, and only waits settle_seconds.
    pr_rel = _make_pr(head_sha="sha1", base_ref="release-0.2")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr_rel, rec, now=2000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    # It waits for a result for that branch since then, also if a push follows.
    _, _, pushed = pr_smoke.evaluate_pr_eligibility(_make_pr(head_sha="sha2", base_ref="release-0.2"), rec, now=2100.0)
    assert pushed is not None and pushed.waiting_since == 2000.0
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr_rel, rec, now=2300.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")

    # Docs-only skip is also invalidated when base_ref changes.
    skip_rec = pr_smoke.PRRecord(
        last_seen_sha="sha1",
        sha_first_seen_at=1000.0,
        last_seen_base_ref="main",
        last_seen_at=1000.0,
        last_skipped_sha="sha1",
        last_skipped_base_ref="main",
    )
    ok, reason, _ = pr_smoke.evaluate_pr_eligibility(pr_main, skip_rec, now=2000.0, settle_seconds=0)
    assert (ok, reason) == (False, "docs_only")
    ok, reason, _ = pr_smoke.evaluate_pr_eligibility(pr_rel, skip_rec, now=2000.0, settle_seconds=0)
    assert (ok, reason) == (True, "eligible")


def test_head_eval_timeout_comments_as_pr_failure_while_base_eval_timeout_is_infra(tmp_path: Path) -> None:
    posted: list[tuple[int, str]] = []
    open_prs = [_make_pr(20, "sha_hang"), _make_pr(21, "sha_base_hang")]

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/exec.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            posted.append((number, body))
            return 900 + number

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        side = "head" if head_sha == "sha_hang" else "base"
        return pr_smoke._failed_result(
            base_sha=base_sha, head_sha=head_sha, scale="100", host="linux-x86_64",
            threads=16, rounds=2, pinned=True, side=side, phase="eval_timeout", detail="eval.py timed out",
        )

    state_path = tmp_path / "state.json"
    out = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, max_runs=5,
        compare_fn=fake_compare, fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert {o["pr"]: o["action"] for o in out} == {20: "commented", 21: "infra_failure"}
    assert [p[0] for p in posted] == [20] and "eval_timeout" in posted[0][1]
    st = pr_smoke.PollerState.load(state_path)
    assert st.prs["20"].last_benchmarked_sha == "sha_hang"
    assert st.prs["21"].last_benchmarked_sha is None


@pytest.mark.parametrize("command", ["compare", "poll"])
def test_no_comparison_starts_while_another_benchmark_has_the_machine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    lock = tmp_path / "machine.lock"
    seen: list[str] = []

    def fake_comparison(*args: Any, **kwargs: Any) -> pr_smoke.SmokeResult:
        seen.append("compared")
        with lock.open("a") as other, pytest.raises(BlockingIOError):
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return pr_smoke._failed_result(
            base_sha="a" * 40, head_sha="b" * 40, scale="100", host="linux-x86_64", threads=2, rounds=1, pinned=True,
            side="base", phase="wheel_build", detail="made up",
        )

    def fake_poll(client: Any, *, compare_fn: Any, **kwargs: Any) -> None:
        compare_fn(tmp_path, tmp_path, tmp_path)

    monkeypatch.setattr(pr_smoke, "run_paired_comparison", fake_comparison)
    monkeypatch.setattr(pr_smoke, "poll_once", fake_poll)
    monkeypatch.setattr(pr_smoke, "_build_github_client", lambda args: None)
    argv = [command, "--data-dir", str(tmp_path), "--work-dir", str(tmp_path / "work"), "--machine-lock", str(lock)]
    argv += ["--base", "HEAD", "--head", "HEAD"] if command == "compare" else ["--repo", "acme/quixote"]

    with lock.open("a") as other:
        fcntl.flock(other, fcntl.LOCK_EX)
        real_flock = fcntl.flock

        def flock(file: Any, operation: int) -> None:
            if operation == fcntl.LOCK_EX:  # The bot has to wait here. The other benchmark ends now.
                assert seen == []
                seen.append("waited")
                real_flock(other, fcntl.LOCK_UN)
            real_flock(file, operation)

        monkeypatch.setattr(fcntl, "flock", flock)
        pr_smoke.main(argv)
    assert seen == ["waited", "compared"]
    with lock.open("a") as other:
        real_flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_compare_rejects_when_workspace_lock_is_held(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    lock_path = work_dir / "poller.lock"
    with lock_path.open("a+") as fd:
        fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        rc = pr_smoke.main([
            "compare",
            "--data-dir", str(tmp_path / "data"),
            "--work-dir", str(work_dir),
            "--base", "HEAD",
            "--head", "HEAD",
        ])
    assert rc == 2


def test_terminate_process_group_sends_sigterm_before_sigkill_and_sigterm_cleans_children(tmp_path: Path) -> None:
    # 1. Child that handles SIGTERM cleanly gets a chance to exit before SIGKILL.
    graceful_marker = tmp_path / "graceful"
    script = tmp_path / "trap_term.py"
    script.write_text(
        "import pathlib, signal, sys, time\n"
        f"signal.signal(signal.SIGTERM, lambda *_: (pathlib.Path({str(graceful_marker)!r}).write_text('ok'), sys.exit(0)))\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    with pytest.raises(TimeoutError):
        pr_smoke._run_checked([sys.executable, str(script)], cwd=tmp_path, timeout=0.3)
    assert graceful_marker.read_text(encoding="utf-8") == "ok"

    # 2. Sending SIGTERM to the production `pr_smoke.main` entry point (with NO test-installed
    # signal handler) terminates and reaps the active child session before exit.
    child_pid_file = tmp_path / "child.pid"
    wrapper = tmp_path / "sigterm_runner.py"
    wrapper.write_text(
        f"import pathlib, subprocess, sys\n"
        f"sys.path.insert(0, {str(REPO_ROOT)!r})\n"
        "from benchmarks.tpch import pr_smoke\n"
        "real_run_checked = pr_smoke._run_checked\n"
        "def fake_run_checked(cmd, **kwargs):\n"
        "    if cmd and cmd[0] == 'git':\n"
        "        return subprocess.CompletedProcess(cmd, 0, 'a' * 40 + '\\n', '')\n"
        "    return real_run_checked(cmd, **kwargs)\n"
        "pr_smoke._run_checked = fake_run_checked\n"
        "def slow_compare(*args, **kwargs):\n"
        "    real_run_checked([sys.executable, '-c', "
        # The file has its name only once the number is in it.
        f"\"import os, pathlib, time; part = pathlib.Path({str(child_pid_file) + '.part'!r}); "
        f"part.write_text(str(os.getpid())); part.replace({str(child_pid_file)!r}); time.sleep(60)\""
        f"], cwd=pathlib.Path({str(tmp_path)!r}), timeout=60)\n"
        "pr_smoke.run_paired_comparison = slow_compare\n"
        "raise SystemExit(pr_smoke.main([\n"
        "    'compare',\n"
        f"    '--repo-dir', {str(tmp_path)!r},\n"
        f"    '--data-dir', {str(tmp_path / 'data')!r},\n"
        f"    '--work-dir', {str(tmp_path / 'work')!r},\n"
        "    '--base', 'HEAD', '--head', 'HEAD', '--pin', 'none', '--no-noise-limit',\n"
        "]))\n",
        encoding="utf-8",
    )
    proc = subprocess.Popen([sys.executable, str(wrapper)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    deadline = time.monotonic() + 5.0
    while not child_pid_file.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert child_pid_file.exists(), proc.stderr.read().decode() if proc.stderr else "child did not start"
    child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
    proc.terminate()
    proc.wait(timeout=10.0)
    assert proc.returncode == 143
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)


def test_timeout_kills_silent_child_after_wrapper_exits(tmp_path: Path) -> None:
    """Force-killing the process group catches silent SIGTERM-ignoring descendants after the wrapper exits."""
    grandchild_pid_file = tmp_path / "grandchild.pid"
    wrapper = tmp_path / "wrapper.py"
    wrapper.write_text(
        "import os, pathlib, signal, subprocess, sys, time\n"
        "gc = subprocess.Popen(\n"
        "    [sys.executable, '-c', "
        f"\"import os, pathlib, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        f"pathlib.Path({str(grandchild_pid_file)!r}).write_text(str(os.getpid())); time.sleep(60)\"],\n"
        "    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,\n"
        ")\n"
        "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )
    with pytest.raises(TimeoutError):
        pr_smoke._run_checked([sys.executable, str(wrapper)], cwd=tmp_path, timeout=0.4)
    assert grandchild_pid_file.exists()
    gc_pid = int(grandchild_pid_file.read_text(encoding="utf-8").strip())
    # Give the kernel a moment to finish tearing down the SIGKILLed grandchild.
    deadline = time.monotonic() + 2.0
    alive = True
    while time.monotonic() < deadline:
        try:
            os.kill(gc_pid, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            alive = False
            break
    assert not alive, f"silent grandchild {gc_pid} survived wrapper exit"


def test_eligibility_settle_cooldown_attempt_backoff_fork_and_draft() -> None:
    assert pr_smoke.evaluate_pr_eligibility(_make_pr(is_fork=True), None, now=1000.0) == (False, "fork_pr", None)
    assert pr_smoke.evaluate_pr_eligibility(_make_pr(draft=True), None, now=1000.0) == (False, "draft", None)

    pr = _make_pr(head_sha="sha1")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, None, now=1000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    assert rec is not None and rec.sha_first_seen_at == 1000.0

    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=1299.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=1300.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")

    # A crashed attempt (last_attempt_at set without last_run_at) still enforces cooldown.
    assert rec is not None
    rec.last_attempt_at = 1400.0
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=2000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "cooldown")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=3200.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")

    # Completing sha1 marks it benchmarked; pushing sha2 resets settle, cooldown, & retry counters.
    assert rec is not None
    rec.last_run_at = 3300.0
    rec.last_benchmarked_sha = "sha1"
    rec.infra_failures = 2
    pr2 = _make_pr(head_sha="sha2")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr2, rec, now=3400.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    assert rec is not None and rec.infra_failures == 0 and rec.last_run_at is None and rec.last_attempt_at is None
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr2, rec, now=3700.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")


def test_poll_once_trust_gate_blocks_untrusted_prs_and_allows_write_collaborators(tmp_path: Path) -> None:
    """Exercise allow and deny trust paths end-to-end through poll_once."""
    open_prs = [
        _make_pr(1, "sha_admin", author="org_admin"),
        _make_pr(2, "sha_collab", author="collab_writer"),
        _make_pr(3, "sha_maint", author="maintainer"),
        _make_pr(4, "sha_outsider_fork", is_fork=True, author="outsider", head_repo="outsider/quixote", head_repo_owner="outsider"),
        _make_pr(5, "sha_collab_fork", is_fork=True, author="collab_writer", head_repo="collab_writer/quixote", head_repo_owner="collab_writer", head_repo_owner_type="User"),
        _make_pr(6, "sha_collab_other_fork", is_fork=True, author="collab_writer", head_repo="outsider/quixote", head_repo_owner="outsider", head_repo_owner_type="User"),
        _make_pr(7, "sha_collab_org_fork", is_fork=True, author="collab_writer", head_repo="other-org/quixote", head_repo_owner="other-org", head_repo_owner_type="Organization"),
        _make_pr(8, "sha_bot_same_repo", is_fork=False, author="dependabot[bot]", author_type="Bot"),
        _make_pr(9, "sha_triage_same_repo", is_fork=False, author="triage_user"),
        _make_pr(10, "sha_read_same_repo", is_fork=False, author="revoked_user"),
        _make_pr(11, "sha_missing_author", is_fork=False, author=""),
        _make_pr(12, "sha_wrong_base", is_fork=False, author="org_admin", base_repo="other/quixote"),
        _make_pr(13, "sha_perm_error", is_fork=False, author="flaky_api_user"),
    ]
    permissions: dict[str, str] = {
        "org_admin": "admin",
        "collab_writer": "write",
        "maintainer": "maintain",
        "outsider": "read",
        "triage_user": "triage",
        "revoked_user": "read",
    }
    perm_calls: list[str] = []
    file_calls: list[int] = []
    branch_calls: list[str] = []
    fetched: list[int] = []
    compared: list[str] = []
    posted: list[int] = []

    class TrustClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            file_calls.append(number)
            return ["src/exec.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            branch_calls.append(branch)
            return "base_tip"

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            perm_calls.append(username)
            if username == "flaky_api_user":
                raise pr_smoke.GitHubAPIError(500, "backend error")
            return permissions.get(username, "none")

        def create_comment(self, repo: str, number: int, body: str) -> int:
            posted.append(number)
            return 700 + number

    def fake_fetch(repo_dir: Path, *, pr_number: int, expected_head_sha: str, **kwargs: Any) -> tuple[str, str]:
        fetched.append(pr_number)
        return "base_sha", expected_head_sha

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=2, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=32000.0, total_delta_ms=0.0, total_delta_pct=0.0,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    work_dir = tmp_path / "work"
    state_path = work_dir / "state.json"

    # Seed a pending comment on PR #10 (now revoked_user with "read" permission) and verify
    # revocation blocks both benchmarking and flushing any pending comment.
    pending_file = work_dir / "runs" / "pr-10-sha_read.md"
    pending_file.parent.mkdir(parents=True, exist_ok=True)
    pending_file.write_text(f"{pr_smoke.COMMENT_MARKER}\nstale pending", encoding="utf-8")
    pr_smoke.PollerState(
        prs={
            "10": pr_smoke.PRRecord(
                last_seen_sha="sha_read_same_repo",
                sha_first_seen_at=100.0,
                last_seen_base_ref="main",
                last_seen_at=100.0,
                pending_comment_sha="sha_read_same_repo",
                pending_comment_base_ref="main",
                pending_comment_file=str(pending_file),
            ),
        }
    ).save(state_path)

    # Default mode (allow_collaborator_forks=False): only same-repo PRs #1, #2, #3 are allowed.
    out_default = pr_smoke.poll_once(
        TrustClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=tmp_path / "data",
        state_path=state_path,
        settle_seconds=0,
        max_runs=20,
        now_fn=lambda: 1000.0,
        compare_fn=fake_compare,
        fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert {o["pr"] for o in out_default} == {1, 2, 3}
    assert set(fetched) == {1, 2, 3}
    assert set(file_calls) == {1, 2, 3}
    assert set(posted) == {1, 2, 3}
    assert branch_calls == []
    # Fork PRs (#4-#7) and bots (#8) must not even spend permission API calls by default.
    assert "outsider" not in perm_calls
    assert "dependabot[bot]" not in perm_calls
    # Untrusted PRs never enter state.json (PR #10 stays untouched at its pre-revocation record).
    st = pr_smoke.PollerState.load(state_path)
    assert set(st.prs.keys()) == {"1", "2", "3", "10"}

    # Opt-in mode (allow_collaborator_forks=True): personal fork PR #5 by write collaborator
    # now runs, while third-party fork #4, collaborator-on-outsider-fork #6, and org-fork #7 stay blocked.
    fetched.clear()
    file_calls.clear()
    posted.clear()
    out_forks = pr_smoke.poll_once(
        TrustClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=tmp_path / "data",
        state_path=state_path,
        settle_seconds=0,
        allow_collaborator_forks=True,
        max_runs=20,
        now_fn=lambda: 2000.0,
        compare_fn=fake_compare,
        fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["pr"] for o in out_forks] == [5]
    assert fetched == [5]
    assert file_calls == [5]
    assert posted == [5]
    st_after = pr_smoke.PollerState.load(state_path)
    assert set(st_after.prs.keys()) == {"1", "2", "3", "5", "10"}

    # Rate limit during permission check persists rate_limit_until and raises cleanly.
    class RateLimitedPermClient(TrustClient):
        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return [_make_pr(99, "sha_99", author="alice")]

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            raise pr_smoke.GitHubAPIError(429, "rate limited", rate_limit_reset=5555.0)

    with pytest.raises(pr_smoke.GitHubAPIError) as exc_rl:
        pr_smoke.poll_once(
            RateLimitedPermClient(),
            repo="acme/quixote",
            work_dir=work_dir,
            data_dir=tmp_path / "data",
            state_path=state_path,
            settle_seconds=0,
            now_fn=lambda: 3000.0,
            compare_fn=fake_compare,
            fetch_fn=fake_fetch,
            ensure_clone_fn=lambda *a, **kw: None,
        )
    assert exc_rl.value.status == 429
    assert pr_smoke.PollerState.load(state_path).rate_limit_until == 5555.0


def test_comment_says_faster_or_slower_in_words() -> None:
    def compare(base: dict[str, float], head: dict[str, float]) -> pr_smoke.SmokeResult:
        return pr_smoke.compare_round_reports(
            [_eval_report(base), _eval_report(base)], [_eval_report(head), _eval_report(head)],
            base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True, expected_queries=None,
        )

    # One query regresses in a run whose total is much faster. The verdict stays "slower" for the
    # poller, but the comment must not put that word in front of the faster total.
    mixed = compare({"Q01": 4000.0, "Q02": 500.0}, {"Q01": 3000.0, "Q02": 620.0})
    assert mixed.status == "slower" and mixed.total_status == "faster" and mixed.regressed_queries == ["Q02"]
    assert mixed.improved_queries == ["Q01"]
    md = pr_smoke.render_comment(mixed)
    assert "### TPC-H smoke (SF 100, 16t): 1 query slower (total 19.6% faster)\n" in md
    assert "- **Total, mean of the rounds:** 4.50 s -> 3.62 s (**880 ms / 19.6% faster**)" in md
    assert "- **Peak working memory:** 512 MiB -> 512 MiB (no change)" in md
    assert "- **Queries flagged slower:** Q02" in md
    assert "- **Queries flagged faster:** Q01" in md
    assert "| Q02 | 0.50 s | 0.62 s | 24.0% slower (120 ms) |" in md
    assert "| Q01 | 4.00 s | 3.00 s | 25.0% faster (1.00 s) |" in md

    # The total itself is slower.
    slower = compare({"Q01": 1000.0, "Q02": 500.0}, {"Q01": 1000.0, "Q02": 615.0})
    assert slower.total_status == "slower"
    assert "### TPC-H smoke (SF 100, 16t): slower (total 7.7% slower)\n" in pr_smoke.render_comment(slower)

    # A total that moved by less than its threshold is no verdict.
    flat = compare({"Q01": 1000.0, "Q02": 500.0}, {"Q01": 1000.0, "Q02": 530.0})
    assert flat.status == "no_regression" and flat.total_status is None
    assert "### TPC-H smoke (SF 100, 16t): no regression (total 2.0% slower)\n" in pr_smoke.render_comment(flat)

    # With ClickBench beside TPC-H, each total is named.
    faster = compare({"Q01": 1000.0, "Q02": 500.0}, {"Q01": 900.0, "Q02": 470.0})
    both = pr_smoke._combine_suite_results(faster, mixed)
    assert both.status == "slower"
    assert (
        "### PR smoke (TPC-H SF 100 + ClickBench, 16t): 1 query slower "
        "(TPC-H total 8.7% faster, ClickBench total 19.6% faster)\n"
    ) in pr_smoke.render_comment(both)

    # TPC-H moves by less than its threshold and flags nothing; one ClickBench query regresses.
    # The combined result gives TPC-H the status "slower", which is not about the TPC-H total.
    slightly_faster = compare({"Q01": 1000.0, "Q02": 500.0}, {"Q01": 980.0, "Q02": 490.0})
    assert slightly_faster.status == "no_regression" and slightly_faster.total_status is None
    both = pr_smoke._combine_suite_results(slightly_faster, mixed)
    assert both.status == "slower" and both.total_status is None
    assert (
        "### PR smoke (TPC-H SF 100 + ClickBench, 16t): 1 query slower "
        "(TPC-H total 2.0% faster, ClickBench total 19.6% faster)\n"
    ) in pr_smoke.render_comment(both)

    # Targeted query speedups whose suite total moves < 5% still report "N queries faster".
    cb_targeted = compare(
        {"Q16": 1550.0, "Q22": 1250.0, "Q32": 15000.0},
        {"Q16": 1260.0, "Q22": 1090.0, "Q32": 15000.0},
    )
    assert cb_targeted.status == "faster" and cb_targeted.total_status is None
    assert cb_targeted.improved_queries == ["Q16", "Q22"]
    combined_targeted = pr_smoke._combine_suite_results(slightly_faster, cb_targeted)
    assert combined_targeted.status == "faster"
    targeted_md = pr_smoke.render_comment(combined_targeted)
    assert (
        "### PR smoke (TPC-H SF 100 + ClickBench, 16t): 2 queries faster "
        "(TPC-H total 2.0% faster, ClickBench total 2.5% faster)\n"
    ) in targeted_md
    assert "- **Queries flagged faster:** Q16, Q22" in targeted_md


def test_compare_round_reports_paired_consistency_and_validation() -> None:
    # 2 paired rounds: Q02 has a single-round spike in round 1 (not slower in round 0) -> no false regression.
    base_2 = [_eval_report({"Q01": 1000.0, "Q02": 500.0}), _eval_report({"Q01": 1000.0, "Q02": 500.0})]
    head_one_spike = [_eval_report({"Q01": 1000.0, "Q02": 495.0}), _eval_report({"Q01": 1000.0, "Q02": 640.0})]
    res_spike = pr_smoke.compare_round_reports(
        base_2, head_one_spike, base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_spike.status == "no_regression" and res_spike.regressed_queries == []

    # Slower in BOTH paired rounds (> +8% and > +100 ms) -> slower, with round totals rendered.
    head_consistent = [_eval_report({"Q01": 1000.0, "Q02": 620.0}), _eval_report({"Q01": 1000.0, "Q02": 610.0})]
    res_slow = pr_smoke.compare_round_reports(
        base_2, head_consistent, base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_slow.status == "slower" and res_slow.regressed_queries == ["Q02"]
    assert res_slow.base_round_totals_ms == [1500.0, 1500.0]
    assert res_slow.head_round_totals_ms == [1620.0, 1610.0]
    assert "Round totals:" in pr_smoke.render_comment(res_slow)

    # Single noisy spike on base must NOT falsely declare "faster" when round 1 is flat.
    base_one_spike = [_eval_report({"Q01": 1300.0, "Q02": 500.0}), _eval_report({"Q01": 1000.0, "Q02": 500.0})]
    head_flat = [_eval_report({"Q01": 1000.0, "Q02": 500.0}), _eval_report({"Q01": 1005.0, "Q02": 500.0})]
    res_not_fast = pr_smoke.compare_round_reports(
        base_one_spike, head_flat, base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_not_fast.status == "no_regression"

    # Consistent speedup (< -5%) in BOTH paired rounds -> faster.
    head_faster = [_eval_report({"Q01": 900.0, "Q02": 480.0}), _eval_report({"Q01": 910.0, "Q02": 470.0})]
    res_fast = pr_smoke.compare_round_reports(
        base_2, head_faster, base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_fast.status == "faster"

    # Wrong total query count fails when expected_queries=22.
    res_count = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0})],
        base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=22,
    )
    assert res_count.status == "failed" and "expected 22" in (res_count.failure_detail or "")

    # Extra head-only query fails instead of being silently dropped.
    res_extra = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0, "Q02": 500.0})],
        base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_extra.status == "failed" and "extra in head: Q02" in (res_extra.failure_detail or "")

    # Failed SIMD or spill fails cleanly.
    res_simd = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0}, simd_ok=False)],
        base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_simd.status == "failed" and "SIMD" in (res_simd.failure_detail or "")

    res_spill = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0}, spilled_query="Q01")],
        base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert res_spill.status == "failed" and "spilled" in (res_spill.failure_detail or "")


def test_run_eval_once_fails_on_nonzero_exit_even_with_valid_json(tmp_path: Path) -> None:
    """Native crashes at interpreter shutdown after writing JSON must never pass."""
    wt = tmp_path / "wt"
    wt.mkdir()
    subprocess.run(["uv", "venv", "--quiet", str(wt / ".venv")], check=True)
    # Plant a sentinel package inside the worktree's .venv to prove --no-project --active sees .venv site-packages.
    site_pkgs = next((wt / ".venv" / "lib").glob("python*/site-packages"))
    (site_pkgs / "_smoke_sentinel_pkg.py").write_text("VALUE = 42\n", encoding="utf-8")

    fake_eval = tmp_path / "fake_eval.py"
    fake_eval.write_text(
        "import json, sys, _smoke_sentinel_pkg\n"
        "assert _smoke_sentinel_pkg.VALUE == 42\n"
        "out = sys.argv[sys.argv.index('--json-out') + 1]\n"
        "open(out, 'w').write(json.dumps({'scale': '100', 'summary': {'passed': 1, 'failed': 0, 'total': 1, 'simd_ok': True}, 'queries': [{'query': 'Q01', 'status': 'pass', 'median_ms': 10.0}]}))\n"
        "sys.exit(139)\n",
        encoding="utf-8",
    )
    out_json = tmp_path / "out.json"
    with pytest.raises(RuntimeError, match="exited with status 139"):
        pr_smoke._run_eval_once(
            wt,
            tmp_path / "bld",
            tmp_path / "data",
            out_json,
            trusted_eval_script=fake_eval,
            threads=1,
            io_threads=1,
            runs_per_round=1,
            memory_limit="1 GiB",
            query_memory_limit="1 GiB",
            pinned_cpus=[],
            numa_node=0,
            eval_timeout=30.0,
        )


def test_run_clickbench_once_passes_no_warmup_and_surfaces_query_failure(tmp_path: Path) -> None:
    wt = tmp_path / "wt"
    wt.mkdir()
    subprocess.run(["uv", "venv", "--quiet", str(wt / ".venv")], check=True)
    fake_cb = tmp_path / "fake_cb.py"
    fake_cb.write_text(
        "import json, sys\n"
        "assert '--no-warmup' in sys.argv\n"
        "assert '--allow-failures' in sys.argv and '--require-all' in sys.argv\n"
        "out = sys.argv[sys.argv.index('--out') + 1]\n"
        "open(out, 'w').write(json.dumps({\n"
        "  'benchmark': 'clickbench', 'dataset': 'partitioned-100',\n"
        "  'summary': {'passed': 0, 'failed': 1, 'total': 1},\n"
        "  'queries': [{'query': 'Q32', 'status': 'fail', 'error': 'RuntimeError: boom'}],\n"
        "}))\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError, match="Q32: RuntimeError: boom"):
        pr_smoke._run_clickbench_once(
            wt,
            tmp_path / "cb-data",
            tmp_path / "cb.json",
            trusted_clickbench_script=fake_cb,
            threads=1,
            io_threads=1,
            runs_per_round=1,
            memory_limit="64GiB",
            query_memory_limit="16GiB",
            max_spill_bytes="64GiB",
            pinned_cpus=[],
            numa_node=0,
            eval_timeout=30.0,
            no_warmup=True,
        )


def test_run_paired_comparison_interleaving_early_abort_and_busy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "manifest.json").write_text(json.dumps({"scale": "100"}), encoding="utf-8")

    # 1. Busy host before round 0 defers without building or running eval.
    monkeypatch.setattr(pr_smoke.tpch_cpus, "busy_cpu_seconds", lambda cpus: 10.0)
    monkeypatch.setattr(pr_smoke.tpch_cpus, "wait_until_quiet", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("busy")))
    monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not build")))
    res_busy = pr_smoke.run_paired_comparison(
        tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40,
        pin="none", rounds=2, expected_queries=None,
    )
    assert res_busy.status == "busy"
    busy_md = pr_smoke.render_comment(res_busy)
    assert "deferred (busy host)" in busy_md and "0/0 golden answers" not in busy_md

    # 2. Quiet host: verify optional preheat runs first on base (with warmup), followed by AB, BA interleave with no_warmup=True.
    monkeypatch.setattr(pr_smoke.tpch_cpus, "wait_until_quiet", lambda *a, **kw: 0.01)
    monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", lambda *a, **kw: None)
    call_order: list[tuple[str, str | None, bool]] = []

    def fake_eval(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        call_order.append((wt.name, kwargs.get("queries"), bool(kwargs.get("no_warmup", False))))
        return _eval_report({"Q01": 100.0}), 0.02

    monkeypatch.setattr(pr_smoke, "_run_eval_once", fake_eval)
    res_ok = pr_smoke.run_paired_comparison(
        tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40,
        pin="none", rounds=2, expected_queries=None, preheat_queries="8,9,21",
    )
    assert res_ok.status == "no_regression"
    assert call_order == [
        ("base", "8,9,21", False),
        ("base", None, True),
        ("head", None, True),
        ("head", None, True),
        ("base", None, True),
    ]
    assert len(res_ok.base_round_totals_ms) == 2 and len(res_ok.head_round_totals_ms) == 2

    # 3. Noisy first eval aborts immediately without running remaining rounds.
    noisy_calls: list[str] = []

    def noisy_eval(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        noisy_calls.append(wt.name)
        return _eval_report({"Q01": 100.0}), 0.9

    monkeypatch.setattr(pr_smoke, "_run_eval_once", noisy_eval)
    res_noisy = pr_smoke.run_paired_comparison(
        tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40,
        pin="none", rounds=2, max_other_cpus=0.5, expected_queries=None,
    )
    assert res_noisy.status == "inconclusive"
    assert noisy_calls == ["base"]


def test_run_paired_comparison_with_clickbench_reuses_build_combines_verdict_and_renders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tpch_dir = tmp_path / "tpch"
    tpch_dir.mkdir()
    (tpch_dir / "manifest.json").write_text(json.dumps({"scale": "100"}), encoding="utf-8")
    cb_dir = tmp_path / "clickbench"
    cb_dir.mkdir()
    (cb_dir / "manifest.json").write_text(json.dumps({"dataset": "partitioned-100", "rows": 1000}), encoding="utf-8")

    monkeypatch.setattr(pr_smoke.tpch_cpus, "busy_cpu_seconds", lambda cpus: 0.0)
    monkeypatch.setattr(pr_smoke.tpch_cpus, "wait_until_quiet", lambda *a, **kw: 0.01)

    builds: list[str] = []
    monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", lambda repo, wt, bld, sha, **kw: builds.append(wt.name))
    monkeypatch.setattr(pr_smoke, "_run_eval_once", lambda *a, **kw: (_eval_report({"Q01": 1000.0}), 0.02))

    cb_calls: list[tuple[str, bool]] = []

    def _cb_report(timings: dict[str, float], *, spilled: int = 0, failed: str | None = None) -> dict[str, Any]:
        queries = []
        for q, ms in timings.items():
            if q == failed:
                queries.append({"query": q, "status": "fail", "error": "wrong result"})
            else:
                queries.append({
                    "query": q,
                    "status": "pass",
                    "rows": 10,
                    "median_ms": ms,
                    "min_ms": ms,
                    "cpu_ms": ms,
                    "peak_working_bytes": 512 * 1024 * 1024,
                    "peak_spilled_bytes": spilled,
                    "total_spilled_bytes": spilled,
                })
        passed = sum(1 for q in queries if q["status"] == "pass")
        return {
            "benchmark": "clickbench",
            "dataset": "partitioned-100",
            "summary": {"passed": passed, "failed": len(queries) - passed, "total": len(queries)},
            "queries": queries,
        }

    # 1. TPC-H is flat, ClickBench Q32 regresses (and spills legitimately) -> combined status is "slower", single build pair.
    def fake_cb(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        cb_calls.append((wt.name, bool(kwargs.get("no_warmup", False))))
        if wt.name == "base":
            return _cb_report({"Q00": 100.0, "Q32": 1000.0}, spilled=1024 * 1024), 0.03
        return _cb_report({"Q00": 100.0, "Q32": 1250.0}, spilled=2 * 1024 * 1024), 0.04

    monkeypatch.setattr(pr_smoke, "_run_clickbench_once", fake_cb)
    res = pr_smoke.run_paired_comparison(
        tmp_path,
        tmp_path / "work",
        tpch_dir,
        base_sha="b" * 40,
        head_sha="a" * 40,
        base_label="origin/main",
        pin="none",
        rounds=2,
        confirm_rounds=0,
        expected_queries=None,
        clickbench_data_dir=cb_dir,
        clickbench_rounds=2,
        clickbench_queries="0,32",
    )
    assert builds == ["base", "head"]
    assert [name for name, _ in cb_calls] == ["base", "head", "head", "base"]
    assert all(no_warmup for _, no_warmup in cb_calls)
    assert res.status == "slower"
    assert res.clickbench is not None
    assert res.clickbench.status == "slower"
    assert res.clickbench.regressed_queries == ["Q32"]
    assert res.clickbench.max_spilled_bytes == 2 * 1024 * 1024
    md = pr_smoke.render_comment(res)
    assert "### PR smoke (TPC-H SF 100 + ClickBench, 16t): slower (TPC-H total no change, ClickBench total 22.7% slower)" in md
    assert "#### TPC-H (SF 100, 2 interleaved rounds)" in md
    assert "#### ClickBench (partitioned-100, 2 interleaved rounds)" in md
    assert "2 MiB spill" in md
    assert "<details><summary>All 2 ClickBench queries</summary>" in md

    # 2. ClickBench failure on head raises from _run_clickbench_once -> PR-attributable failure
    # showing TPC-H metrics + ClickBench failure detail.
    def fake_cb_head_fail(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        if wt.name == "base":
            return _cb_report({"Q00": 100.0}), 0.02
        raise RuntimeError("clickbench failed query validation (Q00: wrong result) (exit 1)")

    monkeypatch.setattr(pr_smoke, "_run_clickbench_once", fake_cb_head_fail)
    res_fail = pr_smoke.run_paired_comparison(
        tmp_path,
        tmp_path / "work",
        tpch_dir,
        base_sha="b" * 40,
        head_sha="a" * 40,
        pin="none",
        rounds=2,
        expected_queries=None,
        clickbench_data_dir=cb_dir,
        clickbench_rounds=2,
        clickbench_queries="0",
    )
    assert res_fail.status == "failed" and pr_smoke._is_pr_attributable_failure(res_fail) is True
    md_fail = pr_smoke.render_comment(res_fail)
    assert "#### TPC-H" in md_fail and "#### ClickBench" in md_fail and "wrong result" in md_fail

    # 3. ClickBench failure on base raises from _run_clickbench_once -> infra failure (NOT PR-attributable).
    def fake_cb_base_fail(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        if wt.name == "base":
            raise RuntimeError("clickbench failed query validation (Q00: wrong result) (exit 1)")
        return _cb_report({"Q00": 100.0}), 0.02

    monkeypatch.setattr(pr_smoke, "_run_clickbench_once", fake_cb_base_fail)
    res_base_fail = pr_smoke.run_paired_comparison(
        tmp_path,
        tmp_path / "work",
        tpch_dir,
        base_sha="b" * 40,
        head_sha="a" * 40,
        pin="none",
        rounds=2,
        expected_queries=None,
        clickbench_data_dir=cb_dir,
        clickbench_rounds=2,
        clickbench_queries="0",
    )
    assert res_base_fail.status == "failed" and pr_smoke._is_pr_attributable_failure(res_base_fail) is False

    # 4. Overlapping --clickbench-queries selections are deduplicated before execution so a
    # single-round spike on an overlapping query cannot bypass the multi-round consistency gate.
    overlap_specs: list[str | None] = []
    head_round = [0]

    def fake_cb_overlap(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        qspec = kwargs.get("queries")
        overlap_specs.append(qspec)
        qids = [int(x) for x in str(qspec).split(",")]
        if wt.name == "base":
            return _cb_report({f"Q{q:02d}": 1000.0 for q in qids}), 0.02
        idx = head_round[0]
        head_round[0] += 1
        # Round 0 slows Q01 by +40%; Round 1 is slightly faster -> must NOT trigger a regression.
        timings = {f"Q{q:02d}": (1400.0 if (q == 1 and idx == 0) else 990.0 if q == 1 else 1000.0) for q in qids}
        return _cb_report(timings), 0.02

    monkeypatch.setattr(pr_smoke, "_run_clickbench_once", fake_cb_overlap)
    res_overlap = pr_smoke.run_paired_comparison(
        tmp_path,
        tmp_path / "work",
        tpch_dir,
        base_sha="b" * 40,
        head_sha="a" * 40,
        pin="none",
        rounds=2,
        expected_queries=None,
        clickbench_data_dir=cb_dir,
        clickbench_rounds=2,
        clickbench_queries="0-2,1-3,Q01",
    )
    # The spike moves the mean of two rounds by 5%, so three more pairs of builds follow and show it for what it is.
    assert overlap_specs == ["0,1,2,3"] * (4 + 3 * 4)
    assert res_overlap.status == "no_regression"
    assert res_overlap.clickbench is not None
    assert res_overlap.clickbench.status == "no_regression"
    assert res_overlap.clickbench.regressed_queries == []

    # 5. Noisy ClickBench round aborts immediately with status="inconclusive".
    cb_noisy_calls: list[str] = []

    def fake_cb_noisy(wt: Path, *args: Any, **kwargs: Any) -> tuple[dict[str, Any], float]:
        cb_noisy_calls.append(wt.name)
        return _cb_report({"Q00": 100.0}), 0.9

    monkeypatch.setattr(pr_smoke, "_run_clickbench_once", fake_cb_noisy)
    res_cb_noisy = pr_smoke.run_paired_comparison(
        tmp_path,
        tmp_path / "work",
        tpch_dir,
        base_sha="b" * 40,
        head_sha="a" * 40,
        pin="none",
        rounds=2,
        max_other_cpus=0.5,
        expected_queries=None,
        clickbench_data_dir=cb_dir,
        clickbench_rounds=2,
        clickbench_queries="0",
    )
    assert res_cb_noisy.status == "inconclusive" and cb_noisy_calls == ["base"]
    assert pr_smoke._parse_clickbench_query_count(None) == 43
    assert pr_smoke._parse_clickbench_query_count("0-9,Q28") == 11
    assert pr_smoke._parse_clickbench_query_count("0-2,1-3,Q01") == 4
    assert pr_smoke.touches_clickbench_harness(["benchmarks/clickbench/spec.py"]) is True
    assert pr_smoke.touches_clickbench_harness(["benchmarks/tpch/queries.py"]) is False


class _Bench:
    """Runs whose times depend on the build: `ms(suite, side, shift)` gives the queries of one report."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ms: Any) -> None:
        self.shift = {"base": 0, "head": 0}
        self.builds: list[tuple[str, int]] = []
        self.runs: list[tuple[str, str, int, str | None]] = []
        self.dirs = {}
        for name, manifest in (("tpch", {"scale": "100"}), ("clickbench", {"dataset": "partitioned-100"})):
            self.dirs[name] = tmp_path / name
            self.dirs[name].mkdir()
            (self.dirs[name] / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        self.work = tmp_path / "work"

        def build(repo: Path, wt: Path, bld: Path, sha: str, *, shift: int = 0, **kwargs: Any) -> None:
            self.shift[wt.name] = shift
            self.builds.append((wt.name, shift))

        def run(suite: str) -> Any:
            def once(wt: Path, *args: Any, queries: str | None = None, **kwargs: Any) -> tuple[dict[str, Any], float]:
                self.runs.append((suite, wt.name, self.shift[wt.name], queries))
                times = ms(suite, wt.name, self.shift[wt.name])
                if isinstance(times, Exception):
                    raise times
                asked = times if queries is None else {f"Q{int(q):02d}": times[f"Q{int(q):02d}"] for q in queries.split(",")}
                return _eval_report(asked), 0.02
            return once

        monkeypatch.setattr(pr_smoke.tpch_cpus, "busy_cpu_seconds", lambda cpus: 0.0)
        monkeypatch.setattr(pr_smoke.tpch_cpus, "wait_until_quiet", lambda *a, **kw: 0.01)
        monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", build)
        monkeypatch.setattr(pr_smoke, "_run_eval_once", run("tpch"))
        monkeypatch.setattr(pr_smoke, "_run_clickbench_once", run("clickbench"))

    def compare(self, **options: Any) -> pr_smoke.SmokeResult:
        return pr_smoke.run_paired_comparison(
            self.work.parent, self.work, self.dirs["tpch"], base_sha="b" * 40, head_sha="a" * 40,
            pin="none", expected_queries=None, **{"rounds": 3, **options},
        )


ALL_BUILDS = [(side, shift) for shift in (0, *pr_smoke.BUILD_SHIFTS) for side in ("base", "head")]


def test_a_total_that_moved_is_judged_by_the_mean_over_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The first build of the base is lucky by 4%, the others are not.
    lucky = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 960.0 if (side, shift) == ("base", 0) else 1000.0, "Q02": 50.0})
    result = lucky.compare()
    assert lucky.builds == ALL_BUILDS and result.builds == 4
    # Three rounds with the first builds, then two with each other pair, of the whole suite.
    assert [run[2] for run in lucky.runs] == [0] * 6 + [shift for shift in pr_smoke.BUILD_SHIFTS for _ in range(4)]
    assert {run[3] for run in lucky.runs} == {None}
    assert result.status == "no_regression" and result.total_status is None
    assert (result.base_total_ms, result.head_total_ms, result.total_delta_pct) == (1040.0, 1050.0, 0.96)
    assert result.queries[0].base_ms == 990.0
    comment = pr_smoke.render_comment(result)
    assert ": no regression (total 1.0% slower)\n" in comment
    assert "- **Total, mean of 4 builds each:** 1.04 s -> 1.05 s (**10 ms / 1.0% slower**)" in comment
    assert "- **Build totals:** base `[1.01 s, 1.05 s, 1.05 s, 1.05 s]` vs head `[1.05 s, 1.05 s, 1.05 s, 1.05 s]`" in comment
    assert "base and head were each built 4 times with their code at other addresses" in comment
    # The log says what all others wait for.
    assert "aaaaaaaa: TPC-H (total 4.0% slower) moved; pair of builds 2 of 4\n" in capsys.readouterr().out


def test_a_comparison_can_end_before_each_of_its_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, small_runs: list[str]
) -> None:
    # Head is 4% slower in its first build, so this takes all builds and rounds that there are.
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q00": 1040.0 if (side, shift) == ("head", 0) else 1000.0})
    steps, last = [0], [math.inf]

    def before_step() -> None:
        # Everything that takes time has come after a call of its own. All rounds of the small queries are one step.
        assert len(bench.builds) + len(bench.runs) + bool(small_runs) == steps[0]
        if steps[0] == last[0]:
            raise pr_smoke.HeadMovedError("outdated")
        steps[0] += 1

    def compare() -> pr_smoke.SmokeResult:
        steps[0] = 0
        bench.builds.clear()
        bench.runs.clear()
        small_runs.clear()
        return bench.compare(
            rounds=2, preheat_queries="0", clickbench_data_dir=bench.dirs["clickbench"], clickbench_rounds=2,
            clickbench_queries="0", before_step=before_step,
        )

    assert compare().status == "no_regression" and bench.builds == ALL_BUILDS
    assert steps[0] == len(bench.builds) + len(bench.runs) + 1
    for last[0] in range(steps[0]):
        with pytest.raises(pr_smoke.HeadMovedError):
            compare()


def test_no_round_pays_for_files_that_the_other_suite_pushed_out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The files of one suite fit into memory, so a run after one of the other suite reads its own from the disk.
    in_memory = ["clickbench"]

    def ms(suite: str, side: str, shift: int) -> dict[str, float]:
        reads, in_memory[0] = suite != in_memory[0], suite
        # The first build of head is 4% slower, so further builds have to settle it.
        return {"Q00": 1500.0 if reads else 1040.0 if (side, shift) == ("head", 0) else 1000.0}

    bench = _Bench(tmp_path, monkeypatch, ms)
    result = bench.compare(preheat_queries="0", clickbench_data_dir=bench.dirs["clickbench"], clickbench_rounds=2, clickbench_queries="0")
    assert [side for suite, side, shift, _ in bench.runs if suite == "clickbench" and not shift] == ["base", "base", "head", "head", "base"]
    assert bench.builds == ALL_BUILDS and result.clickbench is not None
    for suite in (result, result.clickbench):
        assert (suite.base_build_totals_ms, suite.head_build_totals_ms) == ([1000.0] * 4, [1040.0] + [1000.0] * 3)
        assert suite.status == "no_regression"


def test_a_total_that_is_slower_in_every_build_stays_slower(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0 if side == "base" else 1040.0})
    result = bench.compare()
    assert (result.status, result.total_status, result.total_delta_pct, result.builds) == ("slower", "slower", 4.0, 4)
    assert ": slower (total 4.0% slower)\n" in pr_smoke.render_comment(result)


def test_a_total_past_the_limit_is_settled_even_if_its_rounds_scatter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The first head is 4% slower in the mean, and the rounds of both lie 6% apart. That is no verdict, and no answer.
    calls = {"base": 0, "head": 0}

    def ms(suite: str, side: str, shift: int) -> dict[str, float]:
        calls[side] += 1
        return {"Q01": (1040.0 if side == "head" and not shift else 1000.0) + (30.0 if calls[side] % 2 else -30.0)}

    bench = _Bench(tmp_path, monkeypatch, ms)
    alone = bench.compare(confirm_rounds=0)
    assert (alone.status, alone.total_status, alone.total_delta_pct) == ("no_regression", None, 3.96)
    calls.update(base=0, head=0)
    result = bench.compare()
    assert (result.status, result.builds, result.total_delta_pct) == ("no_regression", 4, 1.0)


def test_only_the_queries_that_moved_run_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def ms(suite: str, side: str, shift: int) -> dict[str, float]:
        if suite == "tpch":
            return {"Q01": 1000.0}
        # Q16 is slower in every build. Q17 is slower and Q18 is faster in the first builds only.
        head = side == "head"
        return {"Q16": 1200.0 if head else 1000.0, "Q17": 1200.0 if head and not shift else 1000.0,
                "Q18": 800.0 if head and not shift else 1000.0, "Q32": 20000.0}

    bench = _Bench(tmp_path, monkeypatch, ms)
    result = bench.compare(clickbench_data_dir=bench.dirs["clickbench"], clickbench_queries="16,17,18,32")
    # TPC-H did not move, so it does not run again.
    assert bench.builds == ALL_BUILDS and [run[0] for run in bench.runs] == ["tpch"] * 6 + ["clickbench"] * (6 + 3 * 4)
    assert {run[3] for run in bench.runs if run[2]} == {"16,17,18"}
    cb = result.clickbench
    assert cb is not None and (result.builds, cb.builds) == (1, 4)
    assert (result.status, cb.regressed_queries, cb.improved_queries, cb.unconfirmed_queries) == ("slower", ["Q16"], [], ["Q17", "Q18"])
    # Its total did not move either, and stays what the first builds showed.
    assert cb.base_build_totals_ms == [] and cb.base_total_ms == 23000.0
    comment = pr_smoke.render_comment(result)
    assert "1 query slower (TPC-H total no change, ClickBench total 0.9% slower)" in comment
    assert "- **Queries flagged slower:** Q16 (mean of 4 builds each)" in comment
    assert "- **Cleared by more builds:** Q17, Q18 (within the limits in the mean of 4 builds each)" in comment


@pytest.mark.parametrize("head_ms, options, status", [
    (1010.0, {}, "no_regression"),
    # Without rounds for further builds, the first ones decide.
    (1200.0, {"confirm_rounds": 0}, "slower"),
])
def test_the_first_builds_can_be_enough(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, head_ms: float, options: dict[str, int], status: str
) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0 if side == "base" else head_ms})
    result = bench.compare(**options)
    assert (result.status, result.builds) == (status, 1) and bench.builds == ALL_BUILDS[:2]


@pytest.mark.parametrize("driver", ["libquixote_adbc.so", "libquixote_adbc.dylib"])
@pytest.mark.parametrize(("head_files", "headline", "line"), [
    ({"_native.so": 21_500_000, "driver": 20_042_000}, "no regression", "+42 KB (+0.1%), now 41.5 MB"),
    ({"_native.so": 21_500_000, "driver": 20_000_000}, "no regression", "no change (41.5 MB)"),
    # The package has the engine only once.
    ({"_native.so": 21_580_000}, "no regression", "-19.9 MB (-48.0%), now 21.6 MB"),
    ({"_native.so": 21_580_000, "driver": 20_080_000}, "no regression, 160 KB larger",
     "+160 KB (+0.4%), now 41.7 MB. Please say in the description what it is for. `scripts/code_size.py` shows where it is from"),
])
def test_the_comment_says_how_much_larger_the_libraries_get(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, head_files: dict[str, int], headline: str, line: str, driver: str
) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0})
    for side, files in (("base", {"_native.so": 21_500_000, "driver": 20_000_000}), ("head", head_files)):
        package = bench.work / "worktrees" / side / ".venv" / "lib" / "python3.14" / "site-packages" / "quixote"
        package.mkdir(parents=True)
        for name, size in files.items():
            with (package / name.replace("driver", driver)).open("wb") as library:
                library.truncate(size)  # Takes no space on the disk.
        (package / "sql.py").write_text("not a library", encoding="utf-8")
    comment = pr_smoke.render_comment(bench.compare())
    assert f": {headline} (total no change)\n" in comment and f"\n- **Size:** {line}\n" in comment


@pytest.mark.parametrize("shifted, attributable", [
    # A build that fails only with its code moved, or a base that fails, is not the pull request's fault.
    ({"build": RuntimeError("ld: out of memory")}, False),
    ({"base": RuntimeError("wrong result")}, False),
    ({"head": RuntimeError("wrong result")}, True),
])
def test_a_further_build_that_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shifted: dict[str, Exception], attributable: bool
) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: shifted[side] if shift and side in shifted else {"Q01": 1000.0 if side == "base" else 1200.0})
    if "build" in shifted:
        first = pr_smoke.prepare_worktree_and_build

        def build(*args: Any, shift: int = 0, **kwargs: Any) -> None:
            if shift:
                raise pr_smoke.BuildPhaseError("build", str(shifted["build"]))
            first(*args, shift=shift, **kwargs)

        monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", build)
    result = bench.compare()
    assert result.status == "failed" and pr_smoke._is_pr_attributable_failure(result) is attributable
    assert str(next(iter(shifted.values()))) in (result.failure_detail or "")


@pytest.mark.parametrize("moves", [True, False])
def test_a_further_build_with_the_same_code_is_no_further_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, moves: bool) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0 if side == "base" else 1200.0})
    first = pr_smoke.prepare_worktree_and_build

    def build(repo: Path, wt: Path, *args: Any, shift: int = 0, **kwargs: Any) -> None:
        first(repo, wt, *args, shift=shift, **kwargs)
        package = wt / ".venv" / "lib" / "python3.14" / "site-packages" / "quixote"
        package.mkdir(parents=True, exist_ok=True)
        (package / "_native.so").write_bytes(b"\x90" * (shift if moves else 0) + b"code of " + wt.name.encode())

    monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", build)
    result = bench.compare()
    if moves:
        assert (result.status, result.builds) == ("slower", 4)
    else:
        assert result.status == "failed" and "is the same as the first one" in (result.failure_detail or "")
        assert not pr_smoke._is_pr_attributable_failure(result)


def test_noise_beside_a_further_build_leaves_no_verdict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0 if side == "base" else 1200.0})
    quiet = pr_smoke._run_eval_once
    monkeypatch.setattr(pr_smoke, "_run_eval_once", lambda wt, *a, **kw: (quiet(wt, *a, **kw)[0], 0.9 if bench.shift[wt.name] else 0.02))
    result = bench.compare()
    assert (result.status, result.max_other_cpus, result.base_total_ms) == ("inconclusive", 0.9, None)


@pytest.mark.parametrize("base, head, verdict", [
    # Round totals of two comments that called an unrelated change slower and faster.
    ([14.90, 14.56, 14.60], [15.39, 15.66, 15.23], None),
    ([15.77, 15.64, 15.56], [14.83, 14.55, 15.61], None),
    # A real improvement, which three rounds are enough for.
    ([28.52, 27.79, 28.02], [23.11, 22.78, 23.77], "faster"),
    # Eight rounds: 4% stand out from a scatter of 1% but not of 5%. Beyond doubt but below 3% is no verdict.
    ([10.0, 10.1, 9.9, 10.0, 10.1, 9.9, 10.0, 10.0], [10.4, 10.5, 10.3, 10.4, 10.5, 10.3, 10.4, 10.4], "slower"),
    ([10.0, 10.5, 9.5, 10.0, 10.5, 9.5, 10.0, 10.0], [10.4, 10.9, 9.9, 10.4, 10.9, 9.9, 10.4, 10.4], None),
    ([10.0] * 8, [10.2] * 8, None),
    # One round has no scatter to compare with.
    ([10.0], [12.0], None),
])
def test_total_verdict_needs_more_than_the_scatter_of_the_rounds(
    base: list[float], head: list[float], verdict: str | None
) -> None:
    assert pr_smoke._total_verdict(base, head, 3.0) == verdict
    opposite = {"slower": "faster", "faster": "slower", None: None}[verdict]
    assert pr_smoke._total_verdict(head, base, 3.0) == opposite


def test_small_queries_have_a_verdict_of_their_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, small_runs: list[str]
) -> None:
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": 1000.0})
    headline = "### TPC-H smoke (SF 100, 16t): "
    result = bench.compare()
    assert small_runs[:6] == ["base", "head", "head", "base", "base", "head"] and len(small_runs) == 2 * pr_smoke.SMALL_QUERY_ROUNDS
    comment = pr_smoke.render_comment(result)
    assert result.status == "no_regression" and f"{headline}no regression (total no change)\n" in comment
    assert "- **Small queries:** plan no change, run no change\n" in comment

    def compare(head_us: float) -> tuple[str, str]:
        calls: list[str] = []

        def run(wt: Path, **kwargs: Any) -> dict[str, Any]:
            calls.append(wt.name)
            # The machine gets faster halfway, between the two sides of a round. So the medians over all rounds are a slow
            # round for head and not for base. And one process on head is slow.
            speed = 1.4 if len(calls) <= pr_smoke.SMALL_QUERY_ROUNDS + 1 else 1.0
            return _small_report((50.0 if wt.name == "base" else head_us) * speed * (9.0 if len(calls) == 6 else 1.0))

        monkeypatch.setattr(pr_smoke, "_run_small_queries", run)
        result = bench.compare()
        return result.status, pr_smoke.render_comment(result)

    beyond, within = (50.0 * (1.0 + factor * pr_smoke.SMALL_QUERY_LIMIT_PCT / 100.0) for factor in (1.2, 0.8))
    status, comment = compare(beyond)
    assert status == "slower" and f"{headline}small queries slower (total no change)\n" in comment
    assert "% slower\n\n<details><summary>2 queries over 1,000 rows, in µs</summary>\n" in comment
    assert "| join | 8 | 20.0 | no change | 60.0 | 2.4% slower |\n" in comment
    status, comment = compare(within)
    assert status == "no_regression" and f"{headline}no regression (total no change)\n" in comment
    status, comment = compare(25.0)
    assert status == "faster" and f"{headline}small queries faster (total no change)\n" in comment

    # Others kept three CPUs busy, but only during the small queries.
    seconds = [0.0]
    monkeypatch.setattr(pr_smoke.tpch_cpus, "busy_cpu_seconds", lambda cpus: seconds[0] * 3)
    monkeypatch.setattr(pr_smoke.tpch_cpus, "children_cpu_seconds", lambda: 0.0)
    monkeypatch.setattr(pr_smoke.time, "monotonic", lambda: seconds[0])

    def beside_others(wt: Path, **kwargs: Any) -> dict[str, Any]:
        seconds[0] += 1.0
        return _small_report(50.0 if wt.name == "base" else 90.0)

    monkeypatch.setattr(pr_smoke, "_run_small_queries", beside_others)
    result = bench.compare()
    comment = pr_smoke.render_comment(result)
    assert result.status == "no_regression" and f"{headline}no regression (total no change)\n" in comment
    assert "run 80.0% slower (no verdict: other work kept 3.0 CPUs busy)\n" in comment
    assert bench.compare(max_other_cpus=None).status == "slower"

    def hangs(wt: Path, **kwargs: Any) -> dict[str, Any]:
        if wt.name == "base":
            return _small_report()
        raise pr_smoke.BuildPhaseError("eval_timeout", "small_queries.py did not end within a minute")

    monkeypatch.setattr(pr_smoke, "_run_small_queries", hangs)
    result = bench.compare()
    assert result.status == "failed" and pr_smoke._is_pr_attributable_failure(result)
    assert "- **Detail:** `small queries: small_queries.py did not end within a minute`" in pr_smoke.render_comment(result)


def test_comment_gives_the_change_that_the_verdict_is_about() -> None:
    # Each query has one slow round on head, never the same one. The medians of the queries are faster
    # on head, but every round as a whole is slower.
    base = [_eval_report({"Q01": 1000.0, "Q02": 1000.0, "Q03": 1000.0})] * 3
    head = [_eval_report({f"Q0{q}": 1700.0 if q == slow else 950.0 for q in (1, 2, 3)}) for slow in (1, 2, 3)]
    result = pr_smoke.compare_round_reports(
        base, head, base_sha="b" * 40, head_sha="a" * 40, host="linux-x86_64", threads=16, pinned=True,
        expected_queries=None,
    )
    assert result.total_status == "slower"
    assert [q.head_ms for q in result.queries] == [950.0] * 3
    md = pr_smoke.render_comment(result)
    assert "3 interleaved rounds" in md and ": slower (total 20.0% slower)\n" in md
    assert "- **Total, mean of the rounds:** 3.00 s -> 3.60 s (**600 ms / 20.0% slower**)" in md


def test_comment_says_how_far_the_rounds_of_one_build_lie_apart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    left = {"base": [1000.0, 1020.0, 990.0, 1050.0], "head": [1010.0] * 4}
    bench = _Bench(tmp_path, monkeypatch, lambda suite, side, shift: {"Q01": left[side].pop(0)})
    once = pr_smoke._run_eval_once
    monkeypatch.setattr(pr_smoke, "_run_eval_once", lambda wt, *a, **kw: (
        {**once(wt, *a, **kw)[0], "machine_other_cpus": 20.0 if wt.name == "base" else 5.0}, 0.02))
    comment = pr_smoke.render_comment(bench.compare(rounds=4))
    assert "4 interleaved rounds" in comment
    assert (
        "- **Noise:** rounds of the base lie up to 6.1% (TPC-H) apart; "
        "other work kept 12.5 CPUs of the whole machine busy\n"
    ) in comment


def test_poll_once_skips_non_engine_prs_without_benchmarking(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"
    state_path = work_dir / "state.json"
    prs = [
        _make_pr(255, "aaa11111" * 5),
        _make_pr(256, "bbb22222" * 5),
    ]
    compare_called: list[int] = []

    class _Client(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "tok"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            if number == 255:
                return ["benchmarks/clickbench/benchdb_runner.py", "tests/tools/test_clickbench_benchdb_runner.py"]
            return ["docs/user/sql.md"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            raise AssertionError("skipped PRs must not post comments")

    def _fail_compare(*args: Any, **kwargs: Any) -> pr_smoke.SmokeResult:
        compare_called.append(1)
        raise AssertionError("skipped PRs must not invoke compare_fn")

    clock = [1000.0]
    pr_smoke.poll_once(
        _Client(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=5,
        now_fn=lambda: clock[0], compare_fn=_fail_compare,
        fetch_fn=lambda *a, **kw: ("base", "head"), ensure_clone_fn=lambda *a, **kw: None,
    )
    clock[0] = 1400.0
    out = pr_smoke.poll_once(
        _Client(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=5,
        now_fn=lambda: clock[0], compare_fn=_fail_compare,
        fetch_fn=lambda *a, **kw: ("base", "head"), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compare_called == []
    actions = {o["pr"]: o["action"] for o in out}
    assert actions == {255: "skipped_non_engine", 256: "skipped_docs_only"}


def test_run_paired_comparison_pin_physical_fails_without_numactl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "manifest.json").write_text(json.dumps({"scale": "100"}), encoding="utf-8")
    monkeypatch.setattr(pr_smoke.sys, "platform", "linux")
    monkeypatch.setattr(pr_smoke.shutil, "which", lambda name: None if name == "numactl" else "/usr/bin/" + name)
    with pytest.raises(RuntimeError, match="numactl"):
        pr_smoke.run_paired_comparison(
            tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40, pin="physical"
        )


def test_run_paired_comparison_rejects_noise_limit_without_proc_stat_unless_unmonitored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "manifest.json").write_text(json.dumps({"scale": "100"}), encoding="utf-8")
    monkeypatch.setattr(pr_smoke.tpch_cpus, "busy_cpu_seconds", lambda cpus: None)
    with pytest.raises(RuntimeError, match="--no-noise-limit"):
        pr_smoke.run_paired_comparison(
            tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40,
            pin="none", max_other_cpus=0.5,
        )

    # Explicitly opting into unmonitored mode succeeds and labels the comment accordingly.
    monkeypatch.setattr(pr_smoke, "prepare_worktree_and_build", lambda *a, **kw: None)
    monkeypatch.setattr(pr_smoke, "_run_eval_once", lambda *a, **kw: (_eval_report({"Q01": 100.0}), None))
    res = pr_smoke.run_paired_comparison(
        tmp_path, tmp_path / "work", data_dir, base_sha="b" * 40, head_sha="a" * 40,
        pin="none", rounds=2, max_other_cpus=None, expected_queries=None,
    )
    assert res.status == "no_regression" and res.max_other_cpus is None
    assert "bg CPU unmonitored" in pr_smoke.render_comment(res)


def test_poll_once_counts_infra_failures_toward_max_runs(tmp_path: Path) -> None:
    open_prs = [_make_pr(30, "sha_30"), _make_pr(31, "sha_31")]
    compared: list[str] = []

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            raise AssertionError("infra failure should not comment")

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke._failed_result(
            base_sha=base_sha, head_sha=head_sha, scale="100", host="linux-x86_64",
            threads=16, rounds=2, pinned=True, side="base", phase="build", detail="base broke",
        )

    state_path = tmp_path / "state.json"
    out = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1000.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_30"]
    assert out == [{"pr": 30, "head_sha": "sha_30", "action": "infra_failure", "detail": "base broke"}]
    st = pr_smoke.PollerState.load(state_path)
    assert st.prs["30"].last_attempt_at == 1000.0
    assert st.prs["31"].last_attempt_at is None


def test_poll_once_caps_runs_on_publish_error_and_retries_pending_comment_without_rebenchmarking(
    tmp_path: Path,
) -> None:
    open_prs = [_make_pr(40, "sha_40"), _make_pr(41, "sha_41")]
    compared: list[str] = []
    posted: list[tuple[int, str]] = []
    fail_publish = [True]

    class FlakyPublishClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            if fail_publish[0]:
                raise pr_smoke.GitHubAPIError(500, "transient publish error")
            posted.append((number, body))
            return 800 + number

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=2, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=32100.0, total_delta_ms=100.0, total_delta_pct=0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    state_path = tmp_path / "state.json"
    work_dir = tmp_path / "work"

    # Seed both PR #40 (with 2 prior infra failures) and PR #41 as already settled so both are eligible on Tick 1.
    pr_smoke.PollerState(
        prs={
            "40": pr_smoke.PRRecord(
                last_seen_sha="sha_40",
                sha_first_seen_at=0.0,
                last_seen_base_ref="main",
                last_seen_at=0.0,
                infra_failures=2,
            ),
            "41": pr_smoke.PRRecord(
                last_seen_sha="sha_41",
                sha_first_seen_at=0.0,
                last_seen_base_ref="main",
                last_seen_at=0.0,
            ),
        }
    ).save(state_path)
    out1 = pr_smoke.poll_once(
        FlakyPublishClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1000.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_40"]
    assert [o["action"] for o in out1] == ["error"]
    st1 = pr_smoke.PollerState.load(state_path)
    assert st1.prs["40"].last_run_at == 1000.0
    assert st1.prs["40"].infra_failures == 2
    assert st1.prs["40"].last_publish_attempt_at == 1000.0
    assert st1.prs["40"].pending_comment_file is not None
    assert Path(st1.prs["40"].pending_comment_file).is_file()

    # Tick 1b (120s later, inside 300s publish backoff): PR #40 waits before retrying publish; PR #41 runs its comparison.
    fail_publish[0] = False
    out1b = pr_smoke.poll_once(
        FlakyPublishClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1120.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_40", "sha_41"]
    assert {o["pr"]: o["action"] for o in out1b} == {41: "commented"}
    assert [p[0] for p in posted] == [41]

    # Tick 2 (310s later, past publish backoff but still inside 30m cooldown): PR #40 publishes saved comment without re-running compare_fn!
    out2 = pr_smoke.poll_once(
        FlakyPublishClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1310.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_40", "sha_41"]
    assert {o["pr"]: o["action"] for o in out2} == {40: "commented_pending"}
    assert [p[0] for p in posted] == [41, 40]
    st2 = pr_smoke.PollerState.load(state_path)
    assert st2.prs["40"].last_benchmarked_sha == "sha_40"
    assert st2.prs["40"].pending_comment_file is None
    assert st2.prs["40"].last_publish_attempt_at is None


def test_prepare_worktree_and_build_clears_stale_build_dir_on_sha_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    git_env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }

    def git(cwd: Path, *args: str) -> str:
        return subprocess.run(["git", *args], cwd=cwd, env=git_env, check=True, capture_output=True, text=True).stdout.strip()

    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-b", "main")
    (repo / "f.txt").write_text("v1\n", encoding="utf-8")
    (repo / pr_smoke.SHIFTED_SOURCE).parent.mkdir(parents=True)
    (repo / pr_smoke.SHIFTED_SOURCE).write_text("int f();\n", encoding="utf-8")
    git(repo, "add", ".")
    git(repo, "commit", "-m", "c1")
    sha1 = git(repo, "rev-parse", "HEAD")

    (repo / "f.txt").write_text("v2\n", encoding="utf-8")
    git(repo, "commit", "-am", "c2")
    sha2 = git(repo, "rev-parse", "HEAD")

    wt = tmp_path / "wt"
    bld = tmp_path / "bld"
    uv_calls: list[list[str]] = []
    real_run = pr_smoke._run_checked

    def fake_run(cmd: list[str], *, cwd: Path, env: dict[str, str] | None = None, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        if cmd[0] == "uv" or (cmd[0] == "nice" and "uv" in cmd):
            uv_calls.append(cmd)
            venv_py = cwd / ".venv" / "bin" / "python"
            venv_py.parent.mkdir(parents=True, exist_ok=True)
            venv_py.write_text("#!/bin/sh\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return real_run(cmd, cwd=cwd, env=env, timeout=timeout)

    monkeypatch.setattr(pr_smoke, "_run_checked", fake_run)

    # First build at sha1 writes stamp; plant a stale object file in build_dir.
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1)
    assert len(uv_calls) == 2
    stale = bld / "CMakeFiles" / "stale.o"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(b"old-obj")

    # Second call at same sha1 hits stamp cache and skips rebuild.
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1)
    assert len(uv_calls) == 2 and stale.exists()

    # A further build of the same source has some bytes in front of its code, and the next one does not keep them.
    source = wt / pr_smoke.SHIFTED_SOURCE
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1, shift=21040)
    assert len(uv_calls) == 4 and not stale.exists()
    shifted = source.read_text(encoding="utf-8")
    assert shifted.startswith("int f();\n") and "\\n.skip 21040, 0x90\\n" in shifted and (".no_dead_strip _QxPad" if sys.platform == "darwin" else '\\"axR\\"') in shifted
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1, shift=9008)
    assert source.read_text(encoding="utf-8").count("asm") == 1 and ".skip 9008," in source.read_text(encoding="utf-8")
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1)
    assert len(uv_calls) == 8 and source.read_text(encoding="utf-8") == "int f();\n"
    uv_calls.clear()
    uv_calls.extend([[], []])
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(b"old-obj")

    # Switching to sha2 deletes build_dir (removing stale.o) and rebuilds.
    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha2)
    assert len(uv_calls) == 4 and not stale.exists()

    # Sharing worktree_dir with a second repo that has a distinct commit replaces the mismatched worktree cleanly.
    other_repo = tmp_path / "other_repo"
    other_repo.mkdir()
    git(other_repo, "init", "-b", "main")
    (other_repo / "other.txt").write_text("from other\n", encoding="utf-8")
    git(other_repo, "add", "other.txt")
    git(other_repo, "commit", "-m", "other commit")
    other_sha = git(other_repo, "rev-parse", "HEAD")

    # Switching A -> B -> A with prune_worktrees=False cleanly unregisters and recreates the worktree.
    pr_smoke.prepare_worktree_and_build(other_repo, wt, bld, other_sha, prune_worktrees=False)
    assert len(uv_calls) == 6
    assert git(wt, "rev-parse", "HEAD") == other_sha
    assert (wt / "other.txt").read_text(encoding="utf-8") == "from other\n"
    # Without the file to shift, the build says so and makes no unshifted one.
    with pytest.raises(pr_smoke.BuildPhaseError, match=f"no {re.escape(pr_smoke.SHIFTED_SOURCE)} to shift"):
        pr_smoke.prepare_worktree_and_build(other_repo, wt, bld, other_sha, shift=9008)
    assert len(uv_calls) == 6

    pr_smoke.prepare_worktree_and_build(repo, wt, bld, sha1, prune_worktrees=False)
    assert len(uv_calls) == 8
    assert git(wt, "rev-parse", "HEAD") == sha1
    assert (wt / "f.txt").read_text(encoding="utf-8") == "v1\n"


def test_poll_once_busy_and_head_moved_do_not_trigger_cooldown(tmp_path: Path) -> None:
    open_prs = [_make_pr(50, "sha_50")]
    posted: list[tuple[int, str]] = []
    mode = ["busy"]
    branch_tip = ["main_sha_1"]
    branch_sha_calls: list[str] = []

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            branch_sha_calls.append(branch)
            return branch_tip[0]

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def get_comment(self, repo: str, comment_id: int) -> str:
            return pr_smoke.COMMENT_MARKER

        def update_comment(self, repo: str, comment_id: int, body: str) -> None:
            pass

        def create_comment(self, repo: str, number: int, body: str) -> int:
            posted.append((number, body))
            return 950 + len(posted)

    def fake_fetch(*args: Any, **kwargs: Any) -> tuple[str, str]:
        if mode[0] == "moved":
            raise pr_smoke.HeadMovedError("moved")
        if mode[0] == "conflict":
            raise pr_smoke.MergeConflictError("conflict with origin/main", base_sha="main_sha_1")
        return "main_sha_2", kwargs["expected_head_sha"]

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        if mode[0] == "busy":
            return pr_smoke.SmokeResult(
                status="busy", base_sha=base_sha, head_sha=head_sha, scale="100",
                host="linux-x86_64", threads=16, rounds=2, pinned=True,
            )
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=2, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=32000.0, total_delta_ms=0.0, total_delta_pct=0.0,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    state_path = tmp_path / "state.json"
    pr_smoke.PollerState(
        prs={
            "50": pr_smoke.PRRecord(
                last_seen_sha="sha_50",
                sha_first_seen_at=0.0,
                last_seen_base_ref="main",
                last_seen_at=0.0,
            )
        }
    ).save(state_path)

    # Tick 1 (t=1000): host is busy -> deferred without setting last_attempt_at cooldown.
    out1 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1000.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["action"] for o in out1] == ["deferred_busy"]
    assert pr_smoke.PollerState.load(state_path).prs["50"].last_attempt_at is None

    # Tick 2 (t=1120, only 2 min later): head moved -> deferred without setting cooldown.
    mode[0] = "moved"
    out2 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1120.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["action"] for o in out2] == ["head_moved"]
    assert pr_smoke.PollerState.load(state_path).prs["50"].last_attempt_at is None

    # Tick 3 (t=1240, still well inside 30 min): host is quiet -> runs and posts immediately.
    mode[0] = "ok"
    out3 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1240.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["action"] for o in out3] == ["commented"]
    assert [p[0] for p in posted] == [50]
    assert branch_sha_calls == []

    # Push a new conflicting SHA -> skipped with merge_conflict (no infra_failures, no cooldown),
    # stays skipped while target base_sha is unchanged, and retries once target base_sha advances.
    open_prs[:] = [_make_pr(50, "sha_50_conflict")]
    mode[0] = "conflict"
    pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, cooldown_seconds=0, max_runs=1,
        now_fn=lambda: 2000.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    st_conf = pr_smoke.PollerState.load(state_path)
    assert st_conf.prs["50"].last_conflict_sha == "sha_50_conflict"
    assert st_conf.prs["50"].last_conflict_base_sha == "main_sha_1"
    assert st_conf.prs["50"].infra_failures == 0
    out_repeat = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, cooldown_seconds=0, max_runs=1,
        now_fn=lambda: 2120.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out_repeat == []
    assert branch_sha_calls == ["main"]

    # Target branch advances to main_sha_2 (resolving conflict without changing PR head SHA) -> retries and comments.
    branch_tip[0] = "main_sha_2"
    mode[0] = "ok"
    out_resolved = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, cooldown_seconds=0, max_runs=1,
        now_fn=lambda: 2240.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["action"] for o in out_resolved] == ["commented"]
    st_resolved = pr_smoke.PollerState.load(state_path)
    assert st_resolved.prs["50"].last_conflict_base_sha is None
    assert branch_sha_calls == ["main", "main"]

    # Subsequent tick for the now-benchmarked PR does not query the branch ref again.
    out_done = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=0, cooldown_seconds=0, max_runs=1,
        now_fn=lambda: 2360.0, compare_fn=fake_compare, fetch_fn=fake_fetch,
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out_done == []
    assert branch_sha_calls == ["main", "main"]


@pytest.mark.parametrize("attempts, minutes", [(0, 30), (1, 30), (2, 60), (3, 120), (4, 120), (5000, 120)])
def test_the_pause_after_noisy_runs_has_a_limit(attempts: int, minutes: float) -> None:
    record = pr_smoke.PRRecord(last_seen_sha="sha", sha_first_seen_at=0.0, inconclusive_attempts=attempts)
    assert pr_smoke._pause_seconds(record, 1800) == minutes * 60


def test_a_head_that_never_ran_goes_before_one_that_noise_sent_back(tmp_path: Path) -> None:
    clock, noisy, order = [1000.0], {"sha_1", "sha_2"}, []
    open_prs = [_make_pr(1, "sha_1"), _make_pr(2, "sha_2")]

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            return number

    def compare(*args: Any, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        kwargs["before_step"]()
        order.append(head_sha)
        return pr_smoke.SmokeResult(
            status="inconclusive" if head_sha in noisy else "no_regression", base_sha=base_sha, head_sha=head_sha,
            scale="100", host="linux-x86_64", threads=16, rounds=1, pinned=True,
        )

    def tick(at: float) -> None:
        clock[0] = at
        pr_smoke.poll_once(
            StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
            state_path=tmp_path / "state.json", settle_seconds=300, cooldown_seconds=1800, max_runs=1, now_fn=lambda: clock[0],
            compare_fn=compare, fetch_fn=lambda *a, expected_head_sha, **kw: ("base", expected_head_sha), ensure_clone_fn=lambda *a, **kw: None,
        )

    tick(1000)
    tick(1400)
    tick(1500)
    assert order == ["sha_1", "sha_2"]
    open_prs.append(_make_pr(3, "sha_3"))
    tick(3400)  # The third settles, and the first two are due again. The one that waited longer comes first.
    tick(3800)  # Now the third is due as well, and it never ran.
    tick(3900)
    assert order[2:] == ["sha_1", "sha_3", "sha_2"]


def test_a_run_that_is_stopped_while_it_waits_for_the_machine_is_no_attempt(tmp_path: Path) -> None:
    building = False
    compared: list[str] = []

    class Client(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return [_make_pr(1, "one"), _make_pr(2, "two")]

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

    def fake_compare(*args: Any, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        if building:
            kwargs["before_step"]()
        raise SystemExit(143)

    def tick(now: float) -> None:
        with pytest.raises(SystemExit):
            pr_smoke.poll_once(
                Client(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
                state_path=tmp_path / "state.json", settle_seconds=0, cooldown_seconds=1800, max_runs=1,
                now_fn=lambda: now, compare_fn=fake_compare,
                fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
            )

    tick(1000)
    building = True
    tick(1120)
    # The second stop came during a build. So the first PR waits now, and the next one runs.
    tick(1240)
    assert compared == ["one", "one", "two"]


def test_a_push_or_a_closed_pr_ends_the_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    heads = {1: ("one-a", "main"), 2: ("two-a", "main")}
    pushed: list[tuple[int, tuple[str, str]]] = []
    pushed_last: list[tuple[int, tuple[str, str]]] = []
    closing: list[int] = []
    closing_last: list[int] = []
    closed: list[int] = []
    finished: list[str] = []
    comments: list[str] = []
    unreachable: list[Exception] = []

    class Client:
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return [_make_pr(number, sha, base_ref=base) for number, (sha, base) in heads.items() if number not in closed]

        def get_pr_head(self, repo: str, number: int) -> tuple[str, str, bool]:
            if unreachable:
                raise unreachable[0]
            return *heads[number], number not in closed

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            comments.append(heads[number][0])
            return 1

        def get_comment(self, repo: str, comment_id: int) -> str:
            return pr_smoke.COMMENT_MARKER

        def update_comment(self, repo: str, comment_id: int, body: str) -> None:
            pass

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        kwargs["before_step"]()
        if pushed:
            number, heads[number] = pushed.pop()
        if closing:
            closed.append(closing.pop())
        kwargs["before_step"]()
        if closing_last:
            closed.append(closing_last.pop())
        if pushed_last:
            number, heads[number] = pushed_last.pop()
        else:
            finished.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=4, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=31900.0, total_delta_ms=-100.0, total_delta_pct=-0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    def tick(now: float) -> list[str]:
        finished.clear()
        pr_smoke.poll_once(
            Client(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
            state_path=tmp_path / "state.json", settle_seconds=300, max_runs=1, now_fn=lambda: now, compare_fn=fake_compare,
            fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
        )
        return list(finished)

    assert tick(0) == []
    # The next PR takes the time that is left.
    pushed.append((1, ("one-b", "main")))
    assert tick(400) == ["two-a"]
    assert "PR #1: one-a is outdated, now one-b into main" in capsys.readouterr().out
    # The new commit has to settle, and then goes before a PR that came later.
    heads[3] = ("three-a", "main")
    assert tick(500) == []
    assert tick(900) == ["one-b"]
    # A push during the last round comes too late to save time, but its old result is not posted.
    heads[1] = ("one-c", "main")
    assert tick(910) == ["three-a"]
    pushed_last.append((1, ("one-d", "main")))
    assert tick(1300) == [] and comments == ["two-a", "one-b", "three-a"]
    heads[3] = ("three-b", "main")
    # A PR that now targets another branch is the same. A run for the old one would have the wrong base.
    assert tick(1400) == []
    pushed.append((3, ("three-b", "next")))
    assert tick(1800) == ["one-d"]
    assert tick(1900) == []
    assert tick(2300) == ["three-b"]
    # A PR that is merged or closed during its run leaves the time to the next one.
    heads[1], heads[2] = ("one-e", "main"), ("two-b", "main")
    assert tick(2400) == []
    closing.append(1)
    assert tick(2800) == ["two-b"] and comments[-1] == "two-b"
    assert "PR #1: closed during the run of one-e" in capsys.readouterr().out
    # In the last round its result is there, and is posted.
    heads[2] = ("two-c", "main")
    assert tick(2900) == []
    closing_last.append(2)
    assert tick(3300) == ["two-c"] and comments[-1] == "two-c"
    # The run goes on if GitHub does not answer.
    heads[3] = ("three-c", "main")
    assert tick(3400) == []
    pushed.append((3, ("three-d", "main")))
    unreachable.append(TimeoutError("timed out"))
    assert tick(3800) == ["three-c"]


def test_a_push_keeps_the_place_of_a_pr_and_marks_its_old_result(tmp_path: Path) -> None:
    open_prs: list[pr_smoke.PullRequest] = []
    comments: dict[int, str] = {}
    compared: list[str] = []
    edit_error: list[Exception | None] = [None]

    class Client(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            comments[len(comments) + 1] = body
            return len(comments)

        def get_comment(self, repo: str, comment_id: int) -> str:
            return comments[comment_id]

        def update_comment(self, repo: str, comment_id: int, body: str) -> None:
            if edit_error[0]:
                raise edit_error[0]
            comments[comment_id] = body

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=4, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=31900.0, total_delta_ms=-100.0, total_delta_pct=-0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    def tick(now: float, **heads: str) -> None:
        open_prs[:] = [_make_pr(int(name[1:]), sha) for name, sha in heads.items()]
        pr_smoke.poll_once(
            Client(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
            state_path=tmp_path / "state.json", settle_seconds=300, max_runs=1, now_fn=lambda: now, compare_fn=fake_compare,
            fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
        )

    # PR 1 waits longer than PR 2. That stays so after two more pushes.
    tick(0, _1="one-a")
    tick(100, _1="one-b", _2="two-a")
    tick(200, _1="one-c", _2="two-a")
    assert compared == []
    tick(600, _1="one-c", _2="two-a")
    assert compared == ["one-c"]

    # Once it has its result, a push puts it behind the others. The result says what it is for, and says it once.
    # The bot goes on if it cannot say so, and tries again.
    edit_errors = [pr_smoke.GitHubAPIError(502, "bad gateway"), TimeoutError("timed out"), http.client.RemoteDisconnected()]
    for i, edit_error[0] in enumerate(edit_errors):
        tick(700 + i, _1="one-d", _2="two-b")
        assert "newer commits" not in comments[1]
    edit_error[0] = None
    for now in (800, 900):
        tick(now, _1="one-d", _2="two-b")
        assert comments[1].count("There are newer commits") == 1 and "result for `one-c`" in comments[1]
    assert comments[1].startswith(pr_smoke.COMMENT_MARKER) and "31.90 s" in comments[1]
    tick(1100, _1="one-d", _2="two-b")
    tick(1200, _1="one-d", _2="two-b")
    assert compared == ["one-c", "two-b", "one-d"]
    assert "newer commits" not in comments[2] + comments[3]


def test_poll_once_prioritizes_main_prs_over_stacked_and_posts_fresh_comments(tmp_path: Path) -> None:
    open_prs = [
        _make_pr(10, "sha_stacked", base_ref="feature/parent"),
        _make_pr(20, "sha_main_1", base_ref="main"),
    ]
    posted: list[tuple[int, str, int]] = []
    compared: list[str] = []

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def get_comment(self, repo: str, comment_id: int) -> str:
            return pr_smoke.COMMENT_MARKER

        def update_comment(self, repo: str, comment_id: int, body: str) -> None:
            pass

        def create_comment(self, repo: str, number: int, body: str) -> int:
            cid = 1000 + len(posted)
            posted.append((number, body, cid))
            return cid

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=4, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=31900.0, total_delta_ms=-100.0, total_delta_pct=-0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    state_path = tmp_path / "state.json"
    # Seed stacked PR #10 as seen EARLIER than main-targeted PR #20.
    pr_smoke.PollerState(
        prs={
            "10": pr_smoke.PRRecord(
                last_seen_sha="sha_stacked",
                sha_first_seen_at=100.0,
                last_seen_base_ref="feature/parent",
                last_seen_at=100.0,
            ),
            "20": pr_smoke.PRRecord(
                last_seen_sha="sha_main_1",
                sha_first_seen_at=200.0,
                last_seen_base_ref="main",
                last_seen_at=200.0,
            ),
        }
    ).save(state_path)

    # Tick 1 (max_runs=1): main-targeted PR #20 runs ahead of earlier stacked PR #10.
    out1 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1000.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_main_1"]
    assert [(o["pr"], o["comment_id"]) for o in out1] == [(20, 1000)]

    # Tick 2: no main PR waiting -> stacked PR #10 runs next.
    out2 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1100.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("parent_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_main_1", "sha_stacked"]
    assert [(o["pr"], o["comment_id"]) for o in out2] == [(10, 1001)]

    # Push sha_main_2 to PR #20 right after Tick 1 (well inside 1800s cooldown):
    # settles at t=1150, becomes eligible at t=1450 (only 300s settle, not 1800s cooldown), and posts a FRESH comment.
    open_prs[1] = _make_pr(20, "sha_main_2", base_ref="main")
    out3 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1150.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out3 == []
    out4 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=1,
        now_fn=lambda: 1450.0, compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
    )
    assert compared == ["sha_main_1", "sha_stacked", "sha_main_2"]
    assert [(o["pr"], o["comment_id"]) for o in out4] == [(20, 1002)]
    assert [p[2] for p in posted if p[0] == 20] == [1000, 1002]


@pytest.mark.parametrize(
    ("labeled", "order"),
    [
        (set(), ["main", "stacked", "sent-back"]),
        ({3}, ["sent-back", "main", "stacked"]),
        ({2, 3}, ["stacked", "sent-back", "main"]),
        ({1, 2, 3}, ["main", "stacked", "sent-back"]),
    ],
)
def test_labeled_prs_go_first_and_keep_their_order(tmp_path: Path, labeled: set[int], order: list[str]) -> None:
    open_prs = [
        _make_pr(1, "main", goes_first=1 in labeled),
        _make_pr(2, "stacked", base_ref="feature/parent", goes_first=2 in labeled),
        _make_pr(3, "sent-back", goes_first=3 in labeled),
    ]
    compared: list[str] = []

    class Client(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            return number

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append(head_sha)
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=4, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=31900.0, total_delta_ms=-100.0, total_delta_pct=-0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    # The PR into main came last. The oldest one had a noisy run, long enough ago to try again.
    state_path = tmp_path / "state.json"
    pr_smoke.PollerState(
        prs={
            "1": pr_smoke.PRRecord(last_seen_sha="main", sha_first_seen_at=300.0, last_seen_base_ref="main"),
            "2": pr_smoke.PRRecord(last_seen_sha="stacked", sha_first_seen_at=200.0, last_seen_base_ref="feature/parent"),
            "3": pr_smoke.PRRecord(
                last_seen_sha="sent-back", sha_first_seen_at=100.0, last_seen_base_ref="main", last_attempt_at=400.0
            ),
        }
    ).save(state_path)

    def tick(now: float) -> None:
        pr_smoke.poll_once(
            Client(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
            state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=3,
            now_fn=lambda: now, compare_fn=fake_compare,
            fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None,
        )

    tick(10_000)
    assert compared == order

    # A label does not bring a commit back that has its result.
    open_prs[:] = [_make_pr(pr.number, pr.head_sha, base_ref=pr.base_ref, goes_first=True) for pr in open_prs]
    tick(20_000)
    assert compared == order


def test_other_benchmarks_are_asked_to_wait_while_a_pr_waits(tmp_path: Path) -> None:
    go_first = tmp_path / "go-first"
    during_runs: list[float] = []
    statuses = ["no_regression", "busy", "no_regression", "no_regression"]
    rate_limit: list[float] = []

    class Client(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return [_make_pr(1, "first"), _make_pr(2, "second"), _make_pr(3, "just-pushed"), _make_pr(4, "pushed-later")]

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            if rate_limit:
                raise pr_smoke.GitHubAPIError(403, "rate limited", rate_limit_reset=rate_limit[0])
            return number

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        during_runs.append(float(go_first.read_text()))
        return pr_smoke.SmokeResult(
            status=statuses.pop(0), base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=4, pinned=True, max_other_cpus=0.05,
            base_total_ms=32000.0, head_total_ms=31900.0, total_delta_ms=-100.0, total_delta_pct=-0.31,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    state_path = tmp_path / "state.json"
    pr_smoke.PollerState(
        prs={
            str(number): pr_smoke.PRRecord(last_seen_sha=sha, sha_first_seen_at=seen, last_seen_base_ref="main")
            for number, sha, seen in (
                (1, "first", 100.0), (2, "second", 200.0), (3, "just-pushed", 9_950.0), (4, "pushed-later", 9_960.0)
            )
        }
    ).save(state_path)

    def tick(now: float, **kwargs: Any) -> float:
        pr_smoke.poll_once(
            Client(), repo="acme/quixote", work_dir=tmp_path / "work", data_dir=tmp_path / "data",
            state_path=state_path, settle_seconds=300, max_runs=1, go_first_file=go_first,
            now_fn=lambda: now, compare_fn=fake_compare,
            fetch_fn=lambda *a, **kw: ("base_sha", kw["expected_head_sha"]), ensure_clone_fn=lambda *a, **kw: None, **kwargs,
        )
        return float(go_first.read_text())

    assert tick(10_000) > 10_000, "the second PR still waits"
    assert tick(10_010) > 10_010, "the machine was too busy for it"
    assert tick(10_020) <= 10_020, "nobody waits, and the pushes have not settled"
    assert tick(10_030) <= 10_030
    rate_limit.append(11_000.0)
    assert tick(10_300) <= 10_300, "one more PR waits, but GitHub does not answer"
    assert tick(10_310) <= 10_310
    assert [until > now for until, now in zip(during_runs, (10_000, 10_010, 10_020, 10_300), strict=True)] == [True] * 4
    rate_limit.clear()
    tick(12_000, dry_run=True)
    assert float(go_first.read_text()) <= 12_000, "a dry run asks for nothing"


def test_a_poll_that_fails_lets_other_benchmarks_go_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    go_first = tmp_path / "go-first"
    go_first.write_text(f"{int(time.time()) + 3600}\n")

    class Client:
        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            raise pr_smoke.GitHubAPIError(503, "unavailable")

    monkeypatch.setattr(pr_smoke, "_build_github_client", lambda args: Client())
    with pytest.raises(pr_smoke.GitHubAPIError):
        pr_smoke.main([
            "poll", "--repo", "acme/quixote", "--data-dir", str(tmp_path), "--work-dir", str(tmp_path / "work"),
            "--go-first-file", str(go_first),
        ])
    assert float(go_first.read_text()) <= time.time()


def test_sandboxed_env_strips_secrets_and_outer_venv(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_secret")
    monkeypatch.setenv("QUIXOTE_BENCH_GITHUB_APP_PRIVATE_KEY_FILE", "/secret/key.pem")
    monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", "/outer/venv")
    monkeypatch.setenv("PYTHONPATH", "/outer/src")
    monkeypatch.setenv("VIRTUAL_ENV", "/outer/venv")
    monkeypatch.setenv("CCACHE_DIR", "/tmp/ccache")
    script_bin = str((Path(sys.prefix) / "bin").resolve())
    monkeypatch.setenv("PATH", f"{script_bin}{os.pathsep}/usr/bin")

    env = pr_smoke._sandboxed_env()
    for forbidden in ("GITHUB_TOKEN", "QUIXOTE_BENCH_GITHUB_APP_PRIVATE_KEY_FILE", "UV_PROJECT_ENVIRONMENT", "PYTHONPATH", "VIRTUAL_ENV"):
        assert forbidden not in env
    assert env["CCACHE_DIR"] == "/tmp/ccache"
    assert script_bin not in env["PATH"].split(os.pathsep)
    assert "/usr/bin" in env["PATH"].split(os.pathsep)


def test_git_env_with_token_bypasses_host_credential_helper(tmp_path: Path) -> None:
    """Real `git credential fill` behavior test: hostile global helper must never run."""
    marker = tmp_path / "host-helper-ran"
    host_helper = tmp_path / "host-helper.sh"
    host_helper.write_text(f"#!/bin/sh\ntouch {marker}\nexit 0\n", encoding="utf-8")
    os.chmod(host_helper, 0o700)

    global_cfg = tmp_path / "gitconfig"
    global_cfg.write_text(f"[credential]\n\thelper = !{host_helper}\n", encoding="utf-8")

    # Sanity check: without our env, git WOULD invoke the hostile helper.
    env = pr_smoke._git_env_with_token("ghs_scoped_token", tmp_path)
    # Even if GIT_CONFIG_GLOBAL were pointed back at global_cfg, GIT_CONFIG_COUNT clears credential.helper.
    test_env = {**env, "GIT_CONFIG_GLOBAL": str(global_cfg)}
    proc = subprocess.run(
        ["git", "credential", "fill"],
        input="protocol=https\nhost=github.com\npath=acme/quixote.git\n\n",
        env=test_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert not marker.exists(), "host credential.helper should have been cleared"
    assert "username=x-access-token" in proc.stdout
    assert "password=ghs_scoped_token" in proc.stdout


def test_render_comment_redacts_paths_mentions_and_backticks(tmp_path: Path) -> None:
    work_dir = tmp_path / "secret-work"
    work_dir.mkdir()
    res = pr_smoke._failed_result(
        base_sha="9f8e7d6c" * 5,
        head_sha="a1b2c3d4" * 5,
        scale="100",
        host="linux-x86_64",
        threads=16,
        rounds=2,
        pinned=True,
        side="head",
        phase="build",
        detail=f"error in {work_dir}/src/foo.cc\n```cpp\nping @alice here\n```",
    )
    md = pr_smoke.render_comment(res, redact_paths=[work_dir])
    assert md.startswith(pr_smoke.COMMENT_MARKER)
    assert str(work_dir) not in md
    assert "<path>/src/foo.cc" in md
    assert "~~~~text" in md
    assert "@alice" not in md and "@\u200balice" in md


def test_poll_once_isolates_failures_retries_noisy_runs_and_persists_before_comment(tmp_path: Path) -> None:
    clock = [1000.0]
    open_prs = [
        _make_pr(1, "sha_broken_fetch"),
        _make_pr(2, "sha_base_fail"),
        _make_pr(3, "sha_noisy"),
        _make_pr(4, "sha_good"),
    ]
    posted: list[tuple[int, str]] = []
    fail_comment_on_4 = [False]
    work_dir = tmp_path / "work"
    state_path = tmp_path / "state.json"

    class StubClient(_PrHeads):
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/a.cc", "benchmarks/tpch/queries.py"] if number == 4 else ["src/a.cc"]

        def get_branch_sha(self, repo: str, branch: str) -> str | None:
            return None

        def get_collaborator_permission(self, repo: str, username: str) -> str | None:
            return "write"

        def create_comment(self, repo: str, number: int, body: str) -> int:
            # Verify result JSON was already written before posting.
            sha = next(p.head_sha for p in open_prs if p.number == number)
            assert (work_dir / "runs" / f"pr-{number}-{sha[:8]}.json").exists()
            if number == 4 and fail_comment_on_4[0]:
                raise pr_smoke.GitHubAPIError(500, "boom")
            posted.append((number, body))
            return 700 + len(posted)

    def fake_fetch(repo_dir: Path, *, pr_number: int, expected_head_sha: str, **kwargs: Any) -> tuple[str, str]:
        if pr_number == 1:
            raise RuntimeError("unrelated histories")
        return "base_sha_1", expected_head_sha

    def fake_compare(repo_dir: Path, wdir: Path, ddir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        if head_sha == "sha_base_fail":
            return pr_smoke._failed_result(
                base_sha=base_sha, head_sha=head_sha, scale="100", host="linux-x86_64",
                threads=16, rounds=2, pinned=True, side="base", phase="build", detail="base broke",
            )
        if head_sha == "sha_noisy":
            return pr_smoke.SmokeResult(
                status="inconclusive", base_sha=base_sha, head_sha=head_sha, scale="100",
                host="linux-x86_64", threads=16, rounds=1, pinned=True, max_other_cpus=0.95,
            )
        return pr_smoke.SmokeResult(
            status="no_regression", base_sha=base_sha, head_sha=head_sha, scale="100",
            host="linux-x86_64", threads=16, rounds=2, pinned=True, max_other_cpus=0.02,
            base_total_ms=40000.0, head_total_ms=40100.0, total_delta_ms=100.0, total_delta_pct=0.25,
            base_peak_bytes=1024**3, head_peak_bytes=1024**3, passed_count=22, total_count=22,
        )

    # Tick 1 (t=1000): register PRs as settling.
    pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=10,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare, fetch_fn=fake_fetch, ensure_clone_fn=lambda *a, **kw: None,
    )
    assert stat.S_IMODE(state_path.stat().st_mode) == 0o600

    # Tick 2 (t=1310): PR #1 errors, PR #2 base-fails (no comment!), PR #3 defers noisy (no comment!), PR #4 succeeds!
    clock[0] = 1310.0
    out2 = pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=10,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare, fetch_fn=fake_fetch, ensure_clone_fn=lambda *a, **kw: None,
    )
    actions = {o["pr"]: o["action"] for o in out2}
    assert actions == {1: "error", 2: "infra_failure", 3: "deferred_noisy", 4: "commented"}
    assert [p[0] for p in posted] == [4]
    assert "modifies `benchmarks/tpch/`" in posted[0][1]

    # Base failure did NOT mark PR #2 benchmarked.
    st = pr_smoke.PollerState.load(state_path)
    assert st.prs["2"].last_benchmarked_sha is None and st.prs["2"].infra_failures == 1

    # The noisy PR #3 stays in the queue and posts nothing. Its pauses grow from 30 minutes to two hours and no further.
    def tick(at: float) -> dict[int, str]:
        clock[0] = at
        return {o["pr"]: o["action"] for o in pr_smoke.poll_once(
            StubClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
            state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=10,
            now_fn=lambda: clock[0],
            compare_fn=fake_compare, fetch_fn=fake_fetch, ensure_clone_fn=lambda *a, **kw: None,
        )}

    at = 1310.0
    for pause in (1800, 3600, 7200, 7200, 7200):
        assert 3 not in tick(at + pause - 1)
        at += pause
        assert tick(at)[3] == "deferred_noisy"
    st3 = pr_smoke.PollerState.load(state_path)
    assert st3.prs["3"].last_benchmarked_sha is None and st3.prs["3"].inconclusive_attempts == 6
    # The first quiet run settles it.
    quiet_compare, noisy_compare = lambda *a, head_sha, **kw: noisy_compare(*a, head_sha="quiet", **kw), fake_compare
    fake_compare = quiet_compare
    assert tick(at + 7200)[3] == "commented" and posted[-1][0] == 3
    assert pr_smoke.PollerState.load(state_path).prs["3"].inconclusive_attempts == 0

    # Tick 4 (8 days later, PR #4 closed): closed PR #4 is pruned from state.
    open_prs[:] = [p for p in open_prs if p.number != 4]
    clock[0] = at + 9 * 86400
    pr_smoke.poll_once(
        StubClient(), repo="acme/quixote", work_dir=work_dir, data_dir=tmp_path / "data",
        state_path=state_path, settle_seconds=300, cooldown_seconds=1800, max_runs=0,
        now_fn=lambda: clock[0],
    )
    st4 = pr_smoke.PollerState.load(state_path)
    assert "4" not in st4.prs


def test_fetch_pr_commits_builds_post_merge_state_and_detects_conflicts(tmp_path: Path) -> None:
    git_env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }

    def git(cwd: Path, *args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=cwd, env=git_env, check=True, capture_output=True, text=True
        ).stdout.strip()

    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "--bare", "-b", "main", str(remote))

    src = tmp_path / "src"
    git(tmp_path, "clone", str(remote), str(src))
    (src / "a.txt").write_text("base\n", encoding="utf-8")
    git(src, "add", "a.txt")
    git(src, "commit", "-m", "base")
    git(src, "push", "origin", "HEAD:refs/heads/main")

    # PR #7 touches a.txt before main advances b.txt (clean 3-way merge).
    git(src, "checkout", "-b", "feat")
    (src / "a.txt").write_text("pr\n", encoding="utf-8")
    git(src, "commit", "-am", "pr change")
    pr_sha = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/pull/7/head")

    # PR #8 also modifies b.txt differently from main (merge conflict).
    git(src, "checkout", "main")
    git(src, "checkout", "-b", "conflict-feat")
    (src / "b.txt").write_text("from pr\n", encoding="utf-8")
    git(src, "add", "b.txt")
    git(src, "commit", "-m", "conflict pr")
    conflict_sha = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/pull/8/head")

    # Advance main with b.txt.
    git(src, "checkout", "main")
    (src / "b.txt").write_text("from main\n", encoding="utf-8")
    git(src, "add", "b.txt")
    git(src, "commit", "-m", "advance main")
    main_tip = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/heads/main")

    # PR #9 is branched directly off main_tip (already up to date -> no synthetic merge needed).
    git(src, "checkout", "-b", "up-to-date")
    (src / "c.txt").write_text("fresh\n", encoding="utf-8")
    git(src, "add", "c.txt")
    git(src, "commit", "-m", "fresh pr")
    fresh_sha = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/pull/9/head")

    clone = tmp_path / "clone"
    git(tmp_path, "clone", "--no-checkout", str(remote), str(clone))

    # 1. Clean diverged PR #7 returns (main_tip, merged_sha) containing BOTH main's b.txt and PR's a.txt,
    # and repeating the fetch later produces the exact same deterministic merged_sha so build caches hit.
    got_base, got_merged = pr_smoke.fetch_pr_commits(
        clone, base_ref="main", pr_number=7, expected_head_sha=pr_sha, token=None
    )
    assert got_base == main_tip
    assert got_merged != pr_sha
    assert git(clone, "rev-parse", "refs/smoke/pr/7") == got_merged
    assert git(clone, "show", f"{got_merged}:a.txt") == "pr"
    assert git(clone, "show", f"{got_merged}:b.txt") == "from main"
    parents = git(clone, "rev-list", "--parents", "-n", "1", got_merged).split()[1:]
    assert parents == [main_tip, pr_sha]
    assert git(clone, "show", "-s", "--format=%at:%ct", got_merged) == "0:0"
    got_base_repeat, got_merged_repeat = pr_smoke.fetch_pr_commits(
        clone, base_ref="main", pr_number=7, expected_head_sha=pr_sha, token=None
    )
    assert (got_base_repeat, got_merged_repeat) == (got_base, got_merged)

    # 2. Up-to-date PR #9 returns (main_tip, fresh_sha) directly without a synthetic merge commit.
    got_base_9, got_head_9 = pr_smoke.fetch_pr_commits(
        clone, base_ref="main", pr_number=9, expected_head_sha=fresh_sha, token=None
    )
    assert (got_base_9, got_head_9) == (main_tip, fresh_sha)

    # 3. Conflicting PR #8 raises MergeConflictError carrying the conflicting base_sha.
    with pytest.raises(pr_smoke.MergeConflictError) as exc_conf:
        pr_smoke.fetch_pr_commits(
            clone, base_ref="main", pr_number=8, expected_head_sha=conflict_sha, token=None
        )
    assert exc_conf.value.base_sha == main_tip

    # 4. Moved head raises HeadMovedError.
    with pytest.raises(pr_smoke.HeadMovedError):
        pr_smoke.fetch_pr_commits(
            clone, base_ref="main", pr_number=7, expected_head_sha="0" * 40, token=None
        )


def test_render_comment_shows_merged_into_base_label() -> None:
    res = pr_smoke.SmokeResult(
        status="no_regression",
        base_sha="11112222" * 5,
        head_sha="aaaabbbb" * 5,
        merged_sha="99998888" * 5,
        base_label="origin/main",
        scale="100",
        host="linux-x86_64",
        threads=16,
        rounds=4,
        pinned=True,
        max_other_cpus=0.1,
        base_total_ms=32000.0,
        head_total_ms=32100.0,
        total_delta_ms=100.0,
        total_delta_pct=0.31,
        base_peak_bytes=1024**3,
        head_peak_bytes=1024**3,
        passed_count=22,
        total_count=22,
    )
    md = pr_smoke.render_comment(res)
    assert "`aaaabbbb` merged into `origin/main` (`11112222`)" in md
    assert "99998888" not in md
