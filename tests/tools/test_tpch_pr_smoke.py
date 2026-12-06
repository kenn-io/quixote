"""Tests for benchmarks/tpch/pr_smoke.py."""
from __future__ import annotations

import base64
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import threading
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
        "simd": {"ok": simd_ok, "status": "pass" if simd_ok else "fail", "symmetry_gaps": [], "errors": [] if simd_ok else ["missing AVX2"]},
        "queries": queries,
    }


def _make_pr(
    number: int = 42,
    head_sha: str = "aaaa1111bbbb2222cccc3333dddd4444eeee5555",
    *,
    draft: bool = False,
    is_fork: bool = False,
    base_ref: str = "main",
) -> pr_smoke.PullRequest:
    return pr_smoke.PullRequest(
        number=number,
        title=f"PR {number}",
        head_sha=head_sha,
        base_ref=base_ref,
        base_sha="0000111122223333444455556666777788889999",
        draft=draft,
        is_fork=is_fork,
        updated_at="2026-12-06T00:00:00Z",
        url=f"https://github.com/org/repo/pull/{number}",
    )


def test_sign_jwt_rs256_produces_verifiable_signature(tmp_path: Path) -> None:
    priv = tmp_path / "app.pem"
    pub = tmp_path / "app.pub.pem"
    subprocess.run(["openssl", "genrsa", "-out", str(priv), "2048"], check=True, capture_output=True)
    subprocess.run(["openssl", "rsa", "-in", str(priv), "-pubout", "-out", str(pub)], check=True, capture_output=True)

    token = pr_smoke.sign_jwt_rs256("123456", priv, now=1_700_000_000)
    header_b64, payload_b64, sig_b64 = token.split(".")
    header = json.loads(_b64url_decode(header_b64))
    payload = json.loads(_b64url_decode(payload_b64))
    assert header == {"alg": "RS256", "typ": "JWT"}
    assert payload == {"iat": 1_699_999_940, "exp": 1_700_000_540, "iss": "123456"}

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


def test_github_client_app_auth_pagination_fork_and_sticky_comment(tmp_path: Path) -> None:
    priv = tmp_path / "app.pem"
    subprocess.run(["openssl", "genrsa", "-out", str(priv), "2048"], check=True, capture_output=True)

    seen: list[tuple[str, str, str, Any]] = []
    comments: list[dict[str, Any]] = []
    next_comment_id = [500]
    token_mint_count = [0]
    server_port = [0]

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
            seen.append(("GET", self.path, auth, None))
            if self.path == "/repos/acme/quixote/installation":
                assert auth.startswith("Bearer ") and auth.count(".") == 2
                self._send(200, {"id": 9876})
                return
            if self.path == "/repos/acme/quixote/pulls?state=open&per_page=100":
                assert auth == "Bearer ghs_test_token_1"
                host = f"http://127.0.0.1:{server_port[0]}"
                self._send(
                    200,
                    [
                        {
                            "number": 10,
                            "title": "Same repo PR",
                            "draft": False,
                            "updated_at": "2026-12-06T00:00:00Z",
                            "html_url": "https://github.com/acme/quixote/pull/10",
                            "head": {"sha": "1111" * 10, "repo": {"full_name": "acme/quixote"}},
                            "base": {"ref": "main", "sha": "0000" * 10, "repo": {"full_name": "acme/quixote"}},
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
                            "title": "Fork PR",
                            "draft": False,
                            "updated_at": "2026-12-06T00:00:00Z",
                            "html_url": "https://github.com/acme/quixote/pull/11",
                            "head": {"sha": "2222" * 10, "repo": {"full_name": "outsider/quixote"}},
                            "base": {"ref": "main", "sha": "0000" * 10, "repo": {"full_name": "acme/quixote"}},
                        },
                        {
                            "number": 12,
                            "title": "Deleted fork PR",
                            "draft": False,
                            "updated_at": "2026-12-06T00:00:00Z",
                            "html_url": "https://github.com/acme/quixote/pull/12",
                            "head": {"sha": "3333" * 10, "repo": None},
                            "base": {"ref": "main", "sha": "0000" * 10, "repo": {"full_name": "acme/quixote"}},
                        },
                    ],
                )
                return
            if self.path == "/repos/acme/quixote/issues/10/comments?per_page=100":
                self._send(200, comments)
                return
            self._send(404, {"message": f"unexpected GET {self.path}"})

        def do_POST(self) -> None:  # noqa: N802
            auth = self.headers.get("Authorization", "")
            body = self._read_body()
            seen.append(("POST", self.path, auth, body))
            if self.path == "/app/installations/9876/access_tokens":
                assert auth.startswith("Bearer ") and auth.count(".") == 2
                assert body == {"repositories": ["quixote"]}
                token_mint_count[0] += 1
                self._send(201, {"token": f"ghs_test_token_{token_mint_count[0]}", "expires_at": "2099-01-01T00:00:00Z"})
                return
            if self.path == "/repos/acme/quixote/issues/10/comments":
                assert auth == "Bearer ghs_test_token_1"
                cid = next_comment_id[0]
                next_comment_id[0] += 1
                rec = {"id": cid, "body": body["body"]}
                comments.append(rec)
                self._send(201, rec)
                return
            self._send(404, {"message": f"unexpected POST {self.path}"})

        def do_PATCH(self) -> None:  # noqa: N802
            auth = self.headers.get("Authorization", "")
            body = self._read_body()
            seen.append(("PATCH", self.path, auth, body))
            for rec in comments:
                if self.path == f"/repos/acme/quixote/issues/comments/{rec['id']}":
                    rec["body"] = body["body"]
                    self._send(200, rec)
                    return
            self._send(404, {"message": "comment deleted"})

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
        assert [(p.number, p.is_fork) for p in prs] == [(10, False), (11, True), (12, True)]

        # First upsert creates sticky comment; second updates it in place.
        cid1 = client.upsert_sticky_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv1")
        assert cid1 == 500
        cid2 = client.upsert_sticky_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv2", comment_id=cid1)
        assert cid2 == 500
        assert len(comments) == 1 and "v2" in comments[0]["body"]

        # Stale comment_id (404) falls back to marker lookup and patches existing comment.
        cid3 = client.upsert_sticky_comment("acme/quixote", 10, f"{pr_smoke.COMMENT_MARKER}\nv3", comment_id=99999)
        assert cid3 == 500
        assert len(comments) == 1 and "v3" in comments[0]["body"]

        # Installation token was minted once and reused across all calls.
        assert token_mint_count[0] == 1
    finally:
        server.shutdown()
        server.server_close()


def test_is_docs_only_classification() -> None:
    assert pr_smoke.is_docs_only(["docs/user/sql.md", "README.md", ".github/workflows/ci.yml"]) is True
    assert pr_smoke.is_docs_only(["LICENSE", "NOTICE"]) is True
    assert pr_smoke.is_docs_only([]) is False
    assert pr_smoke.is_docs_only(["docs/user/sql.md", "src/engine/scan.cc"]) is False
    assert pr_smoke.is_docs_only(["benchmarks/tpch/queries.py"]) is False


def test_eligibility_settle_cooldown_fork_and_draft() -> None:
    # Fork PR is always rejected without creating tracking state.
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(_make_pr(is_fork=True), None, now=1000.0)
    assert (ok, reason, rec) == (False, "fork_pr", None)

    # Draft PR is skipped unless include_drafts=True.
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(_make_pr(draft=True), None, now=1000.0)
    assert (ok, reason, rec) == (False, "draft", None)

    # First observation enters settling window (5 min = 300s).
    pr = _make_pr(head_sha="sha1")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, None, now=1000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    assert rec is not None and rec.sha_first_seen_at == 1000.0

    # Still settling at +299s, eligible at +300s.
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=1299.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=1300.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")

    # After completing at t=1400, same SHA is already_benchmarked.
    assert rec is not None
    rec.last_run_at = 1400.0
    rec.last_benchmarked_sha = "sha1"
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr, rec, now=2000.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "already_benchmarked")

    # Pushing sha2 at t=1500 resets settle clock; at t=1850 it has settled (>300s) but is still in 30m cooldown (<3200s).
    pr2 = _make_pr(head_sha="sha2")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr2, rec, now=1500.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "settling")
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr2, rec, now=1850.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (False, "cooldown")

    # At t=3200 (1400 + 1800), cooldown expires and sha2 becomes eligible.
    ok, reason, rec = pr_smoke.evaluate_pr_eligibility(pr2, rec, now=3200.0, settle_seconds=300, cooldown_seconds=1800)
    assert (ok, reason) == (True, "eligible")


def test_compare_round_reports_verdicts_and_median_noise_rejection() -> None:
    # 3 rounds with one noisy spike in round 1: median ignores the single outlier.
    base_rounds = [
        _eval_report({"Q01": 1000.0, "Q02": 500.0}),
        _eval_report({"Q01": 1900.0, "Q02": 505.0}),
        _eval_report({"Q01": 1010.0, "Q02": 495.0}),
    ]
    head_rounds = [
        _eval_report({"Q01": 1005.0, "Q02": 502.0}),
        _eval_report({"Q01": 1015.0, "Q02": 500.0}),
        _eval_report({"Q01": 1010.0, "Q02": 498.0}),
    ]
    res = pr_smoke.compare_round_reports(
        base_rounds, head_rounds, base_sha="bbbb" * 10, head_sha="aaaa" * 10, host="test-host", threads=16, pinned=True,
        other_cpus_samples=[0.02, 0.04],
    )
    assert res.status == "no_regression"
    assert res.base_total_ms == 1510.0
    assert res.head_total_ms == 1510.0

    # Single query > +5% AND > +50 ms triggers slower even if total delta is tiny.
    head_reg = [
        _eval_report({"Q01": 1000.0, "Q02": 560.0, "Q03": 2000.0}),
    ]
    base_reg = [
        _eval_report({"Q01": 1000.0, "Q02": 500.0, "Q03": 2050.0}),
    ]
    res_slow = pr_smoke.compare_round_reports(
        base_reg, head_reg, base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_slow.status == "slower"
    assert res_slow.regressed_queries == ["Q02"]

    # Tiny query (+20% but only +4 ms) does NOT trigger a false regression.
    res_tiny = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0, "Q02": 20.0})],
        [_eval_report({"Q01": 1000.0, "Q02": 24.0})],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_tiny.status == "no_regression"

    # Faster total (< -3%) with no regressed query -> faster.
    res_fast = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0, "Q02": 1000.0})],
        [_eval_report({"Q01": 920.0, "Q02": 980.0})],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_fast.status == "faster"

    # Background CPU > 0.5 overrides to inconclusive.
    res_noisy = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1200.0})],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
        other_cpus_samples=[0.1, 0.85],
    )
    assert res_noisy.status == "inconclusive"
    assert res_noisy.max_other_cpus == 0.85

    # Validation failures: wrong answer, failed SIMD, or disk spill.
    res_fail_q = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0}, failed_query="Q01")],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_fail_q.status == "failed" and res_fail_q.failure_side == "head"

    res_fail_simd = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0}, simd_ok=False)],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_fail_simd.status == "failed" and "SIMD" in (res_fail_simd.failure_detail or "")

    res_fail_spill = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0})],
        [_eval_report({"Q01": 1000.0}, spilled_query="Q01")],
        base_sha="b" * 40, head_sha="a" * 40, host="test-host", threads=16, pinned=True,
    )
    assert res_fail_spill.status == "failed" and "spilled" in (res_fail_spill.failure_detail or "")


def test_render_comment_contains_marker_movers_and_details() -> None:
    res = pr_smoke.compare_round_reports(
        [_eval_report({"Q01": 1000.0, "Q09": 5400.0, "Q18": 4120.0})],
        [_eval_report({"Q01": 1005.0, "Q09": 5210.0, "Q18": 4350.0})],
        base_sha="9f8e7d6c5b4a3210" * 2 + "00000000",
        head_sha="a1b2c3d4e5f60718" * 2 + "11111111",
        host="bench-box",
        threads=16,
        pinned=True,
        other_cpus_samples=[0.03],
    )
    md = pr_smoke.render_comment(res)
    assert md.startswith(pr_smoke.COMMENT_MARKER)
    assert "### TPC-H smoke (SF 100, 16t): slower" in md
    assert "`a1b2c3d4` vs merge-base `9f8e7d6c` on `bench-box`" in md
    assert "#### Queries moving >= 3%" in md
    # Q18 (+5.6%) must appear before Q09 (-3.5%) in the movers table.
    assert md.index("| Q18 |") < md.index("| Q09 |")
    assert "<details><summary>All 3 queries</summary>" in md


def test_poll_once_end_to_end_policies_and_state_persistence(tmp_path: Path) -> None:
    clock = [1000.0]
    open_prs = [
        _make_pr(1, "sha_fork", is_fork=True),
        _make_pr(2, "sha_docs"),
        _make_pr(3, "sha_code"),
    ]
    files_by_pr = {
        2: ["docs/user/benchmarks.md"],
        3: ["src/engine/hash_join.cc"],
    }
    posted: list[tuple[int, str, int | None]] = []
    compared: list[tuple[str, str]] = []
    next_status = ["inconclusive"]

    class StubClient:
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return list(open_prs)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return files_by_pr[number]

        def upsert_sticky_comment(
            self, repo: str, number: int, body: str, *, comment_id: int | None = None, marker: str = pr_smoke.COMMENT_MARKER
        ) -> int:
            posted.append((number, body, comment_id))
            return comment_id or (700 + number)

    def fake_compare(repo_dir: Path, work_dir: Path, data_dir: Path, *, base_sha: str, head_sha: str, **kwargs: Any) -> pr_smoke.SmokeResult:
        compared.append((base_sha, head_sha))
        return pr_smoke.SmokeResult(
            status=next_status[0],
            base_sha=base_sha,
            head_sha=head_sha,
            scale="100",
            host="test-host",
            threads=16,
            rounds=3,
            pinned=True,
            max_other_cpus=0.9 if next_status[0] == "inconclusive" else 0.02,
            base_total_ms=40000.0,
            head_total_ms=40100.0,
            total_delta_ms=100.0,
            total_delta_pct=0.25,
            base_peak_bytes=1024**3,
            head_peak_bytes=1024**3,
            passed_count=22,
            total_count=22,
        )

    state_path = tmp_path / "state.json"
    work_dir = tmp_path / "work"
    data_dir = tmp_path / "data"

    # Tick 1 (t=1000): PR #2 and #3 start settling; fork PR #1 is ignored.
    out1 = pr_smoke.poll_once(
        StubClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=data_dir,
        state_path=state_path,
        settle_seconds=300,
        cooldown_seconds=1800,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: "base_sha_1",
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out1 == []
    assert compared == []
    assert stat.S_IMODE(state_path.stat().st_mode) == 0o600
    saved = pr_smoke.PollerState.load(state_path)
    assert "1" not in saved.prs and "2" in saved.prs and "3" in saved.prs

    # Tick 2 (t=1305): settled! PR #2 skipped as docs-only; PR #3 runs and gets inconclusive.
    clock[0] = 1305.0
    out2 = pr_smoke.poll_once(
        StubClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=data_dir,
        state_path=state_path,
        settle_seconds=300,
        cooldown_seconds=1800,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: "base_sha_1",
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert [o["action"] for o in out2] == ["skipped_docs_only", "commented"]
    assert compared == [("base_sha_1", "sha_code")]
    assert len(posted) == 1 and posted[0][0] == 3 and posted[0][2] is None

    # Tick 3 (t=2000): still inside 30-min cooldown (1305 + 1800 = 3105), so noisy PR #3 waits.
    clock[0] = 2000.0
    out3 = pr_smoke.poll_once(
        StubClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=data_dir,
        state_path=state_path,
        settle_seconds=300,
        cooldown_seconds=1800,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: "base_sha_1",
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out3 == []

    # Tick 4 (t=3110): cooldown expired; inconclusive PR #3 automatically retries and updates sticky comment 703.
    clock[0] = 3110.0
    next_status[0] = "no_regression"
    out4 = pr_smoke.poll_once(
        StubClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=data_dir,
        state_path=state_path,
        settle_seconds=300,
        cooldown_seconds=1800,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: "base_sha_1",
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert len(out4) == 1 and out4[0]["status"] == "no_regression"
    assert posted[-1][2] == 703

    # Tick 5 (t=6000): now marked benchmarked, so no further run for sha_code.
    clock[0] = 6000.0
    out5 = pr_smoke.poll_once(
        StubClient(),
        repo="acme/quixote",
        work_dir=work_dir,
        data_dir=data_dir,
        state_path=state_path,
        settle_seconds=300,
        cooldown_seconds=1800,
        now_fn=lambda: clock[0],
        compare_fn=fake_compare,
        fetch_fn=lambda *a, **kw: "base_sha_1",
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out5 == []


def test_poll_once_handles_head_moved_and_rate_limit(tmp_path: Path) -> None:
    state_path = tmp_path / "state.json"
    clock = [2000.0]

    class HeadMovedClient:
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            return [_make_pr(9, "sha_stale")]

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return ["src/foo.cc"]

        def upsert_sticky_comment(self, *args: Any, **kwargs: Any) -> int:
            raise AssertionError("must not comment when head moved")

    out = pr_smoke.poll_once(
        HeadMovedClient(),
        repo="acme/quixote",
        work_dir=tmp_path / "work",
        data_dir=tmp_path / "data",
        state_path=state_path,
        settle_seconds=0,
        now_fn=lambda: clock[0],
        fetch_fn=lambda *a, **kw: (_ for _ in ()).throw(pr_smoke.HeadMovedError("moved")),
        ensure_clone_fn=lambda *a, **kw: None,
    )
    assert out == [{"pr": 9, "head_sha": "sha_stale", "action": "head_moved"}]

    # Rate-limited response persists reset time and skips API calls until reset.
    calls = [0]

    class RateLimitClient:
        def get_token(self, repo: str) -> str:
            return "ghs_stub"

        def list_open_prs(self, repo: str) -> list[pr_smoke.PullRequest]:
            calls[0] += 1
            raise pr_smoke.GitHubAPIError(403, "rate limit exceeded", rate_limit_reset=2500.0)

        def list_pr_files(self, repo: str, number: int) -> list[str]:
            return []

        def upsert_sticky_comment(
            self, repo: str, number: int, body: str, *, comment_id: int | None = None, marker: str = pr_smoke.COMMENT_MARKER
        ) -> int:
            return 0

    with pytest.raises(pr_smoke.GitHubAPIError):
        pr_smoke.poll_once(
            RateLimitClient(),
            repo="acme/quixote",
            work_dir=tmp_path / "work",
            data_dir=tmp_path / "data",
            state_path=state_path,
            now_fn=lambda: clock[0],
        )
    assert calls[0] == 1

    # Before reset (2400 < 2500), no API call is made.
    clock[0] = 2400.0
    assert pr_smoke.poll_once(
        RateLimitClient(),
        repo="acme/quixote",
        work_dir=tmp_path / "work",
        data_dir=tmp_path / "data",
        state_path=state_path,
        now_fn=lambda: clock[0],
    ) == []
    assert calls[0] == 1


def test_fetch_pr_commits_verifies_exact_head_sha(tmp_path: Path) -> None:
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
    base_sha = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/heads/main")

    git(src, "checkout", "-b", "feat")
    (src / "a.txt").write_text("pr\n", encoding="utf-8")
    git(src, "commit", "-am", "pr change")
    pr_sha = git(src, "rev-parse", "HEAD")
    git(src, "push", "origin", "HEAD:refs/pull/7/head")

    # Advance main so merge-base differs from origin/main tip.
    git(src, "checkout", "main")
    (src / "b.txt").write_text("other\n", encoding="utf-8")
    git(src, "add", "b.txt")
    git(src, "commit", "-m", "advance main")
    git(src, "push", "origin", "HEAD:refs/heads/main")

    clone = tmp_path / "clone"
    git(tmp_path, "clone", "--no-checkout", str(remote), str(clone))

    got_base = pr_smoke.fetch_pr_commits(
        clone, base_ref="main", pr_number=7, expected_head_sha=pr_sha, token=None
    )
    assert got_base == base_sha

    with pytest.raises(pr_smoke.HeadMovedError):
        pr_smoke.fetch_pr_commits(
            clone, base_ref="main", pr_number=7, expected_head_sha="0" * 40, token=None
        )


def test_git_env_with_token_overrides_host_credential_helper(tmp_path: Path) -> None:
    env = pr_smoke._git_env_with_token("ghs_secret_token", tmp_path)
    assert env["QUIXOTE_GIT_TOKEN"] == "ghs_secret_token"
    assert env["GIT_CONFIG_COUNT"] == "1"
    assert env["GIT_CONFIG_KEY_0"] == "credential.helper"
    assert env["GIT_CONFIG_VALUE_0"] == ""
    askpass = Path(env["GIT_ASKPASS"])
    assert askpass.exists()
    out_user = subprocess.run([str(askpass), "Username for 'https://github.com':"], env=env, capture_output=True, text=True, check=True)
    out_pass = subprocess.run([str(askpass), "Password for 'https://x-access-token@github.com':"], env=env, capture_output=True, text=True, check=True)
    assert out_user.stdout.strip() == "x-access-token"
    assert out_pass.stdout.strip() == "ghs_secret_token"
