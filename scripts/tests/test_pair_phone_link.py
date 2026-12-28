#!/usr/bin/env python3
"""Stubbed end-to-end tests for scripts/pair-phone-link.py."""

from __future__ import annotations

import http.server
import json
import os
import pathlib
import plistlib
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
RUNNER = REPO_ROOT / "scripts" / "pair-phone-link.py"
FAKE_PHONE = "447700900123"
FAKE_JID = f"{FAKE_PHONE}@s.whatsapp.net"
FAKE_TOKEN = "agent-secret-token-1234567890"
FAKE_CODE = "ABCD-1234"


class StubAgentBridge:
    """Loopback HTTP server standing in for the port-8788 agent bridge."""

    def __init__(self, *, status: int = 200, body: dict | None = None, on_request=None):
        self.status = status
        self.body = {"success": True, "message": "sent"} if body is None else body
        self.on_request = on_request
        self.requests: list[dict] = []
        self._server: http.server.ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def __enter__(self) -> StubAgentBridge:
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                record = {
                    "path": self.path,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": json.loads(raw.decode("utf-8")) if raw else {},
                }
                outer.requests.append(record)
                if outer.on_request is not None:
                    outer.on_request(record)
                payload = json.dumps(outer.body).encode("utf-8")
                self.send_response(outer.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args) -> None:  # noqa: A002
                return

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.server_address[1]

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def __exit__(self, *exc) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)


def make_fixture(
    root: pathlib.Path,
    *,
    agent_port: int,
    bridge_outcome: str = "paired",
    bridge_exit: int = 0,
    bridge_code: str = FAKE_CODE,
    bridge_delay_after_code: float = 0.0,
    bridge_skip_code: bool = False,
    bridge_stderr: str = "",
    write_token: bool = True,
    token_value: str = FAKE_TOKEN,
    env_content: str = f'JOHN_JID="{FAKE_JID}"\n',
    initially_loaded: bool = True,
) -> dict[str, pathlib.Path]:
    home = root / "home"
    fakebin = root / "fakebin"
    bridge_dir = home / "bridge-personal"
    store_dir = bridge_dir / "store"
    agent_dir = home / "bridge-agent"
    agent_store = agent_dir / "store"
    launch_agents = home / "Library" / "LaunchAgents"
    env_dir = home / "Code" / "andrew-pain-workspace" / "ops"
    for d in (fakebin, store_dir, agent_store, launch_agents, env_dir):
        d.mkdir(parents=True, exist_ok=True)

    # Real WAL-mode SQLite messages.db with sample data.
    messages_db = store_dir / "messages.db"
    conn = sqlite3.connect(str(messages_db))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT)")
    conn.execute("CREATE TABLE messages (id TEXT PRIMARY KEY, chat_jid TEXT, content TEXT)")
    conn.execute("INSERT INTO chats VALUES ('c1@s.whatsapp.net', 'Alice')")
    conn.execute("INSERT INTO messages VALUES ('m1', 'c1@s.whatsapp.net', 'hello')")
    conn.commit()
    conn.close()

    env_file = env_dir / "local.env"
    env_file.write_text(env_content, encoding="utf-8")

    if write_token:
        token_file = agent_store / ".bridge-token"
        token_file.write_text(token_value + "\n", encoding="utf-8")
        token_file.chmod(0o600)

    timeline_log = root / "timeline.log"
    bridge_record = root / "bridge_record.json"
    launchd_state = root / "launchd_loaded"
    if initially_loaded:
        launchd_state.write_text("loaded\n", encoding="utf-8")

    # Fake launchctl tracking loaded/unloaded state and logging commands.
    launchctl_path = fakebin / "launchctl"
    launchctl_path.write_text(
        f"""#!{sys.executable}
import pathlib, sys
log = pathlib.Path({str(timeline_log)!r})
state = pathlib.Path({str(launchd_state)!r})
args = sys.argv[1:]
with log.open("a", encoding="utf-8") as f:
    f.write("launchctl " + " ".join(args) + "\\n")
cmd = args[0] if args else ""
if cmd == "print":
    sys.exit(0 if state.exists() else 113)
elif cmd == "bootout":
    if state.exists():
        state.unlink()
        sys.exit(0)
    sys.exit(3)
elif cmd == "bootstrap":
    state.write_text("loaded\\n", encoding="utf-8")
    sys.exit(0)
elif cmd == "kickstart":
    sys.exit(0 if state.exists() else 113)
sys.exit(0)
""",
        encoding="utf-8",
    )
    launchctl_path.chmod(0o755)

    # Fake whatsapp-bridge executable implementing the one-shot CLI contract.
    bridge_bin = bridge_dir / "whatsapp-bridge"
    bridge_bin.write_text(
        f"""#!{sys.executable}
import json, os, pathlib, signal, sys, time

log = pathlib.Path({str(timeline_log)!r})
rec = pathlib.Path({str(bridge_record)!r})
with log.open("a", encoding="utf-8") as f:
    f.write("bridge start\\n")

args = sys.argv[1:]
fd = -1
if "--pair-code-fd" in args:
    fd = int(args[args.index("--pair-code-fd") + 1])

phone_line = sys.stdin.readline().strip()
rec.write_text(json.dumps({{
    "argv": args,
    "cwd": os.getcwd(),
    "phone_stdin": phone_line,
    "fd": fd,
    "device_name": os.environ.get("WHATSAPP_DEVICE_NAME", ""),
}}), encoding="utf-8")

terminated = False
def on_term(signum, frame):
    global terminated
    terminated = True
    with log.open("a", encoding="utf-8") as f:
        f.write("bridge terminated\\n")
    sys.exit(143)
signal.signal(signal.SIGTERM, on_term)

if not {bridge_skip_code!r}:
    with os.fdopen(fd, "w", encoding="utf-8") as sink:
        sink.write({bridge_code!r} + "\\n")
        sink.flush()

delay = {bridge_delay_after_code!r}
if delay > 0:
    time.sleep(delay)

if {bridge_stderr!r}:
    sys.stderr.write({bridge_stderr!r} + "\\n")
if {bridge_outcome!r}:
    sys.stdout.write({bridge_outcome!r} + "\\n")
sys.exit({bridge_exit!r})
""",
        encoding="utf-8",
    )
    bridge_bin.chmod(0o755)

    personal_plist = launch_agents / "com.whatsapp-bridge.plist"
    personal_plist.write_bytes(
        plistlib.dumps(
            {
                "Label": "com.whatsapp-bridge",
                "Program": str(bridge_bin),
                "WorkingDirectory": str(bridge_dir),
                "EnvironmentVariables": {
                    "WHATSAPP_BRIDGE_PORT": "47787",
                    "WHATSAPP_DEVICE_NAME": "Personal Mac",
                },
                "KeepAlive": True,
                "RunAtLoad": True,
            }
        )
    )

    agent_plist = launch_agents / "com.whatsapp-bridge-claude.plist"
    agent_plist.write_bytes(
        plistlib.dumps(
            {
                "Label": "com.whatsapp-bridge-claude",
                "Program": str(agent_dir / "whatsapp-bridge"),
                "WorkingDirectory": str(agent_dir),
                "EnvironmentVariables": {"WHATSAPP_BRIDGE_PORT": str(agent_port)},
                "KeepAlive": True,
                "RunAtLoad": True,
            }
        )
    )

    return {
        "home": home,
        "fakebin": fakebin,
        "bridge_dir": bridge_dir,
        "store_dir": store_dir,
        "messages_db": messages_db,
        "env_file": env_file,
        "personal_plist": personal_plist,
        "agent_plist": agent_plist,
        "timeline_log": timeline_log,
        "bridge_record": bridge_record,
        "launchd_state": launchd_state,
    }


def run_runner(
    fixture: dict[str, pathlib.Path],
    agent_url: str,
    extra_args: list[str] | None = None,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {
        "HOME": str(fixture["home"]),
        "PATH": f"{fixture['fakebin']}:/usr/bin:/bin",
        "TZ": "UTC",
    }
    if extra_env:
        env.update(extra_env)
    cmd = [
        sys.executable,
        str(RUNNER),
        "--agent-bridge-url",
        agent_url,
        *(extra_args or []),
    ]
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)


class PairPhoneLinkTest(unittest.TestCase):
    def test_paired_happy_path_backups_stops_delivers_restarts_and_prints_only_paired(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            timeline = root / "timeline.log"

            def log_send(_req: dict) -> None:
                with timeline.open("a", encoding="utf-8") as f:
                    f.write("http /api/send\n")

            with StubAgentBridge(on_request=log_send) as agent:
                fx = make_fixture(root, agent_port=agent.port, bridge_outcome="paired", bridge_exit=0)
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr!r}")
                self.assertEqual(proc.stdout, "paired\n")
                self.assertEqual(proc.stderr, "")

                # Dated backup with mode 0600 and passing integrity_check.
                backups = list(fx["store_dir"].glob("messages.db.bak-*-prerelink"))
                self.assertEqual(len(backups), 1)
                backup = backups[0]
                self.assertRegex(backup.name, r"^messages\.db\.bak-\d{8}T\d{4}Z-prerelink$")
                self.assertEqual(stat.S_IMODE(backup.stat().st_mode), 0o600)

                conn = sqlite3.connect(f"file:{backup}?mode=ro", uri=True)
                try:
                    self.assertEqual(conn.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
                    self.assertEqual(
                        conn.execute("SELECT id, content FROM messages").fetchall(),
                        [("m1", "hello")],
                    )
                finally:
                    conn.close()

                # Exactly one message delivered to John's direct chat via agent bridge.
                self.assertEqual(len(agent.requests), 1)
                req = agent.requests[0]
                self.assertEqual(req["path"], "/api/send")
                self.assertEqual(req["headers"].get("authorization"), f"Bearer {FAKE_TOKEN}")
                self.assertEqual(req["body"].get("recipient"), FAKE_JID)
                msg = req["body"].get("message", "")
                self.assertIn(FAKE_CODE, msg)
                self.assertIn(
                    "WhatsApp > Linked devices > Link a device > Link with phone number instead",
                    msg,
                )
                self.assertRegex(msg, r"\b\d{2}:\d{2}:\d{2}\b")

                # Bridge received phone via stdin only (never argv) and fd >= 3.
                bridge_rec = json.loads(fx["bridge_record"].read_text(encoding="utf-8"))
                self.assertIn("--pair-phone-once", bridge_rec["argv"])
                self.assertGreaterEqual(bridge_rec["fd"], 3)
                self.assertEqual(bridge_rec["phone_stdin"], FAKE_PHONE)
                self.assertEqual(bridge_rec["device_name"], "Personal Mac")
                self.assertNotIn(FAKE_PHONE, " ".join(bridge_rec["argv"]))

                # Step order: stop -> bridge -> send -> restart.
                events = fx["timeline_log"].read_text(encoding="utf-8").splitlines()
                uid = os.getuid()
                bootout_idx = events.index(f"launchctl bootout gui/{uid}/com.whatsapp-bridge")
                bridge_idx = events.index("bridge start")
                send_idx = events.index("http /api/send")
                bootstrap_idx = events.index(f"launchctl bootstrap gui/{uid} {fx['personal_plist']}")
                kickstart_idx = events.index(f"launchctl kickstart gui/{uid}/com.whatsapp-bridge")
                self.assertLess(bootout_idx, bridge_idx)
                self.assertLess(bridge_idx, send_idx)
                self.assertLess(send_idx, bootstrap_idx)
                self.assertLess(bootstrap_idx, kickstart_idx)
                self.assertTrue(fx["launchd_state"].exists())

                # No secrets leaked to stdout, stderr, or launchctl logs.
                combined = proc.stdout + proc.stderr + "\n".join(events)
                for secret in (FAKE_CODE, FAKE_PHONE, FAKE_JID, FAKE_TOKEN):
                    self.assertNotIn(secret, combined)

    def test_expired_prints_only_expired_exits_1_sends_once_and_restarts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_outcome="expired",
                    bridge_exit=1,
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 1, f"stderr={proc.stderr!r}")
                self.assertEqual(proc.stdout, "expired\n")
                self.assertEqual(proc.stderr, "")
                self.assertEqual(len(agent.requests), 1)
                self.assertTrue(fx["launchd_state"].exists())

    def test_delivery_failure_terminates_bridge_restarts_service_and_redacts_secrets(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge(status=500, body={"success": False}) as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_delay_after_code=10.0,
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertIn("HTTP 500", proc.stderr)
                events = fx["timeline_log"].read_text(encoding="utf-8").splitlines()
                self.assertIn("bridge terminated", events)
                self.assertTrue(fx["launchd_state"].exists())
                for secret in (FAKE_CODE, FAKE_PHONE, FAKE_JID, FAKE_TOKEN):
                    self.assertNotIn(secret, proc.stderr)

    def test_bridge_exit_without_code_surfaces_bridge_stderr_does_not_send_and_restarts(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_skip_code=True,
                    bridge_outcome="",
                    bridge_exit=2,
                    bridge_stderr="store already contains a paired device",
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertIn("store already contains a paired device", proc.stderr)
                self.assertEqual(len(agent.requests), 0)
                self.assertTrue(fx["launchd_state"].exists())

    def test_preflight_failures_never_stop_launchd_or_send(self) -> None:
        cases = [
            ("missing_john_jid", {"env_content": "OTHER=1\n"}, {}),
            (
                "lid_jid_rejected",
                {"env_content": "JOHN_JID=999888777666@lid\n"},
                {},
            ),
            ("empty_token_file", {"token_value": "   "}, {}),
        ]
        for name, fx_kwargs, extra_env in cases:
            with self.subTest(name=name):
                with tempfile.TemporaryDirectory() as tmp:
                    root = pathlib.Path(tmp)
                    with StubAgentBridge() as agent:
                        fx = make_fixture(root, agent_port=agent.port, **fx_kwargs)
                        proc = run_runner(fx, agent.url, extra_env=extra_env)

                        self.assertEqual(proc.returncode, 2)
                        self.assertEqual(proc.stdout, "")
                        self.assertNotEqual(proc.stderr.strip(), "")
                        self.assertEqual(len(agent.requests), 0)
                        self.assertFalse(fx["timeline_log"].exists())
                        self.assertTrue(fx["launchd_state"].exists())
                        self.assertNotIn("999888777666", proc.stderr)

    def test_corrupted_messages_db_fails_before_stopping_launchd_and_removes_partial_backup(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(root, agent_port=agent.port)
                fx["messages_db"].write_bytes(b"not a valid sqlite database")
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertFalse(fx["timeline_log"].exists())
                self.assertEqual(len(agent.requests), 0)
                backups = list(fx["store_dir"].glob("messages.db.bak-*-prerelink"))
                self.assertEqual(backups, [])

    def test_token_env_and_store_dir_override_precedence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(root, agent_port=agent.port)
                override_token = "env-override-token-999999"
                proc = run_runner(
                    fx,
                    agent.url,
                    extra_env={"WHATSAPP_BRIDGE_TOKEN": override_token},
                )
                self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr!r}")
                self.assertEqual(
                    agent.requests[0]["headers"].get("authorization"),
                    f"Bearer {override_token}",
                )

            with tempfile.TemporaryDirectory() as tmp2:
                root2 = pathlib.Path(tmp2)
                with StubAgentBridge() as agent2:
                    fx2 = make_fixture(root2, agent_port=agent2.port)
                    alt_store = root2 / "alt-store"
                    alt_store.mkdir()
                    alt_token = "store-dir-token-888888"
                    (alt_store / ".bridge-token").write_text(alt_token + "\n", encoding="utf-8")
                    proc2 = run_runner(
                        fx2,
                        agent2.url,
                        extra_env={"WHATSAPP_BRIDGE_STORE_DIR": str(alt_store)},
                    )
                    self.assertEqual(proc2.returncode, 0, f"stderr={proc2.stderr!r}")
                    self.assertEqual(
                        agent2.requests[0]["headers"].get("authorization"),
                        f"Bearer {alt_token}",
                    )

    def test_backup_refuses_to_overwrite_existing_file(self) -> None:
        import datetime
        import importlib.util

        spec = importlib.util.spec_from_file_location("pair_phone_link", RUNNER)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            store = pathlib.Path(tmp)
            db = store / "messages.db"
            conn = sqlite3.connect(str(db))
            conn.execute("CREATE TABLE t(x)")
            conn.commit()
            conn.close()

            fixed_now = datetime.datetime(2026, 12, 28, 12, 30, tzinfo=datetime.timezone.utc)
            existing = store / "messages.db.bak-20261228T1230Z-prerelink"
            existing.write_text("keep-me", encoding="utf-8")

            with self.assertRaises(mod.RunnerError):
                mod.backup_messages_db(db, now_utc=fixed_now)
            self.assertEqual(existing.read_text(encoding="utf-8"), "keep-me")

    def test_fallback_store_token_resolution_for_port_8788(self) -> None:
        import importlib.util

        spec = importlib.util.spec_from_file_location("pair_phone_link", RUNNER)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            fake_home = pathlib.Path(tmp)
            fallback = fake_home / ".local" / "share" / "whatsapp-bridge-claude" / "store"
            fallback.mkdir(parents=True)
            (fallback / ".bridge-token").write_text("fallback-8788-token\n", encoding="utf-8")
            old_tok = os.environ.pop("WHATSAPP_BRIDGE_TOKEN", None)
            old_dir = os.environ.pop("WHATSAPP_BRIDGE_STORE_DIR", None)
            try:
                got = mod.resolve_bridge_token("http://localhost:8788", fake_home)
                self.assertEqual(got, "fallback-8788-token")
            finally:
                if old_tok is not None:
                    os.environ["WHATSAPP_BRIDGE_TOKEN"] = old_tok
                if old_dir is not None:
                    os.environ["WHATSAPP_BRIDGE_STORE_DIR"] = old_dir


if __name__ == "__main__":
    unittest.main()
