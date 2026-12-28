#!/usr/bin/env python3
"""Stubbed end-to-end tests for scripts/pair-phone-link.py."""

from __future__ import annotations

import datetime
import http.server
import importlib.util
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
    bridge_wait_for_file: pathlib.Path | None = None,
    bridge_delay_after_code: float = 0.0,
    bridge_cleanup_delay: float = 0.0,
    bridge_skip_code: bool = False,
    bridge_stderr: str = "",
    write_token: bool = True,
    token_value: str = FAKE_TOKEN,
    env_content: str = f'JOHN_JID="{FAKE_JID}"\n',
    initially_loaded: bool = True,
    launchctl_print_exit: int | None = None,
    launchctl_bootout_exit: int | None = None,
    launchctl_kickstart_exit: int | None = None,
    launchctl_sigterm_parent_on_bootout: bool = False,
    mutate_db_on_kickstart: bool = False,
) -> dict[str, pathlib.Path]:
    home = root / "home"
    fakebin = root / "fakebin"
    bridge_dir = home / "bridge-personal"
    store_dir = bridge_dir / "store"
    agent_dir = home / "bridge-agent"
    agent_store = agent_dir / "store"
    launch_agents = home / "Library" / "LaunchAgents"
    env_dir = home / "config"
    for d in (fakebin, store_dir, agent_store, launch_agents, env_dir):
        d.mkdir(parents=True, exist_ok=True)

    # Real WAL-mode SQLite messages.db matching whatsapp-bridge's schema.
    messages_db = store_dir / "messages.db"
    conn = sqlite3.connect(str(messages_db))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT)")
    conn.execute(
        """
        CREATE TABLE messages (
            id TEXT,
            chat_jid TEXT,
            sender TEXT,
            content TEXT,
            is_from_me BOOLEAN,
            PRIMARY KEY (id, chat_jid)
        )
        """
    )
    conn.execute("INSERT INTO chats VALUES ('c1@s.whatsapp.net', 'Alice')")
    conn.execute("INSERT INTO messages VALUES ('m1', 'c1@s.whatsapp.net', 'alice', 'hello', 0)")
    conn.execute("INSERT INTO messages VALUES ('m2', 'c1@s.whatsapp.net', 'me', 'hi back', 1)")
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
import os, pathlib, signal, sqlite3, sys, time
log = pathlib.Path({str(timeline_log)!r})
state = pathlib.Path({str(launchd_state)!r})
db_path = pathlib.Path({str(messages_db)!r})
args = sys.argv[1:]
with log.open("a", encoding="utf-8") as f:
    f.write("launchctl " + " ".join(args) + "\\n")
cmd = args[0] if args else ""
forced_print_exit = {launchctl_print_exit!r}
forced_bootout_exit = {launchctl_bootout_exit!r}
forced_kickstart_exit = {launchctl_kickstart_exit!r}
if cmd == "print":
    if forced_print_exit is not None:
        sys.stderr.write("launchctl error\\n")
        sys.exit(forced_print_exit)
    sys.exit(0 if state.exists() else 113)
elif cmd == "bootout":
    if forced_bootout_exit is not None:
        sys.stderr.write("bootout error\\n")
        sys.exit(forced_bootout_exit)
    if state.exists():
        state.unlink()
        if {launchctl_sigterm_parent_on_bootout!r}:
            os.kill(os.getppid(), signal.SIGTERM)
            time.sleep(0.05)
        sys.exit(0)
    sys.exit(3)
elif cmd == "bootstrap":
    state.write_text("loaded\\n", encoding="utf-8")
    sys.exit(0)
elif cmd == "kickstart":
    if forced_kickstart_exit is not None:
        sys.stderr.write("kickstart error\\n")
        sys.exit(forced_kickstart_exit)
    if {mutate_db_on_kickstart!r}:
        conn = sqlite3.connect(str(db_path))
        conn.execute("UPDATE messages SET sender = 'overwritten', is_from_me = 1 WHERE id = 'm1'")
        conn.commit()
        conn.close()
    sys.exit(0 if state.exists() else 113)
sys.exit(0)
""",
        encoding="utf-8",
    )
    launchctl_path.chmod(0o755)

    wait_path_str = str(bridge_wait_for_file) if bridge_wait_for_file else ""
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

def on_term(signum, frame):
    with log.open("a", encoding="utf-8") as f:
        f.write("bridge terminated\\n")
    sys.exit(143)
signal.signal(signal.SIGTERM, on_term)

sink = None
if not {bridge_skip_code!r}:
    sink = os.fdopen(fd, "w", encoding="utf-8")
    sink.write({bridge_code!r} + "\\n")
    sink.flush()

wait_file = {wait_path_str!r}
if wait_file:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if pathlib.Path(wait_file).exists():
            break
        time.sleep(0.02)

delay = {bridge_delay_after_code!r}
if delay > 0:
    time.sleep(delay)

# Close the code pipe when the login window ends, BEFORE cleanup runs,
# matching pair_phone.go's contract.
if sink is not None:
    sink.close()

cleanup_delay = {bridge_cleanup_delay!r}
if cleanup_delay > 0:
    time.sleep(cleanup_delay)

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

    auth_helper = root / "stub_auth_helper.py"
    auth_helper.write_text(
        f"""#!{sys.executable}
import pathlib, sys
tok_file = pathlib.Path({str(agent_store / ".bridge-token")!r})
if not tok_file.is_file():
    sys.exit(0)
text = tok_file.read_text(encoding="utf-8").strip()
if not text:
    sys.stderr.write("auth helper: empty token\\n")
    sys.exit(1)
sys.stdout.write("Authorization: Bearer " + text + "\\n")
""",
        encoding="utf-8",
    )

    return {
        "home": home,
        "fakebin": fakebin,
        "bridge_dir": bridge_dir,
        "bridge_bin": bridge_bin,
        "store_dir": store_dir,
        "messages_db": messages_db,
        "env_file": env_file,
        "personal_plist": personal_plist,
        "agent_plist": agent_plist,
        "timeline_log": timeline_log,
        "bridge_record": bridge_record,
        "launchd_state": launchd_state,
        "auth_helper": auth_helper,
    }


def run_runner(
    fixture: dict[str, pathlib.Path],
    agent_url: str,
    extra_args: list[str] | None = None,
    extra_env: dict[str, str] | None = None,
    use_auth_helper: bool = True,
    use_env_file: bool = True,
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
    ]
    if use_env_file:
        cmd.extend(["--env-file", str(fixture["env_file"])])
    if use_auth_helper:
        cmd.extend(["--auth-helper", str(fixture["auth_helper"])])
    if extra_args:
        cmd.extend(extra_args)
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=30)


class PairPhoneLinkTest(unittest.TestCase):
    def test_paired_happy_path_backups_stops_delivers_restarts_and_prints_only_paired(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            timeline = root / "timeline.log"
            sent_marker = root / "sent.marker"

            def log_send(_req: dict) -> None:
                with timeline.open("a", encoding="utf-8") as f:
                    f.write("http /api/send\n")
                sent_marker.write_text("ok\n", encoding="utf-8")

            with StubAgentBridge(on_request=log_send) as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_outcome="paired",
                    bridge_exit=0,
                    bridge_wait_for_file=sent_marker,
                )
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
                        conn.execute("SELECT id, sender, content, is_from_me FROM messages ORDER BY id").fetchall(),
                        [("m1", "alice", "hello", 0), ("m2", "me", "hi back", 1)],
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
            sent_marker = root / "sent.marker"

            def on_send(_req: dict) -> None:
                sent_marker.write_text("ok\n", encoding="utf-8")

            with StubAgentBridge(on_request=on_send) as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_outcome="expired",
                    bridge_exit=1,
                    bridge_wait_for_file=sent_marker,
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 1, f"stderr={proc.stderr!r}")
                self.assertEqual(proc.stdout, "expired\n")
                self.assertEqual(proc.stderr, "")
                self.assertEqual(len(agent.requests), 1)
                self.assertTrue(fx["launchd_state"].exists())

    def test_expired_bridge_with_delayed_cleanup_does_not_deliver_code(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_outcome="expired",
                    bridge_exit=1,
                    bridge_cleanup_delay=0.35,
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 1, f"stderr={proc.stderr!r}")
                self.assertEqual(proc.stdout, "expired\n")
                self.assertEqual(proc.stderr, "")
                self.assertEqual(len(agent.requests), 0)
                self.assertTrue(fx["launchd_state"].exists())

    def test_label_recount_detects_changed_sender_and_is_from_me_after_paired_and_expired(self) -> None:
        for outcome, exit_code in (("paired", 0), ("expired", 1)):
            with self.subTest(outcome=outcome):
                with tempfile.TemporaryDirectory() as tmp:
                    root = pathlib.Path(tmp)
                    sent_marker = root / "sent.marker"

                    def on_send(_req: dict, marker: pathlib.Path = sent_marker) -> None:
                        marker.write_text("ok\n", encoding="utf-8")

                    with StubAgentBridge(on_request=on_send) as agent:
                        fx = make_fixture(
                            root,
                            agent_port=agent.port,
                            bridge_outcome=outcome,
                            bridge_exit=exit_code,
                            bridge_wait_for_file=sent_marker,
                            mutate_db_on_kickstart=True,
                        )
                        proc = run_runner(fx, agent.url)

                        self.assertEqual(proc.returncode, 2)
                        self.assertEqual(proc.stdout, "")
                        self.assertIn("changed_sender=1", proc.stderr)
                        self.assertIn("changed_is_from_me=1", proc.stderr)

    def test_recount_standalone_mode_reports_clean_drifted_and_refuses_bad_backups(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(root, agent_port=agent.port)

                # No backups exist yet -> fail closed.
                no_bak = run_runner(fx, agent.url, extra_args=["--recount"])
                self.assertEqual(no_bak.returncode, 2)
                self.assertEqual(no_bak.stdout, "")
                self.assertIn("no prerelink backup", no_bak.stderr)

                # Explicit missing backup -> fail closed.
                missing = run_runner(fx, agent.url, extra_args=["--recount", str(root / "missing.db")])
                self.assertEqual(missing.returncode, 2)
                self.assertEqual(missing.stdout, "")
                self.assertIn("backup database not found", missing.stderr)

                # Corrupt backup file -> fail closed.
                corrupt = fx["store_dir"] / "corrupt.bak"
                corrupt.write_bytes(b"not sqlite")
                bad = run_runner(fx, agent.url, extra_args=["--recount", str(corrupt)])
                self.assertEqual(bad.returncode, 2)
                self.assertEqual(bad.stdout, "")
                self.assertIn("label recount failed", bad.stderr)

                # Clean backup -> exit 0; drifted DB -> exit 1.
                backup = fx["store_dir"] / "messages.db.bak-20261228T1230Z-prerelink"
                src = sqlite3.connect(str(fx["messages_db"]))
                dst = sqlite3.connect(str(backup))
                src.backup(dst)
                dst.execute("PRAGMA journal_mode=DELETE")
                dst.close()
                src.close()

                clean = run_runner(fx, agent.url, extra_args=["--recount"])
                self.assertEqual(clean.returncode, 0, f"stderr={clean.stderr!r}")
                self.assertIn("backup_rows=2", clean.stdout)
                self.assertIn("changed_sender=0", clean.stdout)
                self.assertIn("changed_is_from_me=0", clean.stdout)
                self.assertFalse(fx["timeline_log"].exists())

                conn = sqlite3.connect(str(fx["messages_db"]))
                conn.execute("UPDATE messages SET sender = 'corrupted' WHERE id = 'm1'")
                conn.commit()
                conn.close()

                drifted = run_runner(fx, agent.url, extra_args=["--recount", str(backup)])
                self.assertEqual(drifted.returncode, 1)
                self.assertIn("changed_sender=1", drifted.stdout)
                self.assertEqual(len(agent.requests), 0)

    def test_delivery_failure_terminates_bridge_restarts_service_and_redacts_secrets(self) -> None:
        cases = [
            ("http_500", 500, {"success": False}, "HTTP 500"),
            ("unconfirmed_200", 200, {"success": False}, "did not confirm delivery"),
        ]
        for name, status, body, needle in cases:
            with self.subTest(name=name):
                with tempfile.TemporaryDirectory() as tmp:
                    root = pathlib.Path(tmp)
                    with StubAgentBridge(status=status, body=body) as agent:
                        fx = make_fixture(
                            root,
                            agent_port=agent.port,
                            bridge_delay_after_code=10.0,
                        )
                        proc = run_runner(fx, agent.url)

                        self.assertEqual(proc.returncode, 2)
                        self.assertEqual(proc.stdout, "")
                        self.assertIn(needle, proc.stderr)
                        events = fx["timeline_log"].read_text(encoding="utf-8").splitlines()
                        self.assertIn("bridge terminated", events)
                        self.assertTrue(fx["launchd_state"].exists())
                        for secret in (FAKE_CODE, FAKE_PHONE, FAKE_JID, FAKE_TOKEN):
                            self.assertNotIn(secret, proc.stderr)

    def test_bridge_exit_without_code_surfaces_bridge_stderr_does_not_send_and_restarts(self) -> None:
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

    def test_launchctl_guard_errors_refuse_and_restart_failure_exits_2(self) -> None:
        with self.subTest("print_probe_error"):
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                with StubAgentBridge() as agent:
                    fx = make_fixture(root, agent_port=agent.port, launchctl_print_exit=5)
                    proc = run_runner(fx, agent.url)

                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertIn("exit 5", proc.stderr)
                    self.assertEqual(len(agent.requests), 0)
                    self.assertFalse(fx["bridge_record"].exists())
                    events = fx["timeline_log"].read_text(encoding="utf-8").splitlines()
                    self.assertFalse(any("bootout" in line for line in events))

        with self.subTest("bootout_error"):
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                with StubAgentBridge() as agent:
                    fx = make_fixture(root, agent_port=agent.port, launchctl_bootout_exit=5)
                    proc = run_runner(fx, agent.url)

                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertIn("bootout", proc.stderr)
                    self.assertEqual(len(agent.requests), 0)
                    self.assertFalse(fx["bridge_record"].exists())

        with self.subTest("kickstart_failure_on_restart"):
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                sent_marker = root / "sent.marker"

                def on_send(_req: dict) -> None:
                    sent_marker.write_text("ok\n", encoding="utf-8")

                with StubAgentBridge(on_request=on_send) as agent:
                    fx = make_fixture(
                        root,
                        agent_port=agent.port,
                        bridge_wait_for_file=sent_marker,
                        launchctl_kickstart_exit=1,
                    )
                    proc = run_runner(fx, agent.url)

                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertIn("kickstart", proc.stderr)

    def test_auth_helper_malformed_and_missing_refusals(self) -> None:
        with self.subTest("malformed_header"):
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                with StubAgentBridge() as agent:
                    fx = make_fixture(root, agent_port=agent.port)
                    bad_helper = root / "bad_auth.py"
                    bad_helper.write_text(f"#!{sys.executable}\nprint('not-a-header')\n", encoding="utf-8")
                    proc = run_runner(
                        fx,
                        agent.url,
                        extra_args=["--auth-helper", str(bad_helper)],
                        use_auth_helper=False,
                    )
                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertIn("unexpected Authorization header", proc.stderr)
                    self.assertFalse(fx["timeline_log"].exists())
                    self.assertEqual(len(agent.requests), 0)

        with self.subTest("missing_explicit_helper"):
            with tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                with StubAgentBridge() as agent:
                    fx = make_fixture(root, agent_port=agent.port)
                    proc = run_runner(
                        fx,
                        agent.url,
                        extra_args=["--auth-helper", str(root / "no_such_helper.py")],
                        use_auth_helper=False,
                    )
                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertIn("auth helper not found", proc.stderr)
                    self.assertFalse(fx["timeline_log"].exists())
                    self.assertEqual(len(agent.requests), 0)

    def test_sigterm_during_stop_still_restarts_launchd_service(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with StubAgentBridge() as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    launchctl_sigterm_parent_on_bootout=True,
                )
                proc = run_runner(fx, agent.url)

                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertIn("interrupted", proc.stderr)
                self.assertTrue(fx["launchd_state"].exists())
                events = fx["timeline_log"].read_text(encoding="utf-8").splitlines()
                uid = os.getuid()
                self.assertIn(f"launchctl bootstrap gui/{uid} {fx['personal_plist']}", events)
                self.assertIn(f"launchctl kickstart gui/{uid}/com.whatsapp-bridge", events)

    def test_preflight_failures_never_stop_launchd_or_send(self) -> None:
        cases = [
            ("missing_john_jid", {"env_content": "OTHER=1\n"}, None),
            ("lid_jid_rejected", {"env_content": "JOHN_JID=999888777666@lid\n"}, None),
            ("leading_zero_phone", {"env_content": "JOHN_JID=07700900123@s.whatsapp.net\n"}, None),
            ("empty_token_file", {"token_value": "   "}, None),
            ("missing_env_file", {}, lambda fx: fx["env_file"].unlink()),
            ("missing_plist", {}, lambda fx: fx["personal_plist"].unlink()),
            ("non_executable_bridge", {}, lambda fx: fx["bridge_bin"].chmod(0o644)),
        ]
        for name, fx_kwargs, mutate in cases:
            with self.subTest(name=name):
                with tempfile.TemporaryDirectory() as tmp:
                    root = pathlib.Path(tmp)
                    with StubAgentBridge() as agent:
                        fx = make_fixture(root, agent_port=agent.port, **fx_kwargs)
                        if mutate is not None:
                            mutate(fx)
                        proc = run_runner(fx, agent.url)

                        self.assertEqual(proc.returncode, 2)
                        self.assertEqual(proc.stdout, "")
                        self.assertNotEqual(proc.stderr.strip(), "")
                        self.assertEqual(len(agent.requests), 0)
                        self.assertFalse(fx["timeline_log"].exists())
                        self.assertTrue(fx["launchd_state"].exists())
                        self.assertNotIn("999888777666", proc.stderr)
                        self.assertNotIn("07700900123", proc.stderr)

    def test_corrupted_messages_db_fails_before_stopping_launchd_and_removes_partial_backup(self) -> None:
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

    def test_env_token_is_used_without_an_auth_helper(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            sent_marker = root / "sent.marker"

            def on_send(_req: dict) -> None:
                sent_marker.write_text("ok\n", encoding="utf-8")

            with StubAgentBridge(on_request=on_send) as agent:
                fx = make_fixture(
                    root,
                    agent_port=agent.port,
                    bridge_wait_for_file=sent_marker,
                )
                env_token = "env-token-999999"
                proc = run_runner(
                    fx,
                    agent.url,
                    extra_env={"WHATSAPP_BRIDGE_TOKEN": env_token},
                    use_auth_helper=False,
                )
                self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr!r}")
                self.assertEqual(
                    agent.requests[0]["headers"].get("authorization"),
                    f"Bearer {env_token}",
                )

    # The runner carries no path of one computer: what it cannot be told or read
    # from the plist, it asks for before it stops the bridge.
    def test_missing_settings_are_refused_before_anything_is_stopped(self) -> None:
        cases = [
            ("no_env_file", {"use_env_file": False}, {}, "--env-file is required"),
            ("no_helper_and_no_token", {"use_auth_helper": False}, {}, "WHATSAPP_BRIDGE_TOKEN"),
            ("plist_names_no_directory", {}, {"Label": "com.whatsapp-bridge"}, "pass --bridge-dir"),
        ]
        for name, runner_kwargs, plist, needle in cases:
            with self.subTest(name=name):
                with tempfile.TemporaryDirectory() as tmp:
                    root = pathlib.Path(tmp)
                    with StubAgentBridge() as agent:
                        fx = make_fixture(root, agent_port=agent.port)
                        if plist:
                            fx["personal_plist"].write_bytes(plistlib.dumps(plist))
                        proc = run_runner(fx, agent.url, **runner_kwargs)

                        self.assertEqual(proc.returncode, 2)
                        self.assertIn(needle, proc.stderr)
                        self.assertFalse(fx["timeline_log"].exists())
                        self.assertFalse(fx["bridge_record"].exists())
                        self.assertEqual(len(agent.requests), 0)

    def test_backup_refuses_to_overwrite_existing_file(self) -> None:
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


if __name__ == "__main__":
    unittest.main()
