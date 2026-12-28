#!/usr/bin/env python3
"""One-shot phone pairing-code runner for the personal WhatsApp bridge.

Steps on "go":
  1. Back up messages.db via SQLite online backup to
     messages.db.bak-<UTC yyyymmddThhmmZ>-prerelink (mode 0600, integrity_check).
  2. Stop the personal launchd bridge (default: com.whatsapp-bridge).
  3. Run the bridge in --pair-phone-once mode, passing John's phone number on
     stdin and receiving one pairing code on a dedicated pipe FD (>= 3).
  4. While the bridge is still live, deliver that single code once to John's
     direct chat through the agent bridge (default: http://localhost:8788/api/send,
     bearer token via Agent-Harness-Reconfig wa_bridge_auth.py), including phone
     steps and expiry clock time.
  5. Wait for the bridge to finish, restart com.whatsapp-bridge unconditionally,
     recount stored sender/is_from_me labels against the backup on "paired", and
     print only "paired" (exit 0) or "expired" (exit 1).

Run with `--recount [BACKUP_PATH]` afterwards to re-run the label recount once
history sync has settled.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import pathlib
import plistlib
import select
import signal
import sqlite3
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable

DEFAULT_LABEL = "com.whatsapp-bridge"
DEFAULT_AGENT_URL = "http://localhost:8788"
DEFAULT_ENV_FILE = pathlib.Path("Code/andrew-pain-workspace/ops/local.env")
DEFAULT_AUTH_HELPER = pathlib.Path("Code/Agent-Harness-Reconfig/ops/signal-pm/whatsapp-poll/wa_bridge_auth.py")
DEFAULT_BRIDGE_DIR = pathlib.Path("firstmate-homes/ahr/projects/whatsapp-mcp/whatsapp-bridge")
PAIR_WINDOW_SECONDS = 160
CODE_WAIT_TIMEOUT_SECONDS = 30.0
BRIDGE_LIVENESS_WAIT_SECONDS = 0.05
BRIDGE_WAIT_TIMEOUT_SECONDS = 240.0
LAUNCHD_STOP_TIMEOUT_SECONDS = 10.0
LAUNCHCTL_NOT_FOUND_EXIT = 113
LAUNCHCTL_BOOTOUT_ABSENT_EXIT = 3

PHONE_STEPS = "WhatsApp > Linked devices > Link a device > Link with phone number instead"


class RunnerError(RuntimeError):
    """Operational error with a secret-free diagnostic message."""


def sanitize_text(text: str, secrets: tuple[str, ...]) -> str:
    cleaned = text
    for secret in secrets:
        if not secret:
            continue
        cleaned = cleaned.replace(secret, "[redacted]")
        compact = secret.replace("-", "")
        if compact and compact != secret:
            cleaned = cleaned.replace(compact, "[redacted]")
    return cleaned


def load_plist(path: pathlib.Path) -> dict:
    try:
        with path.open("rb") as f:
            data = plistlib.load(f)
    except (OSError, plistlib.InvalidFileException, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _plist_program(plist_data: dict) -> str | None:
    program = plist_data.get("Program")
    if program:
        return str(program)
    prog_args = plist_data.get("ProgramArguments") or []
    if prog_args:
        return str(prog_args[0])
    return None


def resolve_auth_header(
    url: str,
    auth_helper: pathlib.Path,
    *,
    explicit_helper: bool,
) -> tuple[str | None, str]:
    """Resolve the agent bridge Authorization header via wa_bridge_auth.py.

    Falls back to WHATSAPP_BRIDGE_TOKEN only when the default auth helper path
    does not exist (standalone checkout without Agent-Harness-Reconfig).
    """
    if auth_helper.is_file():
        try:
            res = subprocess.run(
                [sys.executable, str(auth_helper), "header", url],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise RunnerError(f"auth helper failed to run: {type(exc).__name__}") from exc
        if res.returncode != 0:
            detail = (res.stderr or res.stdout).strip()
            raise RunnerError(f"auth helper failed: {detail or f'exit {res.returncode}'}")
        line = res.stdout.strip()
        if not line:
            return None, ""
        key, sep, value = line.partition(":")
        header_val = value.strip()
        if not sep or key.strip().lower() != "authorization" or not header_val:
            raise RunnerError("auth helper returned an unexpected Authorization header")
        token = header_val[len("Bearer ") :].strip() if header_val.startswith("Bearer ") else header_val
        return header_val, token

    if explicit_helper:
        raise RunnerError(f"auth helper not found: {auth_helper}")

    env_token = (os.environ.get("WHATSAPP_BRIDGE_TOKEN") or "").strip()
    if env_token:
        return f"Bearer {env_token}", env_token
    return None, ""


def read_john_jid(env_file: pathlib.Path) -> tuple[str, str]:
    """Read JOHN_JID from local.env and return (recipient_jid, phone_digits)."""
    try:
        lines = env_file.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise RunnerError(f"cannot read config file {env_file}: {type(exc).__name__}") from exc

    raw_jid = ""
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, sep, value = stripped.partition("=")
        if sep and key.strip() == "JOHN_JID":
            candidate = value.strip().strip('"').strip("'")
            if candidate:
                raw_jid = candidate
                break

    if not raw_jid:
        raise RunnerError(f"JOHN_JID not set in {env_file}")

    user, has_at, domain = raw_jid.partition("@")
    if has_at:
        if domain.lower() != "s.whatsapp.net":
            raise RunnerError("JOHN_JID must be a phone JID (@s.whatsapp.net) to request a pairing code")
        user = user.partition(":")[0]
        recipient_jid = raw_jid
    else:
        recipient_jid = ""

    digits = "".join(ch for ch in user if ch.isdigit())
    if any(ch not in "0123456789+- ()" for ch in user):
        raise RunnerError("JOHN_JID contains unsupported characters")
    if len(digits) <= 6 or digits.startswith("0"):
        raise RunnerError("JOHN_JID must contain an international phone number")
    if not recipient_jid:
        recipient_jid = f"{digits}@s.whatsapp.net"
    return recipient_jid, digits


def backup_messages_db(messages_db: pathlib.Path, now_utc: datetime.datetime | None = None) -> pathlib.Path:
    """Create a mode-0600 SQLite online backup and verify PRAGMA integrity_check."""
    if not messages_db.is_file():
        raise RunnerError(f"messages database not found: {messages_db}")

    stamp = (now_utc or datetime.datetime.now(datetime.timezone.utc)).strftime("%Y%m%dT%H%MZ")
    backup_path = messages_db.parent / f"messages.db.bak-{stamp}-prerelink"

    try:
        fd = os.open(str(backup_path), os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    except FileExistsError as exc:
        raise RunnerError(f"backup already exists: {backup_path}") from exc
    except OSError as exc:
        raise RunnerError(f"cannot create backup {backup_path}: {exc}") from exc
    os.close(fd)

    try:
        src = sqlite3.connect(str(messages_db), timeout=30.0)
        try:
            dst = sqlite3.connect(str(backup_path), timeout=30.0)
            try:
                src.backup(dst)
                # Normalize copied WAL header so read-only tools can open the
                # standalone backup without creating -shm/-wal sidecars.
                dst.execute("PRAGMA journal_mode=DELETE")
            finally:
                dst.close()
        finally:
            src.close()

        os.chmod(backup_path, 0o600)
        mode = stat.S_IMODE(backup_path.stat().st_mode)
        if mode != 0o600:
            raise RunnerError(f"backup permissions are {oct(mode)}, expected 0o600")

        check_conn = sqlite3.connect(f"{backup_path.resolve().as_uri()}?mode=ro&immutable=1", uri=True)
        try:
            rows = check_conn.execute("PRAGMA integrity_check").fetchall()
        finally:
            check_conn.close()
        if rows != [("ok",)]:
            raise RunnerError(f"backup integrity check failed: {rows}")
    except sqlite3.Error as exc:
        try:
            backup_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise RunnerError(f"failed to back up {messages_db}: {exc}") from exc
    except Exception:
        try:
            backup_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise

    return backup_path


def find_latest_backup(messages_db: pathlib.Path) -> pathlib.Path:
    candidates = sorted(messages_db.parent.glob("messages.db.bak-*-prerelink"))
    if not candidates:
        raise RunnerError(f"no prerelink backup found beside {messages_db}")
    return candidates[-1]


def recount_labels_against_backup(messages_db: pathlib.Path, backup_path: pathlib.Path) -> dict[str, int]:
    """Compare stored sender and is_from_me labels in messages_db against backup_path."""
    if not messages_db.is_file():
        raise RunnerError(f"messages database not found: {messages_db}")
    if not backup_path.is_file():
        raise RunnerError(f"backup database not found: {backup_path}")
    try:
        conn = sqlite3.connect(str(messages_db), timeout=30.0)
        try:
            conn.execute("PRAGMA query_only = ON")
            conn.execute("ATTACH DATABASE ? AS bak", (str(backup_path),))
            row = conn.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM bak.messages),
                    (SELECT COUNT(*) FROM main.messages),
                    (SELECT COUNT(*) FROM main.messages WHERE is_from_me = 1),
                    (SELECT COUNT(*) FROM main.messages WHERE is_from_me = 0),
                    (SELECT COUNT(*) FROM bak.messages b
                        LEFT JOIN main.messages l
                          ON l.id = b.id AND l.chat_jid = b.chat_jid
                        WHERE l.id IS NULL),
                    (SELECT COUNT(*) FROM bak.messages b
                        JOIN main.messages l
                          ON l.id = b.id AND l.chat_jid = b.chat_jid
                        WHERE b.sender IS NOT l.sender),
                    (SELECT COUNT(*) FROM bak.messages b
                        JOIN main.messages l
                          ON l.id = b.id AND l.chat_jid = b.chat_jid
                        WHERE b.is_from_me IS NOT l.is_from_me)
                """
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise RunnerError(f"label recount failed: {exc}") from exc

    assert row is not None
    return {
        "backup_rows": int(row[0]),
        "live_rows": int(row[1]),
        "from_me": int(row[2]),
        "from_other": int(row[3]),
        "missing_from_live": int(row[4]),
        "changed_sender": int(row[5]),
        "changed_is_from_me": int(row[6]),
    }


def has_label_drift(counts: dict[str, int]) -> bool:
    return counts["changed_sender"] > 0 or counts["changed_is_from_me"] > 0 or counts["missing_from_live"] > 0


def _launchd_target(label: str) -> str:
    return f"gui/{os.getuid()}/{label}"


def _probe_launchd_service(target: str) -> bool:
    """Return True if loaded, False only if launchctl reports service absent (113)."""
    try:
        res = subprocess.run(
            ["launchctl", "print", target],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise RunnerError(f"failed to run launchctl print {target}: {exc}") from exc
    if res.returncode == 0:
        return True
    if res.returncode == LAUNCHCTL_NOT_FOUND_EXIT:
        return False
    detail = (res.stderr or res.stdout).strip()
    raise RunnerError(f"launchctl print {target} failed (exit {res.returncode})" + (f": {detail}" if detail else ""))


def stop_launchd_service(label: str, on_stop_attempt: Callable[[], None] | None = None) -> None:
    target = _launchd_target(label)
    if not _probe_launchd_service(target):
        return
    if on_stop_attempt is not None:
        on_stop_attempt()
    try:
        res = subprocess.run(
            ["launchctl", "bootout", target],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise RunnerError(f"failed to run launchctl bootout {target}: {exc}") from exc
    if res.returncode not in (0, LAUNCHCTL_BOOTOUT_ABSENT_EXIT):
        detail = (res.stderr or res.stdout).strip()
        raise RunnerError(
            f"launchctl bootout {target} failed (exit {res.returncode})" + (f": {detail}" if detail else "")
        )
    deadline = time.monotonic() + LAUNCHD_STOP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if not _probe_launchd_service(target):
            return
        time.sleep(0.1)
    raise RunnerError(f"timed out waiting for {label} to stop")


def restart_launchd_service(label: str, plist_path: pathlib.Path) -> None:
    domain = f"gui/{os.getuid()}"
    target = f"{domain}/{label}"
    if not _probe_launchd_service(target):
        boot = subprocess.run(
            ["launchctl", "bootstrap", domain, str(plist_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        if boot.returncode != 0 and not _probe_launchd_service(target):
            detail = (boot.stderr or boot.stdout).strip()
            raise RunnerError(f"failed to bootstrap {label}: {detail or f'exit {boot.returncode}'}")
    kick = subprocess.run(
        ["launchctl", "kickstart", target],
        capture_output=True,
        text=True,
        check=False,
    )
    if kick.returncode != 0:
        detail = (kick.stderr or kick.stdout).strip()
        raise RunnerError(f"failed to kickstart {label}: {detail or f'exit {kick.returncode}'}")


def read_code_from_fd(read_fd: int, timeout: float) -> tuple[str, bool]:
    """Read one newline-terminated pairing code from a pipe FD without closing it.

    Returns (code, eof_seen). Keeping the write end open while the login window
    is active lets the caller detect immediate expiry via EOF before delivery.
    """
    buf = bytearray()
    eof_seen = False
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RunnerError("timed out waiting for pairing code from bridge")
        ready, _, _ = select.select([read_fd], [], [], min(remaining, 0.5))
        if not ready:
            continue
        chunk = os.read(read_fd, 64)
        if not chunk:
            eof_seen = True
            break
        buf.extend(chunk)
        if b"\n" in buf or len(buf) >= 128:
            break
    line = buf.split(b"\n", 1)[0].decode("utf-8", errors="strict").strip()
    if not line:
        raise RunnerError("bridge exited without providing a pairing code")
    if any(ord(ch) < 0x20 for ch in line):
        raise RunnerError("bridge returned a malformed pairing code")
    return line, eof_seen


def code_pipe_closed(read_fd: int, timeout: float) -> bool:
    """Return True if the bridge closed the code pipe within timeout (window ended)."""
    ready, _, _ = select.select([read_fd], [], [], timeout)
    if not ready:
        return False
    return os.read(read_fd, 1) == b""


def format_code_message(code: str, now_local: datetime.datetime | None = None) -> str:
    now = now_local or datetime.datetime.now().astimezone()
    expires = now + datetime.timedelta(seconds=PAIR_WINDOW_SECONDS)
    tz_label = expires.strftime("%Z") or expires.strftime("%z")
    expiry_clock = f"{expires.strftime('%H:%M:%S')} {tz_label}".strip()
    return (
        f"WhatsApp link code for your personal bridge: {code}\n\n"
        f"Steps on your phone:\n"
        f"{PHONE_STEPS}\n\n"
        f"Expires at {expiry_clock} (~{PAIR_WINDOW_SECONDS} s). "
        f"One-shot: if it expires unused, it stops with no second code."
    )


def send_code_via_agent_bridge(agent_url: str, auth_header: str | None, recipient_jid: str, message: str) -> None:
    headers = {"Content-Type": "application/json"}
    if auth_header:
        headers["Authorization"] = auth_header
    payload = json.dumps({"recipient": recipient_jid, "message": message}).encode("utf-8")
    req = urllib.request.Request(
        agent_url.rstrip("/") + "/api/send",
        data=payload,
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            status = getattr(resp, "status", 200)
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise RunnerError(f"agent bridge /api/send returned HTTP {exc.code}") from exc
    except urllib.error.URLError as exc:
        raise RunnerError(f"cannot reach agent bridge /api/send: {exc.reason}") from exc

    if status != 200:
        raise RunnerError(f"agent bridge /api/send returned HTTP {status}")
    try:
        body = json.loads(raw.decode("utf-8") if raw else "{}")
    except ValueError as exc:
        raise RunnerError("agent bridge /api/send returned invalid JSON") from exc
    if body.get("success") is not True:
        raise RunnerError("agent bridge /api/send did not confirm delivery")


def terminate_process(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except OSError:
        return
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=5)
        except OSError:
            pass


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="One-shot pairing-code relink runner for the personal WhatsApp bridge."
    )
    parser.add_argument(
        "--env-file",
        help="Path to local.env containing JOHN_JID (default: ~/Code/andrew-pain-workspace/ops/local.env)",
    )
    parser.add_argument(
        "--auth-helper",
        help="Path to wa_bridge_auth.py (default: ~/Code/Agent-Harness-Reconfig/ops/signal-pm/whatsapp-poll/wa_bridge_auth.py)",
    )
    parser.add_argument(
        "--launchd-label",
        default=DEFAULT_LABEL,
        help=f"Personal bridge launchd label (default: {DEFAULT_LABEL})",
    )
    parser.add_argument(
        "--launchd-plist",
        help="Path to personal bridge LaunchAgent plist (default: ~/Library/LaunchAgents/<label>.plist)",
    )
    parser.add_argument(
        "--bridge-dir",
        help="Personal bridge working directory containing store/ (default: from plist or fallback)",
    )
    parser.add_argument(
        "--bridge-bin",
        help="Path to whatsapp-bridge binary (default: from plist or <bridge-dir>/whatsapp-bridge)",
    )
    parser.add_argument(
        "--messages-db",
        help="Path to personal messages.db (default: <bridge-dir>/store/messages.db)",
    )
    parser.add_argument(
        "--agent-bridge-url",
        default=DEFAULT_AGENT_URL,
        help=f"Agent bridge base URL for delivering the code (default: {DEFAULT_AGENT_URL})",
    )
    parser.add_argument(
        "--recount",
        nargs="?",
        const="latest",
        metavar="BACKUP_PATH",
        help="Recount stored sender and is_from_me labels against BACKUP_PATH (or latest prerelink backup) and exit",
    )
    return parser.parse_args(argv)


def resolve_paths(
    args: argparse.Namespace, home: pathlib.Path
) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, dict]:
    env_file = pathlib.Path(args.env_file).expanduser() if args.env_file else home / DEFAULT_ENV_FILE
    auth_helper = pathlib.Path(args.auth_helper).expanduser() if args.auth_helper else home / DEFAULT_AUTH_HELPER
    plist_path = (
        pathlib.Path(args.launchd_plist).expanduser()
        if args.launchd_plist
        else home / "Library" / "LaunchAgents" / f"{args.launchd_label}.plist"
    )
    plist_data = load_plist(plist_path)
    plist_program = _plist_program(plist_data)

    if args.bridge_dir:
        bridge_dir = pathlib.Path(args.bridge_dir).expanduser()
    elif plist_data.get("WorkingDirectory"):
        bridge_dir = pathlib.Path(plist_data["WorkingDirectory"]).expanduser()
    elif plist_program:
        bridge_dir = pathlib.Path(plist_program).expanduser().parent
    else:
        bridge_dir = home / DEFAULT_BRIDGE_DIR

    if args.bridge_bin:
        bridge_bin = pathlib.Path(args.bridge_bin).expanduser()
    elif plist_program:
        bridge_bin = pathlib.Path(plist_program).expanduser()
    else:
        bridge_bin = bridge_dir / "whatsapp-bridge"

    messages_db = (
        pathlib.Path(args.messages_db).expanduser() if args.messages_db else bridge_dir / "store" / "messages.db"
    )
    return env_file, auth_helper, plist_path, bridge_dir, bridge_bin, messages_db, plist_data


def run(argv: list[str]) -> int:
    args = parse_args(argv)
    home = pathlib.Path.home()

    secrets: list[str] = []

    def fail(msg: str) -> int:
        safe = sanitize_text(msg, tuple(secrets))
        sys.stderr.write(f"pair-phone-link: {safe}\n")
        return 2

    try:
        (
            env_file,
            auth_helper,
            plist_path,
            bridge_dir,
            bridge_bin,
            messages_db,
            plist_data,
        ) = resolve_paths(args, home)

        if args.recount is not None:
            backup_path = (
                find_latest_backup(messages_db) if args.recount == "latest" else pathlib.Path(args.recount).expanduser()
            )
            counts = recount_labels_against_backup(messages_db, backup_path)
            sys.stdout.write(
                f"backup={backup_path.name} "
                f"backup_rows={counts['backup_rows']} "
                f"live_rows={counts['live_rows']} "
                f"from_me={counts['from_me']} "
                f"from_other={counts['from_other']} "
                f"changed_sender={counts['changed_sender']} "
                f"changed_is_from_me={counts['changed_is_from_me']} "
                f"missing_from_live={counts['missing_from_live']}\n"
            )
            return 1 if has_label_drift(counts) else 0

        recipient_jid, phone_digits = read_john_jid(env_file)
        secrets.extend([recipient_jid, phone_digits])

        auth_header, token_secret = resolve_auth_header(
            args.agent_bridge_url,
            auth_helper,
            explicit_helper=args.auth_helper is not None,
        )
        if token_secret:
            secrets.append(token_secret)

        if not plist_path.is_file():
            raise RunnerError(f"launchd plist not found: {plist_path}")
        if not bridge_dir.is_dir():
            raise RunnerError(f"bridge directory not found: {bridge_dir}")
        if not bridge_bin.is_file() or not os.access(bridge_bin, os.X_OK):
            raise RunnerError(f"bridge binary is not executable: {bridge_bin}")
        if not messages_db.is_file():
            raise RunnerError(f"messages database not found: {messages_db}")

        backup_path = backup_messages_db(messages_db)

        proc: subprocess.Popen[str] | None = None
        r_fd: int | None = None
        w_fd: int | None = None
        outcome: str | None = None
        rc = 2
        run_error: BaseException | None = None
        restart_error: BaseException | None = None
        needs_restart = False

        def mark_stop_attempted() -> None:
            nonlocal needs_restart
            needs_restart = True

        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def on_sigterm(_signum: int, _frame: object) -> None:
            raise KeyboardInterrupt("terminated by SIGTERM")

        signal.signal(signal.SIGTERM, on_sigterm)
        try:
            stop_launchd_service(args.launchd_label, on_stop_attempt=mark_stop_attempted)
            needs_restart = True

            r_fd, w_fd = os.pipe()
            if w_fd < 3:
                raise RunnerError("failed to allocate pipe file descriptor >= 3")

            child_env = os.environ.copy()
            plist_env = plist_data.get("EnvironmentVariables") or {}
            if "WHATSAPP_DEVICE_NAME" not in child_env and plist_env.get("WHATSAPP_DEVICE_NAME"):
                child_env["WHATSAPP_DEVICE_NAME"] = str(plist_env["WHATSAPP_DEVICE_NAME"])

            proc = subprocess.Popen(
                [
                    str(bridge_bin),
                    "--pair-phone-once",
                    "--pair-code-fd",
                    str(w_fd),
                ],
                cwd=str(bridge_dir),
                env=child_env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                pass_fds=(w_fd,),
                text=True,
            )
            os.close(w_fd)
            w_fd = None

            assert proc.stdin is not None
            try:
                proc.stdin.write(phone_digits + "\n")
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except OSError:
                    pass
                proc.stdin = None

            try:
                code, eof_seen = read_code_from_fd(r_fd, CODE_WAIT_TIMEOUT_SECONDS)
            except RunnerError as exc:
                os.close(r_fd)
                r_fd = None
                try:
                    _, early_stderr = proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    terminate_process(proc)
                    _, early_stderr = proc.communicate(timeout=5)
                detail = (early_stderr or "").strip()
                if detail:
                    raise RunnerError(f"{exc}: {detail}") from exc
                raise
            secrets.append(code)

            # Confirm the bridge still holds the code pipe open (login window
            # still active) and has not exited before delivering the code.
            window_closed = eof_seen or code_pipe_closed(r_fd, BRIDGE_LIVENESS_WAIT_SECONDS)
            if not window_closed and proc.poll() is None:
                message = format_code_message(code)
                send_code_via_agent_bridge(args.agent_bridge_url, auth_header, recipient_jid, message)

            try:
                stdout_text, stderr_text = proc.communicate(timeout=BRIDGE_WAIT_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired as exc:
                terminate_process(proc)
                raise RunnerError("timed out waiting for pairing bridge to exit") from exc

            result_word = (stdout_text or "").strip()
            if proc.returncode == 0 and result_word == "paired":
                outcome, rc = "paired", 0
            elif proc.returncode == 1 and result_word == "expired":
                outcome, rc = "expired", 1
            else:
                detail = (stderr_text or "").strip()
                raise RunnerError(f"pairing bridge failed (exit {proc.returncode})" + (f": {detail}" if detail else ""))
        except BaseException as exc:
            run_error = exc
            if proc is not None:
                terminate_process(proc)
        finally:
            if w_fd is not None:
                try:
                    os.close(w_fd)
                except OSError:
                    pass
            if r_fd is not None:
                try:
                    os.close(r_fd)
                except OSError:
                    pass
            if proc is not None and proc.poll() is None:
                terminate_process(proc)
            if needs_restart:
                try:
                    restart_launchd_service(args.launchd_label, plist_path)
                except BaseException as exc:
                    restart_error = exc
            signal.signal(signal.SIGTERM, prev_sigterm)

        if restart_error is not None:
            if run_error is not None:
                return fail(f"{run_error}; also {restart_error}")
            return fail(str(restart_error))
        if run_error is not None:
            if isinstance(run_error, KeyboardInterrupt):
                return fail("interrupted")
            return fail(str(run_error))

        counts = recount_labels_against_backup(messages_db, backup_path)
        if has_label_drift(counts):
            return fail(
                f"label recount against {backup_path.name} failed: "
                f"changed_sender={counts['changed_sender']} "
                f"changed_is_from_me={counts['changed_is_from_me']} "
                f"missing_from_live={counts['missing_from_live']}"
            )

        assert outcome in ("paired", "expired")
        sys.stdout.write(outcome + "\n")
        return rc
    except RunnerError as exc:
        return fail(str(exc))
    except Exception as exc:
        return fail(f"unexpected error: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:]))
