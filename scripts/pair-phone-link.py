#!/usr/bin/env python3
"""One-shot phone pairing-code runner for the personal WhatsApp bridge.

Steps on "go":
  1. Back up messages.db via SQLite online backup to
     messages.db.bak-<UTC yyyymmddThhmmZ>-prerelink (mode 0600, integrity_check).
  2. Stop the personal launchd bridge (default: com.whatsapp-bridge).
  3. Run the bridge in --pair-phone-once mode, passing John's phone number on
     stdin and receiving one pairing code on a dedicated pipe FD (>= 3).
  4. Deliver that single code once to John's direct chat through the agent
     bridge (default: http://localhost:8788/api/send, bearer token resolved
     with wa_bridge_auth.py's scheme), including phone steps and expiry clock time.
  5. Wait for the bridge to finish, restart com.whatsapp-bridge unconditionally,
     and print only "paired" (exit 0) or "expired" (exit 1).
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
import urllib.parse
import urllib.request

DEFAULT_LABEL = "com.whatsapp-bridge"
DEFAULT_AGENT_URL = "http://localhost:8788"
DEFAULT_ENV_FILE = pathlib.Path("Code/andrew-pain-workspace/ops/local.env")
DEFAULT_BRIDGE_DIR = pathlib.Path("firstmate-homes/ahr/projects/whatsapp-mcp/whatsapp-bridge")
PAIR_WINDOW_SECONDS = 160
CODE_WAIT_TIMEOUT_SECONDS = 30.0
BRIDGE_WAIT_TIMEOUT_SECONDS = 240.0
LAUNCHD_STOP_TIMEOUT_SECONDS = 10.0

TOKEN_NAME = ".bridge-token"
AUTH_PLISTS = (
    "Library/LaunchAgents/com.whatsapp-bridge-claude.plist",
    "Library/LaunchAgents/com.whatsapp-bridge.plist",
)
AUTH_FALLBACK_STORES = {
    8788: pathlib.Path(".local/share/whatsapp-bridge-claude/store"),
    47787: pathlib.Path("firstmate-homes/ahr/projects/whatsapp-mcp/whatsapp-bridge/store"),
}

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


def _plist_bridge_dir_and_port(path: pathlib.Path) -> tuple[str | None, int | None]:
    data = load_plist(path)
    if not data:
        return None, None
    env = data.get("EnvironmentVariables") or {}
    try:
        port = int(env.get("WHATSAPP_BRIDGE_PORT"))
    except (TypeError, ValueError):
        port = None
    workdir = data.get("WorkingDirectory")
    if not workdir:
        program = data.get("Program")
        if not program:
            prog_args = data.get("ProgramArguments") or []
            if prog_args:
                program = prog_args[0]
        if program:
            workdir = str(pathlib.Path(program).parent)
    return workdir, port


def _url_port(url: str) -> int:
    parsed = urllib.parse.urlparse(url)
    if parsed.port:
        return parsed.port
    return 443 if parsed.scheme == "https" else 80


def _token_candidates(home: pathlib.Path, port: int) -> list[pathlib.Path]:
    candidates: list[pathlib.Path] = []
    for rel in AUTH_PLISTS:
        workdir, named_port = _plist_bridge_dir_and_port(home / rel)
        if named_port == port and workdir:
            candidates.append(pathlib.Path(workdir) / "store" / TOKEN_NAME)
    fallback = AUTH_FALLBACK_STORES.get(port)
    if fallback is not None:
        candidates.append(home / fallback / TOKEN_NAME)
    return candidates


def resolve_bridge_token(url: str, home: pathlib.Path) -> str | None:
    """Resolve the agent bridge bearer token using wa_bridge_auth.py's scheme."""
    env_token = (os.environ.get("WHATSAPP_BRIDGE_TOKEN") or "").strip()
    if env_token:
        return env_token

    token_path: pathlib.Path | None = None
    store_override = (os.environ.get("WHATSAPP_BRIDGE_STORE_DIR") or "").strip()
    if store_override:
        candidate = pathlib.Path(store_override) / TOKEN_NAME
        if candidate.is_file():
            token_path = candidate
    else:
        for candidate in _token_candidates(home, _url_port(url)):
            if candidate.is_file():
                token_path = candidate
                break

    if token_path is None:
        return None
    try:
        text = token_path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RunnerError(f"bridge token file {token_path} is unreadable ({type(exc).__name__})") from exc
    if not text:
        raise RunnerError(f"bridge token file {token_path} is empty")
    return text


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


def _launchd_target(label: str) -> str:
    return f"gui/{os.getuid()}/{label}"


def _launchd_loaded(target: str) -> bool:
    res = subprocess.run(
        ["launchctl", "print", target],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return res.returncode == 0


def stop_launchd_service(label: str) -> None:
    target = _launchd_target(label)
    if not _launchd_loaded(target):
        return
    subprocess.run(
        ["launchctl", "bootout", target],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    deadline = time.monotonic() + LAUNCHD_STOP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if not _launchd_loaded(target):
            return
        time.sleep(0.1)
    raise RunnerError(f"timed out waiting for {label} to stop")


def restart_launchd_service(label: str, plist_path: pathlib.Path) -> None:
    domain = f"gui/{os.getuid()}"
    target = f"{domain}/{label}"
    if not _launchd_loaded(target):
        boot = subprocess.run(
            ["launchctl", "bootstrap", domain, str(plist_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        if boot.returncode != 0 and not _launchd_loaded(target):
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


def read_code_from_fd(read_fd: int, timeout: float) -> str:
    """Read a single newline-terminated pairing code from a pipe FD."""
    buf = bytearray()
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
            break
        buf.extend(chunk)
        if b"\n" in buf or len(buf) >= 128:
            break
    line = buf.split(b"\n", 1)[0].decode("utf-8", errors="strict").strip()
    if not line:
        raise RunnerError("bridge exited without providing a pairing code")
    if any(ord(ch) < 0x20 for ch in line):
        raise RunnerError("bridge returned a malformed pairing code")
    return line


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


def send_code_via_agent_bridge(agent_url: str, token: str | None, recipient_jid: str, message: str) -> None:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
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
        default=os.environ.get("SIGNAL_WA_BRIDGE_URL", DEFAULT_AGENT_URL),
        help=f"Agent bridge base URL for delivering the code (default: {DEFAULT_AGENT_URL})",
    )
    return parser.parse_args(argv)


def resolve_paths(
    args: argparse.Namespace, home: pathlib.Path
) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, dict]:
    env_file = pathlib.Path(args.env_file).expanduser() if args.env_file else home / DEFAULT_ENV_FILE
    plist_path = (
        pathlib.Path(args.launchd_plist).expanduser()
        if args.launchd_plist
        else home / "Library" / "LaunchAgents" / f"{args.launchd_label}.plist"
    )
    plist_data = load_plist(plist_path)

    plist_program = plist_data.get("Program")
    if not plist_program:
        prog_args = plist_data.get("ProgramArguments") or []
        if prog_args:
            plist_program = prog_args[0]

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
    return env_file, plist_path, bridge_dir, bridge_bin, messages_db, plist_data


def run(argv: list[str]) -> int:
    args = parse_args(argv)
    home = pathlib.Path.home()

    secrets: list[str] = []
    recipient_jid = ""
    phone_digits = ""
    token: str | None = None
    code = ""

    def fail(msg: str) -> int:
        safe = sanitize_text(msg, tuple(secrets))
        sys.stderr.write(f"pair-phone-link: {safe}\n")
        return 2

    try:
        (
            env_file,
            plist_path,
            bridge_dir,
            bridge_bin,
            messages_db,
            plist_data,
        ) = resolve_paths(args, home)

        recipient_jid, phone_digits = read_john_jid(env_file)
        secrets.extend([recipient_jid, phone_digits])

        token = resolve_bridge_token(args.agent_bridge_url, home)
        if token:
            secrets.append(token)

        if not plist_path.is_file():
            raise RunnerError(f"launchd plist not found: {plist_path}")
        if not bridge_dir.is_dir():
            raise RunnerError(f"bridge directory not found: {bridge_dir}")
        if not bridge_bin.is_file() or not os.access(bridge_bin, os.X_OK):
            raise RunnerError(f"bridge binary is not executable: {bridge_bin}")
        if not messages_db.is_file():
            raise RunnerError(f"messages database not found: {messages_db}")

        backup_messages_db(messages_db)

        stop_launchd_service(args.launchd_label)

        proc: subprocess.Popen[str] | None = None
        r_fd: int | None = None
        w_fd: int | None = None
        outcome: str | None = None
        rc = 2
        run_error: BaseException | None = None
        restart_error: BaseException | None = None

        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def on_sigterm(_signum: int, _frame) -> None:
            raise KeyboardInterrupt("terminated by SIGTERM")

        signal.signal(signal.SIGTERM, on_sigterm)
        try:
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
                code = read_code_from_fd(r_fd, CODE_WAIT_TIMEOUT_SECONDS)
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
            os.close(r_fd)
            r_fd = None

            message = format_code_message(code)
            send_code_via_agent_bridge(args.agent_bridge_url, token, recipient_jid, message)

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

        assert outcome in ("paired", "expired")
        sys.stdout.write(outcome + "\n")
        return rc
    except RunnerError as exc:
        return fail(str(exc))
    except Exception as exc:
        return fail(f"unexpected error: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:]))
