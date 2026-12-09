"""Read WhatsApp message bodies from one chat, with hard row and byte caps."""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import sys
from typing import Any

import whatsapp

HARD_ROW_CAP = 50
HARD_BYTE_CAP = 32768


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Read WhatsApp messages from one chat. "
            f"Hard caps: {HARD_ROW_CAP} rows, {HARD_BYTE_CAP} stdout JSON bytes "
            "(including the trailing newline). "
            "Requires --chat-jid; optional --query filters within that chat; "
            "--offset N reads further back; pass each reply's meta.next_offset."
        )
    )
    parser.add_argument(
        "--chat-jid",
        dest="chat_jid",
        default=None,
        help="Chat JID to read (required)",
    )
    parser.add_argument(
        "--query",
        default=None,
        help="Optional content filter within that chat",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=HARD_ROW_CAP,
        help=f"Max rows (default and hard cap {HARD_ROW_CAP})",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="Messages to skip, newest first (default 0); pass the previous meta.next_offset",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=HARD_BYTE_CAP,
        help=f"Max stdout JSON bytes including newline (default and hard cap {HARD_BYTE_CAP})",
    )
    return parser


def _clamp(value: int, cap: int) -> int:
    if value < 1:
        return 1
    return min(value, cap)


def _encode_stdout(messages: list[dict[str, Any]], offset: int = 0, skipped: int = 0) -> tuple[dict[str, int], bytes]:
    byte_count = 0
    meta = {
        "row_count": len(messages),
        "byte_count": 0,
        "row_cap": HARD_ROW_CAP,
        "byte_cap": HARD_BYTE_CAP,
    }
    encoded = b""
    for _ in range(4):
        meta = {
            "row_count": len(messages),
            "byte_count": byte_count,
            "row_cap": HARD_ROW_CAP,
            "byte_cap": HARD_BYTE_CAP,
            "next_offset": offset + len(messages) + skipped,
            "skipped_oversized": skipped,
        }
        encoded = json.dumps({"meta": meta, "messages": messages}, ensure_ascii=False).encode("utf-8") + b"\n"
        if len(encoded) == byte_count:
            return meta, encoded
        byte_count = len(encoded)
    meta["byte_count"] = len(encoded)
    encoded = json.dumps({"meta": meta, "messages": messages}, ensure_ascii=False).encode("utf-8") + b"\n"
    meta["byte_count"] = len(encoded)
    encoded = json.dumps({"meta": meta, "messages": messages}, ensure_ascii=False).encode("utf-8") + b"\n"
    return meta, encoded


def read_chat(
    chat_jid: str | None,
    query: str | None = None,
    limit: int = HARD_ROW_CAP,
    max_bytes: int = HARD_BYTE_CAP,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    scoped = whatsapp.require_chat_jid(chat_jid)
    row_limit = _clamp(limit, HARD_ROW_CAP)
    byte_limit = _clamp(max_bytes, HARD_BYTE_CAP)
    if offset < 0:
        raise ValueError("offset must be 0 or more")
    # Room for the largest header: every row skipped as oversized.
    _, empty_encoded = _encode_stdout([], offset, row_limit)
    if byte_limit < len(empty_encoded):
        raise ValueError("max_bytes is below the empty result size")
    captured = io.StringIO()
    with contextlib.redirect_stdout(captured):
        messages = whatsapp.list_messages(
            chat_jid=scoped,
            query=query,
            limit=row_limit,
            offset=offset,
            include_context=False,
        )
    noise = captured.getvalue()
    if noise:
        print(noise, file=sys.stderr, end="")
    capped: list[dict[str, Any]] = []
    skipped = 0
    meta, _encoded = _encode_stdout(capped, offset)
    for message in messages:
        candidate = [*capped, message]
        candidate_meta, candidate_encoded = _encode_stdout(candidate, offset, skipped)
        if len(candidate_encoded) > byte_limit:
            if capped:
                break
            # A message too big for any page is skipped and counted, so the walk never stalls.
            skipped += 1
            meta, _encoded = _encode_stdout(capped, offset, skipped)
            continue
        capped = candidate
        meta = candidate_meta
    return capped, meta


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        messages, meta = read_chat(
            chat_jid=args.chat_jid,
            query=args.query,
            limit=args.limit,
            max_bytes=args.max_bytes,
            offset=args.offset,
        )
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(2) from exc
    _, encoded = _encode_stdout(messages, args.offset, meta["skipped_oversized"])
    sys.stdout.buffer.write(encoded)


if __name__ == "__main__":
    main()
