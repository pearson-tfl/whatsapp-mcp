"""Per-chat helper: required chat id, optional query, hard caps, no dump."""

import json
import sqlite3

import pytest

import read_chat
import whatsapp

SECRET_BODY = "UNIQUE_HELPER_TOKEN_OTHER_CHAT"


def _make_messages_db(path):
    conn = sqlite3.connect(path)
    cursor = conn.cursor()
    cursor.executescript(
        """
        CREATE TABLE chats (
            jid TEXT PRIMARY KEY,
            name TEXT,
            last_message_time TIMESTAMP
        );
        CREATE TABLE messages (
            id TEXT,
            chat_jid TEXT,
            sender TEXT,
            content TEXT,
            timestamp TIMESTAMP,
            is_from_me BOOLEAN,
            media_type TEXT,
            filename TEXT,
            quoted_message_id TEXT,
            PRIMARY KEY (id, chat_jid)
        );
        """
    )
    cursor.execute(
        "INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
        ("chat-a@s.whatsapp.net", "Chat A", "2024-01-15 10:30:00+00:00"),
    )
    cursor.execute(
        "INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
        ("chat-b@s.whatsapp.net", "Chat B", "2024-01-15 11:00:00+00:00"),
    )
    rows = []
    for i in range(60):
        rows.append(
            (
                f"a-{i}",
                "chat-a@s.whatsapp.net",
                "chat-a",
                f"payload-{i:04d}-" + ("x" * 80),
                f"2024-01-15 10:00:{i:02d}+00:00",
                0,
                None,
            )
        )
    rows.append(
        (
            "b-1",
            "chat-b@s.whatsapp.net",
            "chat-b",
            SECRET_BODY,
            "2024-01-15 11:00:00+00:00",
            0,
            None,
        )
    )
    cursor.executemany(
        """INSERT INTO messages
           (id, chat_jid, sender, content, timestamp, is_from_me, quoted_message_id)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        rows,
    )
    conn.commit()
    conn.close()


@pytest.fixture
def messages_db(tmp_path, monkeypatch):
    db_path = tmp_path / "messages.db"
    _make_messages_db(str(db_path))
    monkeypatch.setattr(whatsapp, "MESSAGES_DB_PATH", str(db_path))
    return db_path


def test_helper_query_without_chat_jid_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        read_chat.read_chat(chat_jid=None, query="payload")
    err = str(excinfo.value)
    assert "chat_jid" in err
    assert SECRET_BODY not in err
    assert "payload" not in err


def test_helper_per_chat_query_returns_only_that_chat(messages_db):
    messages, meta = read_chat.read_chat(
        chat_jid="chat-a@s.whatsapp.net",
        query="payload",
    )
    assert meta["row_count"] == len(messages)
    assert len(messages) == read_chat.HARD_ROW_CAP
    assert all(m["chat_jid"] == "chat-a@s.whatsapp.net" for m in messages)
    assert all(SECRET_BODY not in (m.get("content") or "") for m in messages)


def test_helper_respects_row_cap(messages_db):
    messages, meta = read_chat.read_chat(
        chat_jid="chat-a@s.whatsapp.net",
        limit=3,
    )
    assert len(messages) == 3
    assert meta["row_count"] == 3
    assert meta["row_cap"] == read_chat.HARD_ROW_CAP


def test_helper_clamps_limit_to_hard_row_cap(messages_db):
    messages, meta = read_chat.read_chat(
        chat_jid="chat-a@s.whatsapp.net",
        limit=10_000,
    )
    assert len(messages) == read_chat.HARD_ROW_CAP
    assert meta["row_cap"] == read_chat.HARD_ROW_CAP


def test_helper_respects_byte_cap(messages_db):
    messages, meta = read_chat.read_chat(
        chat_jid="chat-a@s.whatsapp.net",
        max_bytes=600,
    )
    _meta, encoded = read_chat._encode_stdout(messages)
    assert 0 < len(messages)
    assert len(encoded) <= 600
    assert meta["byte_count"] == len(encoded)
    assert meta["byte_cap"] == read_chat.HARD_BYTE_CAP
    assert len(messages) < read_chat.HARD_ROW_CAP


def test_helper_keeps_query_noise_off_stdout(messages_db, monkeypatch, capsys):
    def boom(**_kwargs):
        print("Database error: synthetic")
        return []

    monkeypatch.setattr(whatsapp, "list_messages", boom)
    empty_size = len(read_chat._encode_stdout([], 0, read_chat.HARD_ROW_CAP)[1])
    messages, meta = read_chat.read_chat(chat_jid="chat-a@s.whatsapp.net", max_bytes=empty_size)
    captured = capsys.readouterr()
    assert messages == []
    assert "synthetic" not in captured.out
    assert "synthetic" in captured.err
    _meta, encoded = read_chat._encode_stdout(messages)
    assert len(encoded) <= empty_size
    assert meta["byte_count"] == len(encoded)


def test_helper_rejects_max_bytes_below_empty_envelope(messages_db):
    with pytest.raises(ValueError) as excinfo:
        read_chat.read_chat(chat_jid="chat-a@s.whatsapp.net", max_bytes=1)
    assert "max_bytes" in str(excinfo.value)
    assert SECRET_BODY not in str(excinfo.value)


def test_helper_has_no_dump_path():
    parser = read_chat.build_parser()
    option_strings = {opt for action in parser._actions for opt in action.option_strings}
    assert "--dump" not in option_strings
    assert "--all" not in option_strings
    dests = {action.dest for action in parser._actions}
    assert "dump" not in dests
    assert parser.get_default("chat_jid") in (None, "")


def test_helper_main_without_chat_jid_exits_nonzero_without_bodies(messages_db, capsys):
    with pytest.raises(SystemExit) as excinfo:
        read_chat.main(["--query", "payload"])
    assert excinfo.value.code != 0
    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert SECRET_BODY not in combined
    assert "payload" not in combined


def test_helper_walks_one_chat_back_to_its_first_message_without_gaps(messages_db, capsys):
    # A byte cap that cuts every page short must not skip the cut rows.
    ids, offset = [], 0
    for _ in range(60):
        read_chat.main(["--chat-jid", "chat-a@s.whatsapp.net", "--offset", str(offset), "--max-bytes", "2000"])
        payload = json.loads(capsys.readouterr().out)
        if not payload["messages"]:
            break
        assert 0 < len(payload["messages"]) < read_chat.HARD_ROW_CAP
        ids += [m["id"] for m in payload["messages"]]
        offset = payload["meta"]["next_offset"]
    assert ids == [f"a-{i}" for i in range(59, -1, -1)]


def test_helper_walks_past_a_message_larger_than_the_byte_cap(messages_db, capsys):
    conn = sqlite3.connect(messages_db)
    conn.execute(
        "INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me) VALUES (?, ?, ?, ?, ?, ?)",
        ("a-big", "chat-a@s.whatsapp.net", "chat-a", "y" * 40_000, "2024-01-15 10:00:30.500+00:00", 0),
    )
    conn.commit()
    conn.close()
    ids, skipped, offset = [], 0, 0
    for _ in range(10):
        read_chat.main(["--chat-jid", "chat-a@s.whatsapp.net", "--offset", str(offset)])
        payload = json.loads(capsys.readouterr().out)
        ids += [m["id"] for m in payload["messages"]]
        skipped += payload["meta"]["skipped_oversized"]
        if payload["meta"]["next_offset"] == offset:
            break
        offset = payload["meta"]["next_offset"]
    assert ids == [f"a-{i}" for i in range(59, -1, -1)]
    assert skipped == 1


def test_helper_main_rejects_negative_offset_without_output(messages_db, capsys):
    with pytest.raises(SystemExit) as excinfo:
        read_chat.main(["--chat-jid", "chat-a@s.whatsapp.net", "--offset", "-1"])
    captured = capsys.readouterr()
    assert excinfo.value.code == 2
    assert captured.out == ""


def test_helper_stays_within_every_accepted_byte_cap_and_still_advances(messages_db, capsys):
    accepted = 0
    for cap in range(100, 400):
        try:
            read_chat.main(["--chat-jid", "chat-a@s.whatsapp.net", "--max-bytes", str(cap)])
        except SystemExit:
            capsys.readouterr()
            continue
        out = capsys.readouterr().out
        accepted += 1
        assert len(out.encode("utf-8")) <= cap
        assert json.loads(out)["meta"]["next_offset"] > 0
    assert accepted > 0
