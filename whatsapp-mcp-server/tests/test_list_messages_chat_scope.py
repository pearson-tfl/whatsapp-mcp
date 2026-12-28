"""list_messages must be scoped to one chat before it returns bodies."""

import sqlite3

import pytest

import main
import whatsapp

SECRET_BODY = "UNIQUE_SCOPE_TOKEN_OTHER_CHAT"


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
            url TEXT,
            media_key BLOB,
            file_sha256 BLOB,
            file_enc_sha256 BLOB,
            file_length INTEGER,
            PRIMARY KEY (id, chat_jid),
            FOREIGN KEY (chat_jid) REFERENCES chats(jid)
        );
        """
    )
    cursor.executemany(
        "INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
        [
            ("chat-a@s.whatsapp.net", "Chat A", "2024-01-15 10:30:00+00:00"),
            ("chat-b@s.whatsapp.net", "Chat B", "2024-01-15 11:00:00+00:00"),
        ],
    )
    cursor.executemany(
        """INSERT INTO messages
           (id, chat_jid, sender, content, timestamp, is_from_me, quoted_message_id)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        [
            (
                "msg-a",
                "chat-a@s.whatsapp.net",
                "chat-a",
                "alpha needle in chat a",
                "2024-01-15 10:30:00+00:00",
                0,
                None,
            ),
            (
                "msg-b",
                "chat-b@s.whatsapp.net",
                "chat-b",
                SECRET_BODY,
                "2024-01-15 11:00:00+00:00",
                0,
                None,
            ),
        ],
    )
    conn.commit()
    conn.close()


@pytest.fixture
def messages_db(tmp_path, monkeypatch):
    db_path = tmp_path / "messages.db"
    _make_messages_db(str(db_path))
    monkeypatch.setattr(whatsapp, "MESSAGES_DB_PATH", str(db_path))
    return db_path


def test_list_messages_query_without_chat_jid_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        whatsapp.list_messages(query="needle")
    err = str(excinfo.value)
    assert "chat_jid" in err
    assert SECRET_BODY not in err
    assert "needle" not in err
    assert "alpha" not in err


def test_list_messages_without_chat_jid_refuses_even_without_query(messages_db):
    with pytest.raises(ValueError) as excinfo:
        whatsapp.list_messages(limit=10)
    assert SECRET_BODY not in str(excinfo.value)


def test_main_list_messages_query_without_chat_jid_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        main.list_messages(query="needle")
    err = str(excinfo.value)
    assert "chat_jid" in err
    assert SECRET_BODY not in err


def test_list_messages_per_chat_query_returns_only_that_chat(messages_db):
    messages = whatsapp.list_messages(
        chat_jid="chat-a@s.whatsapp.net",
        query="needle",
        include_context=False,
    )
    assert len(messages) == 1
    assert messages[0]["chat_jid"] == "chat-a@s.whatsapp.net"
    assert all(m["chat_jid"] == "chat-a@s.whatsapp.net" for m in messages)
    assert all(SECRET_BODY not in (m.get("content") or "") for m in messages)


def test_get_message_context_without_chat_jid_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        whatsapp.get_message_context("msg-b")
    assert SECRET_BODY not in str(excinfo.value)


def test_get_last_interaction_without_chat_jid_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        whatsapp.get_last_interaction("")
    assert SECRET_BODY not in str(excinfo.value)


def test_get_contact_chats_omits_last_message_bodies(messages_db):
    chats = whatsapp.get_contact_chats("chat-a@s.whatsapp.net")
    assert chats
    assert all(chat.get("last_message") is None for chat in chats)
    assert all(SECRET_BODY not in str(chat.get("last_message") or "") for chat in chats)


def test_get_direct_chat_by_contact_empty_refuses_without_bodies(messages_db):
    with pytest.raises(ValueError) as excinfo:
        whatsapp.get_direct_chat_by_contact("")
    assert SECRET_BODY not in str(excinfo.value)


def test_get_last_interaction_stays_in_one_chat(messages_db):
    conn = sqlite3.connect(messages_db)
    conn.execute(
        """INSERT INTO messages
           (id, chat_jid, sender, content, timestamp, is_from_me, quoted_message_id)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (
            "msg-b-from-a",
            "chat-b@s.whatsapp.net",
            "chat-a@s.whatsapp.net",
            SECRET_BODY,
            "2024-01-15 12:00:00+00:00",
            0,
            None,
        ),
    )
    conn.commit()
    conn.close()

    result = whatsapp.get_last_interaction("chat-a@s.whatsapp.net")
    assert result is not None
    assert result["chat_jid"] == "chat-a@s.whatsapp.net"
    assert SECRET_BODY not in (result.get("content") or "")
