"""Send tools pass the bridge's send gate through: request_approval posts to
the /ask twin of the endpoint, and decision_code rides on the real send."""

import whatsapp


class DummyResponse:
    def __init__(self, payload):
        self.status_code = 200
        self._payload = payload
        self.text = ""

    def json(self):
        return self._payload


def _capture(monkeypatch, payload):
    calls = []

    def fake_post(url, json, headers=None):
        calls.append({"url": url, "json": json})
        return DummyResponse(payload)

    monkeypatch.setattr(whatsapp.requests, "post", fake_post)
    return calls


def test_send_message_request_approval_asks_and_returns_the_code(monkeypatch):
    calls = _capture(monkeypatch, {"success": True, "code": "RVAW", "message": "Sent John the draft with code RVAW."})
    success, message = whatsapp.send_message("15551234567@s.whatsapp.net", "See you at 3", request_approval=True)
    assert success is True
    assert "RVAW" in message
    assert calls[0]["url"].endswith("/send/ask")
    assert "decision_code" not in calls[0]["json"]


def test_send_message_carries_the_decision_code(monkeypatch):
    calls = _capture(monkeypatch, {"success": True, "message": "sent"})
    whatsapp.send_message("15551234567@s.whatsapp.net", "See you at 3", decision_code="RVAW")
    assert calls[0]["url"].endswith("/send")
    assert calls[0]["json"]["decision_code"] == "RVAW"


def test_send_file_and_audio_carry_the_gate(monkeypatch, tmp_path):
    media = tmp_path / "note.ogg"
    media.write_bytes(b"OggS")
    calls = _capture(monkeypatch, {"success": True, "message": "ok"})
    whatsapp.send_file("15551234567@s.whatsapp.net", str(media), "hi", request_approval=True)
    whatsapp.send_audio_message("15551234567@s.whatsapp.net", str(media), decision_code="RVAW")
    assert calls[0]["url"].endswith("/send/ask")
    assert calls[1]["url"].endswith("/send")
    assert calls[1]["json"]["decision_code"] == "RVAW"


def test_send_reaction_request_approval_returns_the_code(monkeypatch):
    calls = _capture(monkeypatch, {"ok": True, "code": "RVAW", "message": "Sent John the reaction with code RVAW."})
    success, message = whatsapp.send_reaction("15551234567@s.whatsapp.net", "3AAB", "👍", request_approval=True)
    assert success is True
    assert "RVAW" in message
    assert calls[0]["url"].endswith("/react/ask")
    whatsapp.send_reaction("15551234567@s.whatsapp.net", "3AAB", "👍", decision_code="RVAW")
    assert calls[1]["url"].endswith("/react")
    assert calls[1]["json"]["decision_code"] == "RVAW"
