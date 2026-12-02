"""Send tools pass the bridge's send gate through: request_approval posts to
the /ask twin of the endpoint, and decision_code rides on the real send."""

import os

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


def test_gated_audio_converts_once_so_the_coded_send_matches_the_ask(monkeypatch, tmp_path):
    media = tmp_path / "note.mp3"
    media.write_bytes(b"ID3 %s" % str(tmp_path).encode())
    conversions = []

    def fake_convert(src, dst):
        conversions.append(dst)
        with open(dst, "wb") as f:
            f.write(b"OggS")

    monkeypatch.setattr(whatsapp.audio, "convert_to_opus_ogg", fake_convert)
    calls = _capture(monkeypatch, {"success": True, "message": "ok"})
    whatsapp.send_audio_message("15551234567@s.whatsapp.net", str(media), request_approval=True)
    whatsapp.send_audio_message("15551234567@s.whatsapp.net", str(media), decision_code="RVAW")
    assert len(conversions) == 1
    assert calls[0]["url"].endswith("/send/ask")
    assert calls[1]["url"].endswith("/send")
    assert calls[0]["json"]["media_path"] == calls[1]["json"]["media_path"]
    assert calls[0]["json"]["media_path"].endswith(".ogg")
    # Beside the source, so inside whichever media root the source is in.
    assert os.path.dirname(calls[0]["json"]["media_path"]) == str(tmp_path)


def test_tools_forward_the_gate_arguments(monkeypatch):
    import main

    seen = {}

    def record(name):
        def fake(*args):
            seen[name] = args
            return True, "ok"

        return fake

    monkeypatch.setattr(main, "whatsapp_send_message", record("message"))
    monkeypatch.setattr(main, "whatsapp_send_file", record("file"))
    monkeypatch.setattr(main, "whatsapp_audio_voice_message", record("audio"))
    monkeypatch.setattr(main, "whatsapp_send_reaction", record("reaction"))
    main.send_message("15551234567", "hi", decision_code="RVAW")
    main.send_file("15551234567", "/x.jpg", "cap", request_approval=True)
    main.send_audio_message("15551234567", "/x.ogg", decision_code="RVAW")
    main.send_reaction("15551234567", "3AAB", "👍", request_approval=True)
    assert seen["message"][-2:] == ("RVAW", False)
    assert seen["file"][-2:] == ("", True)
    assert seen["audio"][-2:] == ("RVAW", False)
    assert seen["reaction"][-2:] == ("", True)
