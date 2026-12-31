"""Verify Telegram QR generation against a running local Ekken instance."""
import json
import struct
import time
import urllib.request
import uuid

BASE = "http://localhost:11245/api/credentials/connectors"
SERVICE = "/service/telegram"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(BASE + path, body, {"Origin": BASE.split("/api")[0], "Content-Type": "application/json"})
    with opener.open(req, timeout=10) as response:
        if response.status == 202:
            return None
        if response.headers.get_content_type() == "image/png":
            return response.read()
        return json.load(response)


def check_qr():
    session = "conn_" + uuid.uuid4().hex
    started = time.monotonic()
    request(SERVICE + "/start", {"session_id": session})
    try:
        while time.monotonic() - started < 25:
            status = request(SERVICE + "/status?session=" + session)
            if status["status"] == "Failed":
                raise RuntimeError(status.get("error"))
            version = status.get("qr_version")
            if version:
                png = request(f"{SERVICE}/qr?session={session}&v={version}")
                if not png.startswith(b"\x89PNG\r\n\x1a\n") or struct.unpack(">II", png[16:24]) != (256, 256):
                    raise RuntimeError("Invalid QR image")
                print(f"Received a 256x256 PNG in {time.monotonic() - started:.1f}s")
                return
            time.sleep(1)
        raise RuntimeError("No QR version received")
    finally:
        request("/on_cancel", {"provider": "telegram", "session_id": session})


if __name__ == "__main__":
    check_qr()
