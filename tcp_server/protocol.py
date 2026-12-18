import json
import struct
import time
import uuid

HEADER_FMT = "!I"
HEADER_LEN = struct.calcsize(HEADER_FMT)
MAX_FRAME_SIZE = 65536

VALID_TYPES = {
    "auth_prompt",
    "auth",
    "auth_error",
    "auth_ok",
    "chat",
    "text",
    "ack",
    "ping",
    "pong",
}


def make_message(msg_type: str, payload: dict | None = None, msg_id: str | None = None) -> dict:
    return {
        "type": msg_type,
        "id": msg_id or uuid.uuid4().hex[:12],
        "ts": int(time.time()),
        "payload": payload if payload is not None else {},
    }


def send_frame(conn, message: dict):
    raw = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(raw) > MAX_FRAME_SIZE:
        raise ValueError("Outgoing frame exceeds max size")
    conn.sendall(struct.pack(HEADER_FMT, len(raw)) + raw)


class FrameBuffer:
    def __init__(self):
        self.buf = bytearray()

    def feed(self, chunk: bytes) -> list[dict]:
        self.buf.extend(chunk)
        messages = []

        while len(self.buf) >= HEADER_LEN:
            (body_len,) = struct.unpack(HEADER_FMT, self.buf[:HEADER_LEN])
            if body_len > MAX_FRAME_SIZE:
                raise ValueError(f"Frame too large: {body_len}")

            total_len = HEADER_LEN + body_len
            if len(self.buf) < total_len:
                break

            raw_body = bytes(self.buf[HEADER_LEN:total_len])
            del self.buf[:total_len]
            messages.append(self._validate(raw_body))

        return messages

    def _validate(self, raw_body: bytes) -> dict:
        try:
            msg = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as err:
            raise ValueError("Invalid JSON") from err

        if not isinstance(msg, dict):
            raise ValueError("Payload must be a JSON object")
        if msg.get("type") not in VALID_TYPES:
            raise ValueError(f"Invalid message type: {msg.get('type')}")
        if not isinstance(msg.get("id"), str) or not msg["id"]:
            raise ValueError("Missing message id")
        if not isinstance(msg.get("payload"), dict):
            raise ValueError("Payload must be a dictionary")

        return msg