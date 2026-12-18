import asyncio
import json
import struct
from urllib.parse import parse_qs, urlparse
import websockets
from websockets.exceptions import ConnectionClosed

from auth import verify_token
from protocol import FrameBuffer, HEADER_FMT, make_message

WS_HOST = "127.0.0.1"
WS_PORT = 8765
TCP_HOST = "127.0.0.1"
TCP_PORT = 5000
HEARTBEAT_INTERVAL = 15.0


def pack_tcp_frame(message: dict) -> bytes:
    raw = json.dumps(message, separators=(",", ":")).encode("utf-8")
    return struct.pack(HEADER_FMT, len(raw)) + raw


def extract_token(websocket) -> str | None:
    # Supports both websockets >= 13 (websocket.request.path) and older versions
    raw_path = getattr(getattr(websocket, "request", None), "path", None) or getattr(
        websocket, "path", ""
    )
    query = parse_qs(urlparse(raw_path).query)
    tokens = query.get("token")
    return tokens[0].strip() if tokens else None


async def complete_tcp_handshake(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    frame_buf: FrameBuffer,
    username: str,
) -> tuple[bool, str]:
    while True:
        chunk = await asyncio.wait_for(reader.read(1024), timeout=10.0)
        if not chunk:
            return False, "TCP server closed connection during handshake"

        for msg in frame_buf.feed(chunk):
            mtype = msg["type"]
            if mtype == "auth_prompt":
                writer.write(pack_tcp_frame(make_message("auth", {"username": username})))
                await writer.drain()
            elif mtype == "auth_error":
                return False, msg["payload"].get("text", "TCP authentication rejected")
            elif mtype == "auth_ok":
                return True, ""


async def browser_to_tcp(websocket, writer: asyncio.StreamWriter):
    try:
        async for raw_msg in websocket:
            try:
                data = json.loads(raw_msg)
            except json.JSONDecodeError:
                await websocket.send(json.dumps({"type": "error", "text": "Invalid JSON"}))
                continue

            if data.get("type") == "chat":
                text = (data.get("text") or "").strip()
                if not text:
                    continue
                frame = make_message("chat", {"text": text})
                writer.write(pack_tcp_frame(frame))
                await writer.drain()
                if text.lower() == "quit":
                    break
    except ConnectionClosed:
        pass


async def tcp_to_browser(
    websocket, reader: asyncio.StreamReader, frame_buf: FrameBuffer
):
    try:
        while True:
            chunk = await reader.read(1024)
            if not chunk:
                await websocket.send(
                    json.dumps({"type": "system", "text": "TCP server disconnected."})
                )
                break

            for msg in frame_buf.feed(chunk):
                mtype = msg["type"]
                if mtype in ("pong", "ack"):
                    continue
                if mtype == "text":
                    await websocket.send(
                        json.dumps({"type": "text", "text": msg["payload"].get("text", "")})
                    )
    except (ConnectionClosed, asyncio.CancelledError, OSError):
        pass


async def keepalive_loop(writer: asyncio.StreamWriter):
    try:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            writer.write(pack_tcp_frame(make_message("ping")))
            await writer.drain()
    except (asyncio.CancelledError, OSError):
        pass


async def handle_ws_client(websocket):
    token = extract_token(websocket)
    claims = verify_token(token) if token else None
    if not claims:
        await websocket.send(json.dumps({"type": "error", "text": "Unauthorized token"}))
        await websocket.close(code=4001, reason="Unauthorized")
        return

    username = claims["username"]
    try:
        reader, writer = await asyncio.open_connection(TCP_HOST, TCP_PORT)
    except OSError:
        await websocket.send(
            json.dumps({"type": "error", "text": "TCP chat server is offline"})
        )
        await websocket.close(code=1011, reason="Upstream unavailable")
        return

    frame_buf = FrameBuffer()
    try:
        ok, err_text = await complete_tcp_handshake(reader, writer, frame_buf, username)
        if not ok:
            await websocket.send(json.dumps({"type": "error", "text": err_text}))
            await websocket.close(code=4002, reason=err_text)
            return

        print(f"[GATEWAY] '{username}' bridged to TCP server")
        await websocket.send(
            json.dumps({"type": "connected", "username": username})
        )

        tasks = [
            asyncio.create_task(browser_to_tcp(websocket, writer)),
            asyncio.create_task(tcp_to_browser(websocket, reader, frame_buf)),
            asyncio.create_task(keepalive_loop(writer)),
        ]
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
    finally:
        try:
            writer.write(pack_tcp_frame(make_message("chat", {"text": "quit"})))
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except OSError:
            pass
        print(f"[GATEWAY] '{username}' disconnected")


async def main():
    print(f"[GATEWAY] WebSocket gateway listening on ws://{WS_HOST}:{WS_PORT} -> TCP {TCP_HOST}:{TCP_PORT}")
    async with websockets.serve(handle_ws_client, WS_HOST, WS_PORT):
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[GATEWAY] Stopped.")