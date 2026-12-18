import os
import socket
import sys
import threading
import time
from protocol import FrameBuffer, make_message, send_frame

HOST = "127.0.0.1"
PORT = 5000

HEARTBEAT_INTERVAL = 15.0
SERVER_TIMEOUT = 45.0
ACK_RETRY_DELAY = 3.0

send_lock = threading.Lock()
frame_buf = FrameBuffer()
last_seen = time.time()

pending_acks = {}
ack_lock = threading.Lock()


def safe_send(sock, frame: dict):
    with send_lock:
        send_frame(sock, frame)


def complete_registration(sock) -> str:
    global last_seen
    username = ""

    while True:
        chunk = sock.recv(1024)
        if not chunk:
            print("Disconnected during registration.")
            sys.exit(0)

        for msg in frame_buf.feed(chunk):
            mtype = msg["type"]
            if mtype == "auth_prompt":
                username = input("Choose a username: ")
                safe_send(sock, make_message("auth", {"username": username}))
            elif mtype == "auth_error":
                print(f"[ERROR] {msg['payload'].get('text')}")
                username = input("Choose a username: ")
                safe_send(sock, make_message("auth", {"username": username}))
            elif mtype == "auth_ok":
                print(f"Connected as {username}! Type /help for commands or 'quit' to exit.\n")
                last_seen = time.time()
                return username


def receive_messages(sock):
    global last_seen
    while True:
        try:
            chunk = sock.recv(1024)
            if not chunk:
                print("\n[DISCONNECTED] Server closed the connection.")
                os._exit(0)

            last_seen = time.time()

            for msg in frame_buf.feed(chunk):
                mtype = msg["type"]

                if mtype == "pong":
                    continue
                if mtype == "ack":
                    ack_id = msg["payload"].get("ack_id")
                    with ack_lock:
                        pending_acks.pop(ack_id, None)
                elif mtype == "text":
                    text = msg["payload"].get("text", "")
                    print(f"\r{text}\nYou: ", end="", flush=True)

        except (OSError, ValueError):
            print("\n[DISCONNECTED] Lost connection to the server.")
            os._exit(0)


def reliability_loop(sock):
    last_ping = time.time()

    while True:
        time.sleep(1.0)
        now = time.time()

        if now - last_seen > SERVER_TIMEOUT:
            print("\n[TIMEOUT] Server stopped responding. Disconnecting.")
            os._exit(1)

        if now - last_ping >= HEARTBEAT_INTERVAL:
            try:
                safe_send(sock, make_message("ping"))
                last_ping = now
            except OSError:
                os._exit(1)

        with ack_lock:
            for entry in list(pending_acks.values()):
                if now - entry["last_sent"] >= ACK_RETRY_DELAY:
                    try:
                        safe_send(sock, entry["frame"])
                        entry["last_sent"] = now
                    except OSError:
                        pass


def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((HOST, PORT))
    except ConnectionRefusedError:
        print("Could not connect: Server is not running.")
        return

    complete_registration(sock)

    threading.Thread(target=receive_messages, args=(sock,), daemon=True).start()
    threading.Thread(target=reliability_loop, args=(sock,), daemon=True).start()

    try:
        while True:
            message = input("You: ")
            if not message.strip():
                continue

            frame = make_message("chat", {"text": message})

            if message.strip().lower() != "quit":
                with ack_lock:
                    pending_acks[frame["id"]] = {"frame": frame, "last_sent": time.time()}

            safe_send(sock, frame)

            if message.strip().lower() == "quit":
                break
    except (KeyboardInterrupt, EOFError):
        try:
            safe_send(sock, make_message("chat", {"text": "quit"}))
        except OSError:
            pass
    finally:
        sock.close()
        print("Disconnected from server.")


if __name__ == "__main__":
    main()