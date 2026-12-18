from datetime import datetime
import socket
import threading
import uuid
from db import ChatDatabase
from protocol import FrameBuffer, make_message, send_frame

HOST = "127.0.0.1"
PORT = 5000
CONNECTION_TIMEOUT = 45.0
MAX_AUTH_ATTEMPTS = 5
HISTORY_LIMIT = 20

active_clients = {}
clients_lock = threading.Lock()
db = ChatDatabase()


def safe_send(conn, send_lock, msg_type, payload=None, msg_id=None):
    frame = make_message(msg_type, payload, msg_id)
    with send_lock:
        send_frame(conn, frame)


def format_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M")


def send_room_history(room: str, conn, send_lock):
    rows = db.get_room_history(room, limit=HISTORY_LIMIT)
    if not rows:
        return

    lines = [f"--- Last {len(rows)} message(s) in #{room} ---"]
    for row in rows:
        stamp = format_ts(row["sent_at"])
        lines.append(f"[{stamp}] [#{room}] [{row['sender']}]: {row['body']}")
    lines.append("-----------------------------------")
    safe_send(conn, send_lock, "text", {"text": "\n".join(lines)})


def broadcast_to_room(room, text, sender_conn=None):
    with clients_lock:
        targets = [
            (info["conn"], info["lock"])
            for info in active_clients.values()
            if info["room"] == room and info["conn"] != sender_conn
        ]

    for conn, lock in targets:
        try:
            safe_send(conn, lock, "text", {"text": text})
        except OSError:
            pass


def send_help(username, conn, send_lock, arg):
    help_text = (
        "[SERVER] Available commands:\n"
        "  /join <room>      - Switch to a chat room\n"
        "  /history          - Reload recent messages in current room\n"
        "  /dmhistory <user> - View past DMs with a user\n"
        "  /users            - List online users and their rooms\n"
        "  /rooms            - List active rooms and user counts\n"
        "  @<user> <msg>     - Send a private direct message\n"
        "  /help             - Show this help menu\n"
        "  quit              - Disconnect from the server"
    )
    safe_send(conn, send_lock, "text", {"text": help_text})


def send_online_users(username, conn, send_lock, arg):
    with clients_lock:
        if not active_clients:
            safe_send(conn, send_lock, "text", {"text": "[SERVER] No users online."})
            return
        user_list = [f"{user} (#{info['room']})" for user, info in active_clients.items()]

    safe_send(conn, send_lock, "text", {"text": f"[SERVER] Online ({len(user_list)}): {', '.join(user_list)}"})


def send_active_rooms(username, conn, send_lock, arg):
    room_counts = {}
    with clients_lock:
        for info in active_clients.values():
            room = info["room"]
            room_counts[room] = room_counts.get(room, 0) + 1

    summary = ", ".join(f"#{room} ({count})" for room, count in room_counts.items())
    safe_send(conn, send_lock, "text", {"text": f"[SERVER] Active rooms: {summary}"})


def reload_room_history(username, conn, send_lock, arg):
    with clients_lock:
        if username not in active_clients:
            return
        room = active_clients[username]["room"]

    rows = db.get_room_history(room, limit=HISTORY_LIMIT)
    if not rows:
        safe_send(conn, send_lock, "text", {"text": f"[SERVER] No saved history for #{room}."})
        return
    send_room_history(room, conn, send_lock)


def show_dm_history(username, conn, send_lock, target_user):
    target_user = target_user.strip().lstrip("@")
    if not target_user:
        safe_send(conn, send_lock, "text", {"text": "[SERVER] Usage: /dmhistory <username>"})
        return

    rows = db.get_dm_history(username, target_user, limit=HISTORY_LIMIT)
    if not rows:
        safe_send(conn, send_lock, "text", {"text": f"[SERVER] No DM history with {target_user}."})
        return

    lines = [f"--- Last {len(rows)} DM(s) with {target_user} ---"]
    for row in rows:
        stamp = format_ts(row["sent_at"])
        lines.append(f"[{stamp}] [{row['sender']}]: {row['body']}")
    lines.append("-----------------------------------")
    safe_send(conn, send_lock, "text", {"text": "\n".join(lines)})


def switch_room(username, conn, send_lock, new_room):
    new_room = new_room.strip().lower().lstrip("#")
    if not new_room or " " in new_room:
        safe_send(conn, send_lock, "text", {"text": "[SERVER] Usage: /join <room_name> (no spaces)"})
        return

    with clients_lock:
        if username not in active_clients:
            return
        old_room = active_clients[username]["room"]
        if old_room == new_room:
            safe_send(conn, send_lock, "text", {"text": f"[SERVER] You are already in #{new_room}."})
            return
        active_clients[username]["room"] = new_room

    broadcast_to_room(old_room, f"[#{old_room}] {username} left the room.", conn)
    safe_send(conn, send_lock, "text", {"text": f"[SERVER] Joined #{new_room}."})
    send_room_history(new_room, conn, send_lock)
    broadcast_to_room(new_room, f"[#{new_room}] {username} joined the room!", conn)


def send_private_message(sender, sender_conn, sender_lock, raw_message, msg_id, msg_ts):
    parts = raw_message.split(" ", 1)
    if len(parts) < 2 or not parts[1].strip():
        safe_send(sender_conn, sender_lock, "text", {"text": "[SERVER] Usage: @username <message>"})
        return

    target_user = parts[0][1:]
    private_text = parts[1].strip()

    if target_user == sender:
        safe_send(sender_conn, sender_lock, "text", {"text": "[SERVER] You cannot DM yourself."})
        return

    with clients_lock:
        target_info = active_clients.get(target_user)

    if not target_info:
        safe_send(sender_conn, sender_lock, "text", {"text": f"[SERVER] User '{target_user}' is not online."})
        return

    db.queue_dm(msg_id, sender, target_user, private_text, sent_at=msg_ts)

    try:
        safe_send(target_info["conn"], target_info["lock"], "text", {"text": f"[PM from {sender}]: {private_text}"})
        safe_send(sender_conn, sender_lock, "text", {"text": f"[PM to {target_user}]: {private_text}"})
    except OSError:
        safe_send(sender_conn, sender_lock, "text", {"text": f"[SERVER] Failed to deliver to '{target_user}'."})


COMMANDS = {
    "/help": send_help,
    "/users": send_online_users,
    "/rooms": send_active_rooms,
    "/join": switch_room,
    "/history": reload_room_history,
    "/dmhistory": show_dm_history,
}


def route_message(username, conn, send_lock, message, msg_id, msg_ts):
    if message.lower() == "quit":
        safe_send(conn, send_lock, "text", {"text": "Goodbye!"})
        return False

    if message.startswith("/"):
        parts = message.split(" ", 1)
        cmd = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""
        handler = COMMANDS.get(cmd)
        if handler:
            handler(username, conn, send_lock, arg)
        else:
            safe_send(conn, send_lock, "text", {"text": f"[SERVER] Unknown command '{cmd}'. Type /help."})
        return True

    if message.startswith("@"):
        send_private_message(username, conn, send_lock, message, msg_id, msg_ts)
        return True

    with clients_lock:
        current_room = active_clients[username]["room"]

    db.queue_room_message(msg_id, current_room, username, message, sent_at=msg_ts)
    print(f"[#{current_room}] [{username}] {message}")
    broadcast_to_room(current_room, f"[#{current_room}] [{username}]: {message}", conn)
    return True


def register_username(conn, send_lock, frame_buf):
    try:
        safe_send(conn, send_lock, "auth_prompt", {"text": "Choose a username"})

        for _ in range(MAX_AUTH_ATTEMPTS):
            messages = []
            while not messages:
                chunk = conn.recv(1024)
                if not chunk:
                    return None
                messages = frame_buf.feed(chunk)

            msg = messages[0]
            if msg["type"] != "auth":
                continue

            username = msg["payload"].get("username", "").strip()
            if not username or " " in username or username.startswith(("@", "/")):
                safe_send(conn, send_lock, "auth_error", {"text": "Invalid username (no spaces, '@', or '/')."})
                continue

            with clients_lock:
                if username in active_clients:
                    safe_send(conn, send_lock, "auth_error", {"text": "Username already taken."})
                    continue
                active_clients[username] = {"conn": conn, "room": "general", "lock": send_lock}

            try:
                db.register_user(username)
            except Exception as err:
                with clients_lock:
                    active_clients.pop(username, None)
                print(f"[AUTH DB ERROR] {err}")
                safe_send(conn, send_lock, "auth_error", {"text": "Server database error."})
                return None

            safe_send(conn, send_lock, "auth_ok", {"username": username})
            return username

    except (socket.timeout, OSError, ValueError) as err:
        print(f"[AUTH ERROR] {err}")
        return None

    return None


def handle_client(conn, addr):
    print(f"[NEW CONNECTION] {addr} connected.")
    conn.settimeout(CONNECTION_TIMEOUT)

    send_lock = threading.Lock()
    frame_buf = FrameBuffer()
    seen_ids = set()

    username = register_username(conn, send_lock, frame_buf)
    if not username:
        conn.close()
        return

    print(f"[REGISTERED] {addr} is now '{username}' in #general")
    safe_send(conn, send_lock, "text", {"text": "[SERVER] Welcome to #general! Type /help for commands."})
    send_room_history("general", conn, send_lock)
    broadcast_to_room("general", f"[#general] {username} joined the chat!", conn)

    disconnect_reason = "left the chat."

    try:
        while True:
            chunk = conn.recv(1024)
            if not chunk:
                break

            for msg in frame_buf.feed(chunk):
                msg_type = msg["type"]
                msg_id = msg.get("id") or uuid.uuid4().hex[:12]
                msg_ts = msg.get("ts")

                if msg_type == "ping":
                    safe_send(conn, send_lock, "pong", {"ping_id": msg_id})
                    continue

                if msg_type == "chat":
                    safe_send(conn, send_lock, "ack", {"ack_id": msg_id})

                    if msg_id in seen_ids:
                        continue
                    seen_ids.add(msg_id)
                    if len(seen_ids) > 500:
                        seen_ids.clear()

                    text = msg["payload"].get("text", "").strip()
                    if text and not route_message(username, conn, send_lock, text, msg_id, msg_ts):
                        return

    except socket.timeout:
        disconnect_reason = "timed out (no heartbeat)."
    except (OSError, ValueError):
        disconnect_reason = "lost connection unexpectedly."
    finally:
        last_room = None
        with clients_lock:
            if username in active_clients:
                last_room = active_clients[username]["room"]
                del active_clients[username]

        conn.close()
        print(f"[DISCONNECTED] '{username}' {disconnect_reason}")
        if last_room:
            broadcast_to_room(last_room, f"[#{last_room}] {username} {disconnect_reason}", conn)


def main():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen()
    print(f"[LISTENING] Server listening on {HOST}:{PORT} (DB: chat.db)...")

    try:
        while True:
            conn, addr = server_socket.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
    except KeyboardInterrupt:
        print("\n[SHUTDOWN] Flushing DB queue and shutting down...")
    finally:
        db.close()
        server_socket.close()


if __name__ == "__main__":
    main()