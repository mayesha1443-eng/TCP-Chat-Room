import os
import queue
import sqlite3
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "chat.db")


class ChatDatabase:
    def __init__(self, db_path: str = DB_PATH, start_worker: bool = True):
        self.db_path = db_path
        self._write_queue: queue.Queue = queue.Queue()
        self._init_schema()

        self._worker = None
        if start_worker:
            self._worker = threading.Thread(target=self._run_worker, daemon=True)
            self._worker.start()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self):
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT UNIQUE NOT NULL,
                    password_hash TEXT,
                    created_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS conversations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN ('room', 'dm')),
                    created_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    msg_id TEXT UNIQUE NOT NULL,
                    conversation_id INTEGER NOT NULL,
                    sender_id INTEGER NOT NULL,
                    body TEXT NOT NULL,
                    sent_at INTEGER NOT NULL,
                    FOREIGN KEY (conversation_id) REFERENCES conversations(id),
                    FOREIGN KEY (sender_id) REFERENCES users(id)
                );

                CREATE INDEX IF NOT EXISTS idx_messages_conv_id
                ON messages(conversation_id, id DESC);
                """
            )

            # Add password_hash column if upgrading an existing Phase 5 database
            cols = {row["name"] for row in conn.execute("PRAGMA table_info(users)").fetchall()}
            if "password_hash" not in cols:
                conn.execute("ALTER TABLE users ADD COLUMN password_hash TEXT;")

            # Import any legacy accounts from users.json into SQLite
            from auth import load_legacy_users

            now = int(time.time())
            for uname, rec in load_legacy_users().items():
                combined_hash = f"{rec['salt']}:{rec['hash']}"
                conn.execute(
                    """
                    INSERT INTO users (username, password_hash, created_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(username) DO UPDATE SET
                        password_hash = COALESCE(users.password_hash, excluded.password_hash)
                    """,
                    (uname, combined_hash, now),
                )

    def _run_worker(self):
        conn = self._connect()
        try:
            while True:
                task = self._write_queue.get()
                if task is None:
                    self._write_queue.task_done()
                    break

                kind, data = task
                try:
                    if kind == "save_message":
                        self._write_message(conn, **data)
                except sqlite3.Error as err:
                    print(f"[DB ERROR] {err}")
                finally:
                    self._write_queue.task_done()
        finally:
            conn.close()

    def _get_or_create_user(self, conn: sqlite3.Connection, username: str) -> int:
        now = int(time.time())
        conn.execute(
            "INSERT OR IGNORE INTO users (username, created_at) VALUES (?, ?)",
            (username, now),
        )
        row = conn.execute(
            "SELECT id FROM users WHERE username = ?", (username,)
        ).fetchone()
        return row["id"]

    def _get_or_create_conversation(
        self, conn: sqlite3.Connection, name: str, kind: str
    ) -> int:
        now = int(time.time())
        conn.execute(
            "INSERT OR IGNORE INTO conversations (name, kind, created_at) VALUES (?, ?, ?)",
            (name, kind, now),
        )
        row = conn.execute(
            "SELECT id FROM conversations WHERE name = ?", (name,)
        ).fetchone()
        return row["id"]

    def _write_message(
        self,
        conn: sqlite3.Connection,
        msg_id: str,
        conv_name: str,
        conv_kind: str,
        sender: str,
        body: str,
        sent_at: int,
    ):
        with conn:
            sender_id = self._get_or_create_user(conn, sender)
            conv_id = self._get_or_create_conversation(conn, conv_name, conv_kind)
            conn.execute(
                """
                INSERT OR IGNORE INTO messages
                    (msg_id, conversation_id, sender_id, body, sent_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (msg_id, conv_id, sender_id, body, sent_at),
            )

    def create_user_with_password(self, username: str, password_hash: str) -> dict | None:
        now = int(time.time())
        with self._connect() as conn:
            existing = conn.execute(
                "SELECT id, password_hash FROM users WHERE username = ?", (username,)
            ).fetchone()

            if existing:
                if existing["password_hash"] is None:
                    conn.execute(
                        "UPDATE users SET password_hash = ? WHERE id = ?",
                        (password_hash, existing["id"]),
                    )
                    return {"id": existing["id"], "username": username, "created_at": now}
                return None

            cursor = conn.execute(
                "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
                (username, password_hash, now),
            )
            return {"id": cursor.lastrowid, "username": username, "created_at": now}

    def get_user_by_username(self, username: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT id, username, password_hash, created_at FROM users WHERE username = ?",
                (username,),
            ).fetchone()
            return dict(row) if row else None

    def search_users(self, query: str, limit: int = 20) -> list[dict]:
        pattern = f"%{query}%"
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, username, created_at
                FROM users
                WHERE username LIKE ?
                ORDER BY username ASC
                LIMIT ?
                """,
                (pattern, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def list_conversations_for_user(self, username: str) -> list[dict]:
        dm_tag = f"%:{username}%"
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, name, kind, created_at
                FROM conversations
                WHERE kind = 'room' OR name LIKE ?
                ORDER BY id DESC
                """,
                (dm_tag,),
            ).fetchall()
            return [dict(r) for r in rows]

    def register_user(self, username: str):
        with self._connect() as conn:
            self._get_or_create_user(conn, username)

    def queue_room_message(self, msg_id: str, room: str, sender: str, body: str, sent_at: int | None = None):
        self._write_queue.put(
            (
                "save_message",
                {
                    "msg_id": msg_id,
                    "conv_name": room,
                    "conv_kind": "room",
                    "sender": sender,
                    "body": body,
                    "sent_at": sent_at or int(time.time()),
                },
            )
        )

    def queue_dm(self, msg_id: str, sender: str, recipient: str, body: str, sent_at: int | None = None):
        pair = sorted([sender, recipient])
        conv_name = f"dm:{pair[0]}:{pair[1]}"
        self._write_queue.put(
            (
                "save_message",
                {
                    "msg_id": msg_id,
                    "conv_name": conv_name,
                    "conv_kind": "dm",
                    "sender": sender,
                    "body": body,
                    "sent_at": sent_at or int(time.time()),
                },
            )
        )

    def get_room_history(self, room: str, limit: int = 20) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT m.msg_id, u.username AS sender, m.body, m.sent_at
                FROM messages m
                JOIN conversations c ON m.conversation_id = c.id
                JOIN users u ON m.sender_id = u.id
                WHERE c.name = ? AND c.kind = 'room'
                ORDER BY m.id DESC
                LIMIT ?
                """,
                (room, limit),
            ).fetchall()

        return [dict(r) for r in reversed(rows)]

    def get_dm_history(self, user_a: str, user_b: str, limit: int = 20) -> list[dict]:
        pair = sorted([user_a, user_b])
        conv_name = f"dm:{pair[0]}:{pair[1]}"
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT m.msg_id, u.username AS sender, m.body, m.sent_at
                FROM messages m
                JOIN conversations c ON m.conversation_id = c.id
                JOIN users u ON m.sender_id = u.id
                WHERE c.name = ? AND c.kind = 'dm'
                ORDER BY m.id DESC
                LIMIT ?
                """,
                (conv_name, limit),
            ).fetchall()

        return [dict(r) for r in reversed(rows)]

    def close(self):
        if self._worker:
            self._write_queue.put(None)
            self._worker.join(timeout=3.0)