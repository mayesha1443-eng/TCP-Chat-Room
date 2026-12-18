from functools import wraps
from flask import Flask, g, jsonify, request
from auth import generate_token, hash_password, verify_password, verify_token
from db import ChatDatabase

app = Flask(__name__)
db = ChatDatabase(start_worker=False)
@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response

def require_auth(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        header = request.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return jsonify({"error": "Missing or invalid Authorization header"}), 401

        token = header.split(" ", 1)[1].strip()
        claims = verify_token(token)
        if not claims:
            return jsonify({"error": "Invalid or expired token"}), 401

        g.user = claims
        return fn(*args, **kwargs)

    return wrapper


@app.post("/api/register")
def register():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""

    if not username or " " in username or username.startswith(("@", "/")):
        return jsonify({"error": "Invalid username (no spaces, '@', or '/')"}), 400
    if len(password) < 4:
        return jsonify({"error": "Password must be at least 4 characters"}), 400

    pw_hash = hash_password(password)
    user = db.create_user_with_password(username, pw_hash)
    if not user:
        return jsonify({"error": "Username already registered"}), 409

    token = generate_token(user["id"], user["username"])
    return jsonify({"user": user, "token": token}), 201


@app.post("/api/login")
def login():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""

    user = db.get_user_by_username(username)
    if not user or not verify_password(password, user["password_hash"]):
        return jsonify({"error": "Invalid username or password"}), 401

    token = generate_token(user["id"], user["username"])
    return jsonify(
        {
            "user": {"id": user["id"], "username": user["username"]},
            "token": token,
        }
    )


@app.get("/api/users/search")
@require_auth
def search_users():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify({"error": "Query parameter 'q' is required"}), 400

    results = db.search_users(q)
    return jsonify({"users": results})


@app.get("/api/conversations")
@require_auth
def list_conversations():
    convs = db.list_conversations_for_user(g.user["username"])
    return jsonify({"conversations": convs})


@app.get("/api/conversations/<room>/messages")
@require_auth
def room_messages(room: str):
    limit = min(request.args.get("limit", default=20, type=int), 100)
    messages = db.get_room_history(room, limit=limit)
    return jsonify({"room": room, "messages": messages})


@app.get("/api/dm/<other_user>/messages")
@require_auth
def dm_messages(other_user: str):
    limit = min(request.args.get("limit", default=20, type=int), 100)
    messages = db.get_dm_history(g.user["username"], other_user, limit=limit)
    return jsonify({"with": other_user, "messages": messages})


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=8000, debug=True)