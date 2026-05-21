"""
Python Worker Node — Distributed Bank Database
================================================
This worker stores actual database rows in a local SQLite file.
It participates in:
  - Shard-based CRUD execution
  - Concurrent replication
  - Heartbeat-based fault detection
  - Bully leader election
  - Automatic promotion to gateway on master failure
  - Split-brain prevention via term/epoch validation
"""

import hashlib
import hmac
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from flask import Flask, jsonify, request

# ─── Configuration ──────────────────────────────────────────────────

DB_FILE = Path(__file__).with_name("worker1.db")
SAFE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
WORKER_SECRET = os.environ.get("MASTER_WORKER_SECRET", "distributed-demo-secret")
OWNER_COLUMN = "__owner_shard"

WORKER_ID = os.environ.get("WORKER_ID", "worker1")
WORKER_PORT = int(os.environ.get("PYTHON_WORKER_PORT", "8001"))
WORKER_URL = os.environ.get("WORKER_URL", f"http://192.168.1.142:{WORKER_PORT}")
MASTER_URL = os.environ.get("MASTER_URL", "http://192.168.1.143:8000")

# All known workers for election protocol. Order determines priority
# (higher index = higher priority in Bully election).
SHARDS = ["worker1", "worker2"]
KNOWN_PEERS = {
    "worker2": os.environ.get("NODE_WORKER_URL", "http://192.168.1.141:8002"),
}

HEARTBEAT_TIMEOUT = int(os.environ.get("HEARTBEAT_TIMEOUT", "18"))
HEARTBEAT_CHECK_INTERVAL = int(os.environ.get("HEARTBEAT_CHECK_INTERVAL", "5"))
STARTUP_GRACE_PERIOD = int(os.environ.get("STARTUP_GRACE_PERIOD", "20"))
MISSED_HEARTBEATS_BEFORE_ELECTION = int(os.environ.get("MISSED_HEARTBEATS_BEFORE_ELECTION", "2"))
ELECTION_TIMEOUT = int(os.environ.get("ELECTION_TIMEOUT", "5"))
ELECTION_COOLDOWN = int(os.environ.get("ELECTION_COOLDOWN", "15"))
MASTER_PROBE_TIMEOUT = int(os.environ.get("MASTER_PROBE_TIMEOUT", "3"))

# ─── Cluster State (thread-safe) ────────────────────────────────────

state_lock = threading.Lock()
state = {
    "current_term": 0,
    "current_master_url": MASTER_URL,
    "current_master_id": "master",
    "last_heartbeat": time.time(),
    "missed_heartbeats": 0,
    "is_promoted": False,
    "election_in_progress": False,
    "election_cooldown_until": 0.0,
}

app = Flask(__name__)

def connect():
    return sqlite3.connect(DB_FILE)

# ─── Public Endpoint ────────────────────────────────────────────────

@app.get("/health")
def health():
    with state_lock:
        role = "gateway" if state["is_promoted"] else "worker"
        term = state["current_term"]
    return jsonify({
        "node": WORKER_ID,
        "role": role,
        "term": term,
        "promoted": state["is_promoted"],
    })

# ─── Heartbeat Receiver ────────────────────────────────────────────

@app.post("/heartbeat")
def heartbeat():
    body = request.get_data()
    sent_hash = request.headers.get("X-Master-Hash", "")
    expected = hmac.new(WORKER_SECRET.encode(), body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sent_hash, expected):
        return jsonify({"error": "invalid hash"}), 403

    data = json.loads(body)
    incoming_term = int(data.get("term", 0))

    with state_lock:
        if incoming_term < state["current_term"]:
            return jsonify({"error": "stale term", "current_term": state["current_term"]}), 409
        state["current_term"] = incoming_term
        state["current_master_url"] = data.get("master_url", "")
        state["current_master_id"] = data.get("master_id", "")
        state["last_heartbeat"] = time.time()
        state["missed_heartbeats"] = 0
        state["election_in_progress"] = False
        # If we were promoted but a valid master with higher/equal term
        # is back, step down.
        if state["is_promoted"] and data.get("master_id") != WORKER_ID:
            state["is_promoted"] = False
            log(f"Stepping down: master {data.get('master_id')} active with term {incoming_term}")

    return jsonify({"status": "ok", "worker_id": WORKER_ID, "term": incoming_term})

# ─── Election Protocol (Bully Algorithm) ───────────────────────────

@app.post("/election")
def election_endpoint():
    """Another worker is asking if we are alive (Bully election)."""
    body = request.get_data()
    sent_hash = request.headers.get("X-Master-Hash", "")
    expected = hmac.new(WORKER_SECRET.encode(), body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sent_hash, expected):
        return jsonify({"error": "invalid hash"}), 403
    return jsonify({"status": "alive", "worker_id": WORKER_ID})

@app.post("/new-master")
def new_master_endpoint():
    """Election winner tells us it is the new master."""
    body = request.get_data()
    sent_hash = request.headers.get("X-Master-Hash", "")
    expected = hmac.new(WORKER_SECRET.encode(), body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sent_hash, expected):
        return jsonify({"error": "invalid hash"}), 403

    data = json.loads(body)
    new_term = int(data.get("term", 0))

    with state_lock:
        if new_term > state["current_term"]:
            state["current_term"] = new_term
            state["current_master_url"] = data.get("master_url", "")
            state["current_master_id"] = data.get("master_id", "")
            state["last_heartbeat"] = time.time()
            state["missed_heartbeats"] = 0
            state["election_in_progress"] = False
            if state["is_promoted"] and data.get("master_id") != WORKER_ID:
                state["is_promoted"] = False
            log(f"Accepted new master: {data.get('master_id')} term {new_term}")

    return jsonify({"status": "accepted"})

# ─── Internal Worker Endpoints (signed requests from master) ───────

@app.post("/execute")
def execute():
    data, err = read_verified_request()
    if err:
        return err
    op = data.get("operation")
    owner = data.get("owner_shard")
    with connect() as db:
        if op == "insert":
            record = with_owner(data["record"], owner)
            validate_record(record)
            insert_row(db, data["table"], record)
            rows = 1
        elif op == "update":
            validate_record(data["record"])
            rows = update_rows(db, data["table"], data["record"], data["where"], owner)
        elif op == "delete":
            rows = delete_rows(db, data["table"], data["where"], owner)
        else:
            return jsonify({"error": "unknown primary operation"}), 400
    return jsonify({"message": f"executed on {WORKER_ID}", "rows": rows})

@app.post("/replicate")
def replicate_endpoint():
    data, err = read_verified_request()
    if err:
        return err
    with connect() as db:
        op = data.get("operation")
        if op == "replace-table":
            check_name(data["table"])
            db.execute(f'DROP TABLE IF EXISTS "{data["table"]}"')
            create_table(db, data["table"], data["columns"])
            for record in data.get("records", []):
                validate_record(record)
                insert_row(db, data["table"], record)

        # ── NEW: append-table (insert without dropping) ─────────────
        elif op == "append-table":
            check_name(data["table"])
            # Make sure table exists (in case this worker missed replace-table)
            if "columns" in data:
                create_table(db, data["table"], data["columns"])
            for record in data.get("records", []):
                validate_record(record)
                insert_row(db, data["table"], record)
        # ────────────────────────────────────────────────────────────

        elif op == "create-table":
            create_table(db, data["table"], data["columns"])
        elif op == "insert":
            validate_record(data["record"])
            insert_row(db, data["table"], data["record"])
        elif op == "update":
            validate_record(data["record"])
            update_rows(db, data["table"], data["record"], data["where"])
        elif op == "delete":
            delete_rows(db, data["table"], data["where"])
        elif op == "drop-db":
            drop_all_tables(db)
        else:
            return jsonify({"error": "unknown operation"}), 400
    return jsonify({"message": f"replicated on {WORKER_ID}"})
@app.post("/query")
def query():
    data, err = read_verified_request()
    if err:
        return err
    with connect() as db:
        rows = select_rows(
            db, data.get("table"),
            data.get("where") or {},
            int(data.get("limit") or 50),
            data.get("owner_shard"),
        )
    return jsonify(rows)

# ─── Gateway Endpoints (active only when promoted) ──────────────────

@app.get("/cluster-info")
def gateway_cluster_info():
    if not state["is_promoted"]:
        return gateway_rejected()
    with state_lock:
        info = {
            "role": f"{WORKER_ID} (promoted gateway)",
            "term": state["current_term"],
            "shards": SHARDS,
        }
    return jsonify(info)

@app.post("/create-table")
def gateway_create_table():
    if not state["is_promoted"]:
        return gateway_rejected()
    data = request.get_json(force=True)
    with connect() as db:
        create_table(db, data["table"], data["columns"])
    return jsonify({
        "message": f"table created by promoted {WORKER_ID}",
        "replication": replicate_to_peers("create-table", data),
    })

@app.post("/insert")
def gateway_insert():
    if not state["is_promoted"]:
        return gateway_rejected()
    data = request.get_json(force=True)
    owner = owner_for_record(data.get("record") or {})
    record = with_owner(data["record"], owner)
    with connect() as db:
        insert_row(db, data["table"], record)
    payload = {"table": data["table"], "record": record}
    return jsonify({
        "message": f"record inserted by promoted {WORKER_ID}",
        "owner_shard": owner,
        "replication": replicate_to_peers("insert", payload),
    })

@app.get("/select")
def gateway_select():
    if not state["is_promoted"]:
        return gateway_rejected()
    table = request.args.get("table")
    limit = int(request.args.get("limit") or 50)
    where = {k: v for k, v in request.args.items() if k not in {"table", "limit"}}
    with connect() as db:
        rows = select_rows(db, table, where, limit)
    return jsonify(rows)

@app.put("/update")
def gateway_update():
    if not state["is_promoted"]:
        return gateway_rejected()
    data = request.get_json(force=True)
    with connect() as db:
        rows = update_rows(db, data["table"], data["record"], data["where"])
    return jsonify({
        "message": f"record updated by promoted {WORKER_ID}",
        "rows": rows,
        "replication": replicate_to_peers("update", data),
    })

@app.delete("/delete")
def gateway_delete():
    if not state["is_promoted"]:
        return gateway_rejected()
    data = request.get_json(force=True)
    with connect() as db:
        rows = delete_rows(db, data["table"], data["where"])
    return jsonify({
        "message": f"record deleted by promoted {WORKER_ID}",
        "rows": rows,
        "replication": replicate_to_peers("delete", data),
    })

@app.delete("/drop-db")
def gateway_drop_db():
    if not state["is_promoted"]:
        return gateway_rejected()
    with connect() as db:
        drop_all_tables(db)
    return jsonify({
        "message": f"database dropped by promoted {WORKER_ID}",
        "replication": replicate_to_peers("drop-db", {}),
    })

# ─── Request Verification ──────────────────────────────────────────

def read_verified_request():
    body = request.get_data()
    sent_hash = request.headers.get("X-Master-Hash", "")
    expected = hmac.new(WORKER_SECRET.encode(), body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sent_hash, expected):
        return None, (jsonify({"error": "invalid master verification hash"}), 403)
    # Term validation — reject stale masters (split-brain prevention).
    sent_term = request.headers.get("X-Master-Term", "")
    if sent_term:
        try:
            incoming = int(sent_term)
            with state_lock:
                if incoming < state["current_term"]:
                    return None, (jsonify({
                        "error": "stale master term",
                        "sent_term": incoming,
                        "current_term": state["current_term"],
                    }), 409)
                state["current_term"] = incoming
        except ValueError:
            pass
    try:
        return json.loads(body.decode("utf-8")), None
    except json.JSONDecodeError:
        return None, (jsonify({"error": "invalid JSON body"}), 400)

# ─── Database Operations ───────────────────────────────────────────

def create_table(db, table, columns):
    check_name(table)
    col_sql = []
    has_owner = False
    for col in columns:
        check_name(col)
        if col == OWNER_COLUMN:
            has_owner = True
        suffix = " TEXT PRIMARY KEY" if col == "id" else " TEXT"
        col_sql.append(f'"{col}"{suffix}')
    if not has_owner:
        col_sql.append(f'"{OWNER_COLUMN}" TEXT')
    db.execute(f'CREATE TABLE IF NOT EXISTS "{table}" ({", ".join(col_sql)})')
    ensure_owner_column(db, table)

def ensure_owner_column(db, table):
    check_name(table)
    cols = [r[1] for r in db.execute(f'PRAGMA table_info("{table}")').fetchall()]
    if OWNER_COLUMN not in cols:
        db.execute(f'ALTER TABLE "{table}" ADD COLUMN "{OWNER_COLUMN}" TEXT')

def insert_row(db, table, record):
    check_name(table)
    ensure_owner_column(db, table)
    if "id" in record:
        db.execute(f'DELETE FROM "{table}" WHERE "id" = ?', [record["id"]])
    keys = sorted(record.keys())
    for k in keys:
        check_name(k)
    cols = ", ".join([f'"{k}"' for k in keys])
    marks = ", ".join(["?"] * len(keys))
    vals = [record[k] for k in keys]
    db.execute(f'INSERT INTO "{table}" ({cols}) VALUES ({marks})', vals)

def select_rows(db, table, where, limit=50, owner=None):
    check_name(table)
    sql_w, vals = build_where(where, owner)
    db.row_factory = sqlite3.Row
    rows = db.execute(f'SELECT * FROM "{table}"{sql_w} LIMIT ?', vals + [limit]).fetchall()
    return [strip_internal(dict(r)) for r in rows]

def update_rows(db, table, record, where, owner=None):
    check_name(table)
    if not where:
        raise ValueError("where is required")
    ensure_owner_column(db, table)
    keys = [k for k in sorted(record.keys()) if k != OWNER_COLUMN]
    for k in keys:
        check_name(k)
    set_sql = ", ".join([f'"{k}" = ?' for k in keys])
    sql_w, w_vals = build_where(where, owner)
    vals = [record[k] for k in keys] + w_vals
    return db.execute(f'UPDATE "{table}" SET {set_sql}{sql_w}', vals).rowcount

def delete_rows(db, table, where, owner=None):
    check_name(table)
    if not where:
        raise ValueError("where is required")
    ensure_owner_column(db, table)
    sql_w, vals = build_where(where, owner)
    return db.execute(f'DELETE FROM "{table}"{sql_w}', vals).rowcount

def drop_all_tables(db):
    tables = db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    for (t,) in tables:
        db.execute(f'DROP TABLE "{t}"')

def build_where(where, owner=None):
    parts, vals = [], []
    for k in sorted((where or {}).keys()):
        if k == OWNER_COLUMN:
            raise ValueError("internal owner column cannot be queried directly")
        check_name(k)
        parts.append(f'"{k}" = ?')
        vals.append(where[k])
    if owner:
        parts.append(f'"{OWNER_COLUMN}" = ?')
        vals.append(owner)
    if not parts:
        return "", vals
    return " WHERE " + " AND ".join(parts), vals

def validate_record(record):
    if not record:
        raise ValueError("record is required")
    for k, v in record.items():
        check_name(k)
        if isinstance(v, (list, dict)):
            raise ValueError("record values must be simple text or numbers")

# ─── Utility Functions ──────────────────────────────────────────────

def with_owner(record, owner):
    out = {k: v for k, v in (record or {}).items() if k != OWNER_COLUMN}
    if owner:
        out[OWNER_COLUMN] = owner
    return out

def strip_internal(row):
    row.pop(OWNER_COLUMN, None)
    return row

def check_name(name):
    if not name or not SAFE_NAME.match(name):
        raise ValueError(f"bad name: {name}")

def gateway_rejected():
    return jsonify({"error": "workers reject direct client requests; use the master gateway"}), 403

def sign_body(body):
    return hmac.new(WORKER_SECRET.encode(), body, hashlib.sha256).hexdigest()

def owner_for_record(record):
    key = str((record or {}).get("id") or json.dumps(record, sort_keys=True))
    return SHARDS[fnv1a_32(key) % len(SHARDS)]

def fnv1a_32(text):
    h = 2166136261
    for b in text.encode("utf-8"):
        h ^= b
        h = (h * 16777619) & 0xFFFFFFFF
    return h

def log(msg):
    print(f"[{WORKER_ID}] {msg}", flush=True)

# ─── Replication (when promoted) ────────────────────────────────────

def replicate_to_peers(operation, data):
    results = []
    for peer_id, peer_url in KNOWN_PEERS.items():
        results.append(_replicate_one(peer_id, peer_url, operation, data))
    return results

def _replicate_one(peer_id, peer_url, operation, data):
    payload = {"operation": operation, **data}
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with state_lock:
        term = state["current_term"]
    headers = {
        "Content-Type": "application/json",
        "X-Master-Hash": sign_body(body),
        "X-Master-Term": str(term),
    }
    req = urllib.request.Request(
        f"{peer_url}/replicate", data=body, headers=headers, method="POST",
    )
    # Retry with exponential backoff.
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return {"ok": 200 <= resp.status < 300, "peer": peer_id}
        except Exception as e:
            backoff = 2 ** attempt
            log(f"Replication to {peer_id} failed (attempt {attempt+1}/3): {e}")
            if attempt < 2:
                time.sleep(backoff)
    return {"ok": False, "peer": peer_id, "error": "failed after 3 attempts"}

# ─── Heartbeat Monitor (background thread) ─────────────────────────
# Checks every 5 seconds whether a heartbeat was received within the
# last HEARTBEAT_TIMEOUT seconds. If not, triggers Bully election.

def heartbeat_monitor():
    time.sleep(STARTUP_GRACE_PERIOD)
    while True:
        time.sleep(HEARTBEAT_CHECK_INTERVAL)
        with state_lock:
            now = time.time()
            if (
                state["is_promoted"]
                or state["election_in_progress"]
                or now < state["election_cooldown_until"]
            ):
                continue
            elapsed = time.time() - state["last_heartbeat"]
        if elapsed > HEARTBEAT_TIMEOUT:
            if current_master_is_reachable():
                continue
            with state_lock:
                state["missed_heartbeats"] += 1
                missed = state["missed_heartbeats"]
            if missed < MISSED_HEARTBEATS_BEFORE_ELECTION:
                log(
                    f"Master heartbeat missing for {elapsed:.0f}s "
                    f"({missed}/{MISSED_HEARTBEATS_BEFORE_ELECTION}); waiting"
                )
                continue
            log(f"Master heartbeat timeout confirmed ({elapsed:.0f}s). Starting election...")
            start_election()

def current_master_is_reachable():
    with state_lock:
        master_url = state["current_master_url"]
        master_id = state["current_master_id"]
        current_term = state["current_term"]
    if not master_url or master_id == WORKER_ID:
        return False
    try:
        with urllib.request.urlopen(f"{master_url}/health", timeout=MASTER_PROBE_TIMEOUT) as resp:
            if resp.status < 200 or resp.status >= 300:
                return False
            data = json.loads(resp.read() or b"{}")
            remote_term = int(data.get("term", 0))
            role = str(data.get("role", ""))
            if remote_term >= current_term and (
                "master" in role or "gateway" in role or "api-gateway" in role
            ):
                with state_lock:
                    state["current_term"] = max(state["current_term"], remote_term)
                    state["last_heartbeat"] = time.time()
                    state["missed_heartbeats"] = 0
                    state["election_cooldown_until"] = time.time() + ELECTION_COOLDOWN
                log(f"Current master is reachable at {master_url}; election suppressed")
                return True
    except Exception:
        return False
    return False

# ─── Bully Election ────────────────────────────────────────────────
# Higher worker ID = higher priority. If no higher-priority worker
# responds, this worker promotes itself as the new gateway/master.

def start_election():
    with state_lock:
        if state["election_in_progress"] or state["is_promoted"]:
            return
        state["election_in_progress"] = True

    my_priority = SHARDS.index(WORKER_ID) if WORKER_ID in SHARDS else -1
    higher_alive = False

    for peer_id, peer_url in KNOWN_PEERS.items():
        peer_priority = SHARDS.index(peer_id) if peer_id in SHARDS else -1
        if peer_priority <= my_priority:
            continue
        # Ask higher-priority peer if it is alive.
        try:
            body = json.dumps({"candidate": WORKER_ID}).encode("utf-8")
            headers = {
                "Content-Type": "application/json",
                "X-Master-Hash": sign_body(body),
            }
            req = urllib.request.Request(
                f"{peer_url}/election", data=body, headers=headers, method="POST",
            )
            with urllib.request.urlopen(req, timeout=ELECTION_TIMEOUT) as resp:
                if resp.status == 200:
                    higher_alive = True
                    log(f"Higher-priority {peer_id} is alive — deferring election")
        except Exception:
            log(f"Higher-priority {peer_id} is unreachable")

    if higher_alive:
        # Wait for the higher-priority peer to promote itself.
        # Update state to point to the higher-priority peer as potential new master.
        for peer_id, peer_url in KNOWN_PEERS.items():
            peer_priority = SHARDS.index(peer_id) if peer_id in SHARDS else -1
            if peer_priority > my_priority:
                with state_lock:
                    state["current_master_url"] = peer_url
                    state["current_master_id"] = peer_id
                    state["last_heartbeat"] = time.time()
                    state["missed_heartbeats"] = 0
                log(f"Updated master reference to {peer_id} at {peer_url}")
                break
        with state_lock:
            state["election_in_progress"] = False
            state["election_cooldown_until"] = time.time() + ELECTION_COOLDOWN
        time.sleep(ELECTION_TIMEOUT + 2)
        return

    if WORKER_ID == "worker1":
        log("worker1: Delaying self-promotion by 5 seconds to give higher priority workers precedence...")
        time.sleep(5)
        
        # Check if another master/gateway already became active
        with state_lock:
            has_new_master = state["current_master_id"] != "master" and state["current_master_id"] != WORKER_ID
        if has_new_master:
            log("worker1: Another gateway already became active.")
            with state_lock:
              state["election_in_progress"] = False
            return
            
        # Also probe the known peers to see if any of them promoted themselves
        for peer_id, peer_url in KNOWN_PEERS.items():
            try:
                with urllib.request.urlopen(f"{peer_url}/health", timeout=MASTER_PROBE_TIMEOUT) as resp:
                    if resp.status == 200:
                        data = json.loads(resp.read() or b"{}")
                        if data.get("promoted") or "gateway" in data.get("role", ""):
                            log(f"worker1: Peer {peer_id} is already promoted/gateway. Canceling self-promotion.")
                            with state_lock:
                                state["election_in_progress"] = False
                                state["current_master_id"] = peer_id
                                state["current_master_url"] = peer_url
                            return
            except Exception:
                pass

    # No higher-priority worker responded → promote self.
    promote_self()

def promote_self():
    with state_lock:
        state["current_term"] += 1
        state["is_promoted"] = True
        state["current_master_url"] = WORKER_URL
        state["current_master_id"] = WORKER_ID
        state["last_heartbeat"] = time.time()
        state["missed_heartbeats"] = 0
        state["election_cooldown_until"] = time.time() + ELECTION_COOLDOWN
        state["election_in_progress"] = False
        new_term = state["current_term"]

    log(f"PROMOTED to gateway with term {new_term}")

    # Notify all peers about the new master.
    for peer_id, peer_url in KNOWN_PEERS.items():
        try:
            payload = {
                "master_id": WORKER_ID,
                "master_url": WORKER_URL,
                "term": new_term,
            }
            body = json.dumps(payload).encode("utf-8")
            headers = {
                "Content-Type": "application/json",
                "X-Master-Hash": sign_body(body),
            }
            req = urllib.request.Request(
                f"{peer_url}/new-master", data=body, headers=headers, method="POST",
            )
            urllib.request.urlopen(req, timeout=5)
            log(f"Notified {peer_id} about promotion")
        except Exception as e:
            log(f"Could not notify {peer_id}: {e}")

    # Start sending heartbeats to peers.
    threading.Thread(target=promoted_heartbeat_loop, daemon=True).start()

def promoted_heartbeat_loop():
    """When promoted, send heartbeats to peers like a master would."""
    while True:
        with state_lock:
            if not state["is_promoted"]:
                return
            term = state["current_term"]
        for peer_url in KNOWN_PEERS.values():
            try:
                payload = {
                    "term": term,
                    "master_id": WORKER_ID,
                    "master_url": WORKER_URL,
                }
                body = json.dumps(payload).encode("utf-8")
                headers = {
                    "Content-Type": "application/json",
                    "X-Master-Hash": sign_body(body),
                    "X-Master-Term": str(term),
                }
                req = urllib.request.Request(
                    f"{peer_url}/heartbeat", data=body, headers=headers, method="POST",
                )
                urllib.request.urlopen(req, timeout=5)
            except Exception:
                pass
        time.sleep(3)

# ─── Master Registration (background thread) ───────────────────────

def register_with_master():
    """Register with the master on startup. Retries until successful."""
    time.sleep(2)  # Wait for the master to be ready.
    for attempt in range(10):
        try:
            payload = json.dumps({"id": WORKER_ID, "url": WORKER_URL}).encode("utf-8")
            req = urllib.request.Request(
                f"{MASTER_URL}/register",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read())
                with state_lock:
                    state["current_term"] = int(data.get("term", state["current_term"]))
                    state["last_heartbeat"] = time.time()
                    state["missed_heartbeats"] = 0
                    state["election_cooldown_until"] = time.time() + ELECTION_COOLDOWN
                log(f"Registered with master (term {data.get('term')})")
                return
        except Exception as e:
            log(f"Registration attempt {attempt+1} failed: {e}")
            time.sleep(3)
    log("Could not register with master — will rely on heartbeat or election")

# ─── Error Handler ──────────────────────────────────────────────────

@app.errorhandler(Exception)
def handle_error(err):
    return jsonify({"error": str(err)}), 400

# ─── Startup ────────────────────────────────────────────────────────

if __name__ == "__main__":
    log(f"Starting on {WORKER_URL}")
    threading.Thread(target=register_with_master, daemon=True).start()
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
   
    app.run(
    host="0.0.0.0",
    port=WORKER_PORT,
    threaded=True
     )
