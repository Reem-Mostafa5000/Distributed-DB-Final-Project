/**
 * Node.js Worker Node — Distributed Bank Database
 * =================================================
 * This worker stores actual database rows in a local SQLite file.
 * It participates in:
 *   - Shard-based CRUD execution
 *   - Concurrent replication
 *   - Heartbeat-based fault detection
 *   - Bully leader election
 *   - Automatic promotion to gateway on master failure
 *   - Split-brain prevention via term/epoch validation
 */

import express from "express";
import crypto from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import path from "node:path";
import { fileURLToPath } from "node:url";

// ─── Configuration ─────────────────────────────────────────────────

const DB_FILE = path.join(path.dirname(fileURLToPath(import.meta.url)), "worker2.db");
const SAFE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const WORKER_SECRET = process.env.MASTER_WORKER_SECRET || "distributed-demo-secret";
const OWNER_COLUMN = "__owner_shard";

const WORKER_ID = process.env.WORKER_ID || "worker2";
const WORKER_PORT = Number(process.env.NODE_WORKER_PORT || 8002);
const WORKER_URL = process.env.WORKER_URL || `http://192.168.1.141:${WORKER_PORT}`;
const MASTER_URL = process.env.MASTER_URL || "http://192.168.1.143:8000";

// Shard list — must match master and Python worker exactly.
const SHARDS = ["worker1", "worker2"];
const KNOWN_PEERS = {
  worker1: process.env.PYTHON_WORKER_URL || "http://192.168.1.142:8001",
};

const HEARTBEAT_TIMEOUT = Number(process.env.HEARTBEAT_TIMEOUT || 18) * 1000;
const HEARTBEAT_CHECK_INTERVAL = Number(process.env.HEARTBEAT_CHECK_INTERVAL || 5) * 1000;
const STARTUP_GRACE_PERIOD = Number(process.env.STARTUP_GRACE_PERIOD || 20) * 1000;
const MISSED_HEARTBEATS_BEFORE_ELECTION = Number(process.env.MISSED_HEARTBEATS_BEFORE_ELECTION || 2);
const ELECTION_TIMEOUT = Number(process.env.ELECTION_TIMEOUT || 5) * 1000;
const ELECTION_COOLDOWN = Number(process.env.ELECTION_COOLDOWN || 15) * 1000;
const MASTER_PROBE_TIMEOUT = Number(process.env.MASTER_PROBE_TIMEOUT || 3) * 1000;

// ─── Cluster State ─────────────────────────────────────────────────

const state = {
  currentTerm: 0,
  currentMasterUrl: MASTER_URL,
  currentMasterId: "master",
  lastHeartbeat: Date.now(),
  missedHeartbeats: 0,
  isPromoted: false,
  electionInProgress: false,
  electionCooldownUntil: 0,
};

// ─── Express App ───────────────────────────────────────────────────

const app = express();
app.use(express.json({
  limit: "5mb",
  verify: (req, _res, buf) => { req.rawBody = Buffer.from(buf); },
}));

function connect() { return new DatabaseSync(DB_FILE); }

function log(msg) { console.log(`[${WORKER_ID}] ${msg}`); }

// ─── Public Endpoint ───────────────────────────────────────────────

app.get("/health", (_req, res) => {
  res.json({
    node: WORKER_ID,
    role: state.isPromoted ? "gateway" : "worker",
    term: state.currentTerm,
    promoted: state.isPromoted,
  });
});

// ─── Heartbeat Receiver ────────────────────────────────────────────

app.post("/heartbeat", (req, res) => {
  if (!verifyHash(req)) return res.status(403).json({ error: "invalid hash" });
  const data = req.body;
  const incomingTerm = Number(data.term || 0);
  if (incomingTerm < state.currentTerm) {
    return res.status(409).json({ error: "stale term", current_term: state.currentTerm });
  }
  state.currentTerm = incomingTerm;
  state.currentMasterUrl = data.master_url || "";
  state.currentMasterId = data.master_id || "";
  state.lastHeartbeat = Date.now();
  state.missedHeartbeats = 0;
  state.electionInProgress = false;
  if (state.isPromoted && data.master_id !== WORKER_ID) {
    state.isPromoted = false;
    log(`Stepping down: master ${data.master_id} active with term ${incomingTerm}`);
  }
  res.json({ status: "ok", worker_id: WORKER_ID, term: incomingTerm });
});

// ─── Election Protocol (Bully Algorithm) ───────────────────────────

app.post("/election", (req, res) => {
  if (!verifyHash(req)) return res.status(403).json({ error: "invalid hash" });
  res.json({ status: "alive", worker_id: WORKER_ID });
});

app.post("/new-master", (req, res) => {
  if (!verifyHash(req)) return res.status(403).json({ error: "invalid hash" });
  const data = req.body;
  const newTerm = Number(data.term || 0);
  if (newTerm > state.currentTerm) {
    state.currentTerm = newTerm;
    state.currentMasterUrl = data.master_url || "";
    state.currentMasterId = data.master_id || "";
    state.lastHeartbeat = Date.now();
    state.missedHeartbeats = 0;
    state.electionInProgress = false;
    if (state.isPromoted && data.master_id !== WORKER_ID) {
      state.isPromoted = false;
    }
    log(`Accepted new master: ${data.master_id} term ${newTerm}`);
  }
  res.json({ status: "accepted" });
});

// ─── Internal Worker Endpoints (signed requests from master) ───────

app.post("/execute", verifyMasterRequest, (req, res) => {
  const data = req.body;
  const db = connect();
  try {
    let rows = 0;
    if (data.operation === "insert") {
      insertRow(db, data.table, withOwner(data.record, data.owner_shard));
      rows = 1;
    } else if (data.operation === "update") {
      rows = updateRows(db, data.table, data.record, data.where, data.owner_shard);
    } else if (data.operation === "delete") {
      rows = deleteRows(db, data.table, data.where, data.owner_shard);
    } else {
      return res.status(400).json({ error: "unknown primary operation" });
    }
    res.json({ message: `executed on ${WORKER_ID}`, rows });
  } catch (err) {
    res.status(400).json({ error: err.message });
  } finally { db.close(); }
});

// ── تعديل 1: body-parser limit ──────────────────────────────────────
app.use(express.json({
  limit: "200mb",
  verify: (req, _res, buf) => { req.rawBody = Buffer.from(buf); },
}));


// ── تعديل 2: تعطيل timeout على الـ server ──────────────────────────
app.listen(WORKER_PORT, "0.0.0.0", () => {
  log(`Starting on ${WORKER_URL}`);
  registerWithMaster();
}).on("connection", (socket) => {
  socket.setTimeout(0);          // تعطيل timeout على كل connection
  socket.setKeepAlive(true);
});


// ── تعديل 3: دالة replaceTable + إضافة appendTable ─────────────────
function replaceTable(db, table, columns, records) {
  checkName(table);
  db.exec(`DROP TABLE IF EXISTS "${table}"`);
  createTable(db, table, columns);
  for (const record of records) insertRow(db, table, record);
}

// ── NEW ─────────────────────────────────────────────────────────────
function appendTable(db, table, columns, records) {
  checkName(table);
  // Create table if it doesn't exist yet (safety net)
  if (columns && columns.length > 0) {
    createTable(db, table, columns);
  }
  for (const record of records) insertRow(db, table, record);
}
// ────────────────────────────────────────────────────────────────────


// ── تعديل 4: إضافة "append-table" في /replicate handler ────────────
app.post("/replicate", verifyMasterRequest, (req, res) => {
  const data = req.body;
  const db = connect();
  try {
    log(`replication: ${data.operation} ${data.table || ""}`);
    if (data.operation === "replace-table") replaceTable(db, data.table, data.columns, data.records || []);
    else if (data.operation === "append-table") appendTable(db, data.table, data.columns, data.records || []);  // ← جديد
    else if (data.operation === "create-table") createTable(db, data.table, data.columns);
    else if (data.operation === "insert") insertRow(db, data.table, data.record);
    else if (data.operation === "update") updateRows(db, data.table, data.record, data.where);
    else if (data.operation === "delete") deleteRows(db, data.table, data.where);
    else if (data.operation === "drop-db") dropAllTables(db);
    else return res.status(400).json({ error: "unknown operation" });
    res.json({ message: `replicated on ${WORKER_ID}` });
  } catch (err) {
    res.status(400).json({ error: err.message });
  } finally { db.close(); }
});
app.post("/query", verifyMasterRequest, (req, res) => {
  const data = req.body;
  const db = connect();
  try {
    res.json(selectRows(db, data.table, data.where || {}, data.limit || 50, data.owner_shard));
  } catch (err) {
    res.status(400).json({ error: err.message });
  } finally { db.close(); }
});

// ─── Gateway Endpoints (active only when promoted) ──────────────────

app.get("/cluster-info", (_req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  res.json({
    role: `${WORKER_ID} (promoted gateway)`,
    term: state.currentTerm,
    shards: SHARDS,
  });
});

app.post("/create-table", async (req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const data = req.body;
  const db = connect();
  try {
    createTable(db, data.table, data.columns);
    res.json({
      message: `table created by promoted ${WORKER_ID}`,
      replication: await replicateToPeers("create-table", data),
    });
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

app.post("/insert", async (req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const data = req.body;
  const owner = ownerForRecord(data.record || {});
  const record = withOwner(data.record, owner);
  const db = connect();
  try {
    insertRow(db, data.table, record);
    const replication = await replicateToPeers("insert", { table: data.table, record });
    res.json({ message: `record inserted by promoted ${WORKER_ID}`, owner_shard: owner, replication });
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

app.get("/select", (req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const { table, limit, ...where } = req.query;
  const db = connect();
  try {
    res.json(selectRows(db, table, where, limit || 50));
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

app.put("/update", async (req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const data = req.body;
  const db = connect();
  try {
    const rows = updateRows(db, data.table, data.record, data.where);
    res.json({
      message: `record updated by promoted ${WORKER_ID}`, rows,
      replication: await replicateToPeers("update", data),
    });
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

app.delete("/delete", async (req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const data = req.body;
  const db = connect();
  try {
    const rows = deleteRows(db, data.table, data.where);
    res.json({
      message: `record deleted by promoted ${WORKER_ID}`, rows,
      replication: await replicateToPeers("delete", data),
    });
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

app.delete("/drop-db", async (_req, res) => {
  if (!state.isPromoted) return gatewayRejected(res);
  const db = connect();
  try {
    dropAllTables(db);
    res.json({
      message: `database dropped by promoted ${WORKER_ID}`,
      replication: await replicateToPeers("drop-db", {}),
    });
  } catch (err) { res.status(400).json({ error: err.message }); }
  finally { db.close(); }
});

// ─── Request Verification ──────────────────────────────────────────

function verifyHash(req) {
  const sent = req.header("X-Master-Hash") || "";
  const expected = crypto.createHmac("sha256", WORKER_SECRET)
    .update(req.rawBody || Buffer.alloc(0)).digest("hex");
  const a = Buffer.from(sent, "hex");
  const b = Buffer.from(expected, "hex");
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function verifyMasterRequest(req, res, next) {
  if (!verifyHash(req)) {
    return res.status(403).json({ error: "invalid master verification hash" });
  }
  // Term validation — reject stale masters (split-brain prevention).
  const sentTerm = req.header("X-Master-Term");
  if (sentTerm) {
    const incoming = Number(sentTerm);
    if (incoming < state.currentTerm) {
      return res.status(409).json({
        error: "stale master term",
        sent_term: incoming,
        current_term: state.currentTerm,
      });
    }
    state.currentTerm = incoming;
  }
  next();
}

// ─── Database Operations ───────────────────────────────────────────

function replaceTable(db, table, columns, records) {
  checkName(table);
  db.exec(`DROP TABLE IF EXISTS "${table}"`);
  createTable(db, table, columns);
  for (const record of records) insertRow(db, table, record);
}

function createTable(db, table, columns) {
  checkName(table);
  let hasOwner = false;
  const colSQL = columns.map((col) => {
    checkName(col);
    if (col === OWNER_COLUMN) hasOwner = true;
    return `"${col}" TEXT${col === "id" ? " PRIMARY KEY" : ""}`;
  });
  if (!hasOwner) colSQL.push(`"${OWNER_COLUMN}" TEXT`);
  db.exec(`CREATE TABLE IF NOT EXISTS "${table}" (${colSQL.join(", ")})`);
  ensureOwnerColumn(db, table);
}

function ensureOwnerColumn(db, table) {
  checkName(table);
  const cols = db.prepare(`PRAGMA table_info("${table}")`).all().map((r) => r.name);
  if (!cols.includes(OWNER_COLUMN)) {
    db.exec(`ALTER TABLE "${table}" ADD COLUMN "${OWNER_COLUMN}" TEXT`);
  }
}

function insertRow(db, table, record) {
  checkName(table);
  ensureOwnerColumn(db, table);
  if (Object.prototype.hasOwnProperty.call(record, "id")) {
    db.prepare(`DELETE FROM "${table}" WHERE "id" = ?`).run(record.id);
  }
  const keys = Object.keys(record).sort();
  keys.forEach(checkName);
  const cols = keys.map((k) => `"${k}"`).join(", ");
  const marks = keys.map(() => "?").join(", ");
  const vals = keys.map((k) => record[k]);
  db.prepare(`INSERT INTO "${table}" (${cols}) VALUES (${marks})`).run(...vals);
}

function selectRows(db, table, where, limit = 50, owner = "") {
  checkName(table);
  const built = buildWhere(where, owner);
  const max = Math.min(Math.max(Number(limit) || 50, 1), 500);
  return db.prepare(`SELECT * FROM "${table}"${built.sql} LIMIT ?`)
    .all(...built.values, max)
    .map(stripInternal);
}

function updateRows(db, table, record, where, owner = "") {
  checkName(table);
  if (!where || Object.keys(where).length === 0) throw new Error("where is required");
  ensureOwnerColumn(db, table);
  const keys = Object.keys(record).filter((k) => k !== OWNER_COLUMN).sort();
  keys.forEach(checkName);
  if (keys.length === 0) throw new Error("record has no updatable fields");
  const setSQL = keys.map((k) => `"${k}" = ?`).join(", ");
  const built = buildWhere(where, owner);
  const vals = keys.map((k) => record[k]).concat(built.values);
  return db.prepare(`UPDATE "${table}" SET ${setSQL}${built.sql}`).run(...vals).changes;
}

function deleteRows(db, table, where, owner = "") {
  checkName(table);
  if (!where || Object.keys(where).length === 0) throw new Error("where is required");
  ensureOwnerColumn(db, table);
  const built = buildWhere(where, owner);
  return db.prepare(`DELETE FROM "${table}"${built.sql}`).run(...built.values).changes;
}

function dropAllTables(db) {
  const tables = db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all();
  for (const row of tables) db.exec(`DROP TABLE "${row.name}"`);
}

function buildWhere(where, owner = "") {
  const keys = Object.keys(where || {}).sort();
  if (keys.includes(OWNER_COLUMN)) throw new Error("internal owner column cannot be queried directly");
  keys.forEach(checkName);
  const parts = keys.map((k) => `"${k}" = ?`);
  const values = keys.map((k) => where[k]);
  if (owner) { parts.push(`"${OWNER_COLUMN}" = ?`); values.push(owner); }
  if (parts.length === 0) return { sql: "", values };
  return { sql: " WHERE " + parts.join(" AND "), values };
}

// ─── Utility Functions ─────────────────────────────────────────────

function checkName(name) {
  if (!name || !SAFE_NAME.test(name)) throw new Error(`bad name: ${name}`);
}

function withOwner(record, owner) {
  const out = { ...(record || {}) };
  delete out[OWNER_COLUMN];
  if (owner) out[OWNER_COLUMN] = owner;
  return out;
}

function stripInternal(row) {
  const out = { ...row };
  delete out[OWNER_COLUMN];
  return out;
}

function gatewayRejected(res) {
  return res.status(403).json({ error: "workers reject direct client requests; use the master gateway" });
}

function signBody(body) {
  return crypto.createHmac("sha256", WORKER_SECRET).update(body).digest("hex");
}

function ownerForRecord(record) {
  const key = record && Object.prototype.hasOwnProperty.call(record, "id")
    ? String(record.id) : JSON.stringify(record || {});
  return SHARDS[fnv1a32(key) % SHARDS.length];
}

function fnv1a32(text) {
  let h = 2166136261;
  for (const byte of Buffer.from(text)) {
    h ^= byte;
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h;
}

// ─── Replication (when promoted) ───────────────────────────────────

async function replicateToPeers(operation, data) {
  const results = [];
  for (const [peerId, peerUrl] of Object.entries(KNOWN_PEERS)) {
    results.push(await replicateOne(peerId, peerUrl, operation, data));
  }
  return results;
}

async function replicateOne(peerId, peerUrl, operation, data) {
  const body = JSON.stringify({ operation, ...data });
  const headers = {
    "Content-Type": "application/json",
    "X-Master-Hash": signBody(body),
    "X-Master-Term": String(state.currentTerm),
  };
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const resp = await fetch(`${peerUrl}/replicate`, { method: "POST", headers, body });
      if (resp.ok) return { ok: true, peer: peerId };
      const text = await resp.text();
      log(`Replication to ${peerId} returned ${resp.status}: ${text}`);
    } catch (err) {
      log(`Replication to ${peerId} failed (attempt ${attempt + 1}/3): ${err.message}`);
    }
    if (attempt < 2) await new Promise((r) => setTimeout(r, 1000 * (2 ** attempt)));
  }
  return { ok: false, peer: peerId, error: "failed after 3 attempts" };
}

// ─── Heartbeat Monitor ─────────────────────────────────────────────

setTimeout(() => {
  setInterval(async () => {
    if (state.isPromoted || state.electionInProgress || Date.now() < state.electionCooldownUntil) return;
    const elapsed = Date.now() - state.lastHeartbeat;
    if (elapsed > HEARTBEAT_TIMEOUT) {
      if (await currentMasterIsReachable()) return;
      state.missedHeartbeats += 1;
      if (state.missedHeartbeats < MISSED_HEARTBEATS_BEFORE_ELECTION) {
        log(`Master heartbeat missing for ${Math.round(elapsed / 1000)}s `
          + `(${state.missedHeartbeats}/${MISSED_HEARTBEATS_BEFORE_ELECTION}); waiting`);
        return;
      }
      log(`Master heartbeat timeout confirmed (${Math.round(elapsed / 1000)}s). Starting election...`);
      startElection();
    }
  }, HEARTBEAT_CHECK_INTERVAL);
}, STARTUP_GRACE_PERIOD);

async function currentMasterIsReachable() {
  const masterUrl = state.currentMasterUrl;
  const masterId = state.currentMasterId;
  const currentTerm = state.currentTerm;
  if (!masterUrl || masterId === WORKER_ID) return false;
  try {
    const resp = await fetch(`${masterUrl}/health`, { signal: AbortSignal.timeout(MASTER_PROBE_TIMEOUT) });
    if (!resp.ok) return false;
    const data = await resp.json();
    const role = String(data.role || "");
    const remoteTerm = Number(data.term || 0);
    if (remoteTerm >= currentTerm && (role.includes("master") || role.includes("gateway") || role.includes("api-gateway"))) {
      state.currentTerm = Math.max(state.currentTerm, remoteTerm);
      state.lastHeartbeat = Date.now();
      state.missedHeartbeats = 0;
      state.electionCooldownUntil = Date.now() + ELECTION_COOLDOWN;
      log(`Current master is reachable at ${masterUrl}; election suppressed`);
      return true;
    }
  } catch {
    return false;
  }
  return false;
}

// ─── Bully Election ───────────────────────────────────────────────

async function startElection() {
  if (state.electionInProgress || state.isPromoted) return;
  state.electionInProgress = true;

  const myPriority = SHARDS.indexOf(WORKER_ID);
  let higherAlive = false;

  for (const [peerId, peerUrl] of Object.entries(KNOWN_PEERS)) {
    const peerPriority = SHARDS.indexOf(peerId);
    if (peerPriority <= myPriority) continue;
    try {
      const body = JSON.stringify({ candidate: WORKER_ID });
      const resp = await fetch(`${peerUrl}/election`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Master-Hash": signBody(body),
        },
        body,
        signal: AbortSignal.timeout(ELECTION_TIMEOUT),
      });
      if (resp.ok) {
        higherAlive = true;
        log(`Higher-priority ${peerId} is alive — deferring election`);
      }
    } catch {
      log(`Higher-priority ${peerId} is unreachable`);
    }
  }

  if (higherAlive) {
    state.electionInProgress = false;
    state.electionCooldownUntil = Date.now() + ELECTION_COOLDOWN;
    await new Promise((r) => setTimeout(r, ELECTION_TIMEOUT + 2000));
    return;
  }

  promoteSelf();
}

function promoteSelf() {
  state.currentTerm += 1;
  state.isPromoted = true;
  state.currentMasterUrl = WORKER_URL;
  state.currentMasterId = WORKER_ID;
  state.lastHeartbeat = Date.now();
  state.missedHeartbeats = 0;
  state.electionCooldownUntil = Date.now() + ELECTION_COOLDOWN;
  state.electionInProgress = false;

  log(`PROMOTED to gateway with term ${state.currentTerm}`);

  // Notify peers.
  for (const [peerId, peerUrl] of Object.entries(KNOWN_PEERS)) {
    const payload = { master_id: WORKER_ID, master_url: WORKER_URL, term: state.currentTerm };
    const body = JSON.stringify(payload);
    fetch(`${peerUrl}/new-master`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Master-Hash": signBody(body),
      },
      body,
      signal: AbortSignal.timeout(5000),
    }).then(() => log(`Notified ${peerId} about promotion`))
      .catch((e) => log(`Could not notify ${peerId}: ${e.message}`));
  }

  // Start heartbeat loop.
  promotedHeartbeatLoop();
}

function promotedHeartbeatLoop() {
  const iv = setInterval(() => {
    if (!state.isPromoted) { clearInterval(iv); return; }
    for (const peerUrl of Object.values(KNOWN_PEERS)) {
      const payload = { term: state.currentTerm, master_id: WORKER_ID, master_url: WORKER_URL };
      const body = JSON.stringify(payload);
      fetch(`${peerUrl}/heartbeat`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Master-Hash": signBody(body),
          "X-Master-Term": String(state.currentTerm),
        },
        body,
      }).catch(() => { });
    }
  }, 3000);
}

// ─── Master Registration ───────────────────────────────────────────

async function registerWithMaster() {
  await new Promise((r) => setTimeout(r, 2000));
  for (let attempt = 0; attempt < 10; attempt++) {
    try {
      const body = JSON.stringify({ id: WORKER_ID, url: WORKER_URL });
      const resp = await fetch(`${MASTER_URL}/register`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body,
        signal: AbortSignal.timeout(5000),
      });
      if (resp.ok) {
        const data = await resp.json();
        state.currentTerm = Number(data.term || state.currentTerm);
        state.lastHeartbeat = Date.now();
        state.missedHeartbeats = 0;
        state.electionCooldownUntil = Date.now() + ELECTION_COOLDOWN;
        log(`Registered with master (term ${data.term})`);
        return;
      }
    } catch (e) {
      log(`Registration attempt ${attempt + 1} failed: ${e.message}`);
    }
    await new Promise((r) => setTimeout(r, 3000));
  }
  log("Could not register with master — will rely on heartbeat or election");
}

