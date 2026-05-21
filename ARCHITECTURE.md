# Architecture — Distributed Bank Database

## System Overview

```text
                 Streamlit GUI
                     :8501
                       |
                       v
               Go Master Node           ← metadata-only (NO data)
                    :8000
               /             \
              /               \
             v                 v
  Python Flask Worker     Node.js Worker
        :8001                :8002
     [worker1.db]         [worker2.db]     ← actual data lives here
```

The system uses **3 independent nodes** communicating over HTTP, each
implemented in a different technology stack:

| Node | Technology | Role | Stores Data? |
|------|-----------|------|-------------|
| Master | Go 1.24 | API Gateway, Coordinator, Reducer | **No** — metadata only |
| Worker 1 | Python 3 + Flask | Shard execution, storage | **Yes** — `worker1.db` |
| Worker 2 | Node.js 24 + Express | Shard execution, storage | **Yes** — `worker2.db` |

---

## Master Responsibilities

The master is a **metadata-only coordinator**. It stores:

- **Catalog**: table names and their column schemas
- **Worker registry**: registered worker IDs and URLs
- **Term/epoch**: current leadership term for split-brain prevention

The master does **NOT** store any client/bank data.

### API Gateway

All client requests (GUI, curl) go through the master. Workers reject
direct client access with HTTP 403.

### Coordinator

The master decides which worker owns each record using consistent
shard routing: `worker = shards[FNV1a(id) % 2]`.

### Reducer

For SELECT queries without a shard key, the master fans out to all
workers **concurrently** (using goroutines), collects partial results,
sorts them by ID, and returns one unified response.

### Heartbeat Manager

The master sends a heartbeat to each worker every 3 seconds. Workers
that fail to respond are marked as not alive.

---

## Worker Responsibilities

Workers are the **actual storage and execution nodes**.

- Execute CRUD operations on their local SQLite database
- Hold both primary shard data and replicated copies
- Validate HMAC signatures and term/epoch on every request
- Participate in leader election when master fails
- Auto-promote to gateway if elected

### Shard Ownership

Each row has an `__owner_shard` column marking which worker is the
primary owner. Workers store **all** data (their own shard plus
replicated copies), but when the master queries a worker for its shard,
the worker returns only rows where `__owner_shard` matches.

---

## Sharding Strategy

```text
Shards: ["worker1", "worker2"]
Algorithm: FNV-1a 32-bit hash
Formula: shard = shards[FNV1a(record.id) % 2]
```

The same FNV-1a implementation exists in Go, Python, and Node.js to
ensure all nodes produce identical shard assignments.

### Write Routing

1. Client sends `POST /insert` to master
2. Master computes `owner = FNV1a(id) % 2`
3. Master sends signed `POST /execute` to the owner worker
4. Master sends signed `POST /replicate` to **all** workers concurrently

### Read Routing

1. Client sends `GET /select` to master
2. If `id` is specified: master queries only the owner worker
3. If no `id`: master queries all workers concurrently (goroutines),
   then merges and sorts the results

---

## Replication Flow

```text
Client → Master
              ├── POST /execute to shard owner (primary write)
              └── goroutines:
                    ├── POST /replicate to worker1
                    └── POST /replicate to worker2
```

- Replication runs **concurrently** using Go goroutines
- Failed replications retry 3 times with exponential backoff (1s, 2s, 4s)
- Each replication request carries `X-Master-Hash` (HMAC) and `X-Master-Term`

---

## Fault Tolerance

### Heartbeat System

```text
Master ──heartbeat every 3s──► Worker1
       ──heartbeat every 3s──► Worker2

Each heartbeat carries: { term, master_id, master_url }
```

Workers track the last heartbeat timestamp. If no heartbeat arrives
within 10 seconds, the worker starts a leader election.

### Bully Leader Election

```text
1. Worker detects heartbeat timeout (10s)
2. Worker sends POST /election to all higher-priority peers
3. If a higher peer responds → back off and wait
4. If no higher peer responds → promote self
5. New leader increments term, notifies all peers via POST /new-master
6. New leader starts sending heartbeats to remaining peers
```

Worker priority is determined by index in the shard list:
`worker2 > worker1` (higher index = higher priority).

### Split-Brain Prevention

Every master "reign" has a **term number** (epoch).

- The master includes `X-Master-Term` in every request header
- Workers track the highest term they have seen
- Workers reject requests from a master with a **stale term**
- If the old master recovers, its term is outdated → workers reject it

```text
Old master (term=1) crashes
Worker2 elected (term=2)
Old master recovers, sends request with term=1
Workers reject: "stale term 1 < current term 2"
```

### Promoted Worker Behavior

When a worker becomes the gateway:

- It exposes all CRUD endpoints (`/insert`, `/select`, etc.)
- It executes operations on its local database (which has all data)
- It replicates writes to peer workers
- It sends heartbeats to peers
- It steps down if a valid master with equal/higher term sends a heartbeat

---

## Security

| Layer | Mechanism |
|-------|-----------|
| Request signing | HMAC-SHA256 via `X-Master-Hash` header |
| Term validation | `X-Master-Term` header — rejects stale leaders |
| Timing-safe comparison | `hmac.compare_digest` (Python) / `crypto.timingSafeEqual` (Node) |
| Gateway enforcement | Workers return 403 for direct client CRUD |
| Configurable secret | `MASTER_WORKER_SECRET` environment variable |

---

## Dynamic Table Management

1. Client sends `POST /create-table` with table name and columns
2. Master stores the schema in its in-memory catalog
3. Master distributes the schema to all workers via replication
4. Workers create the table in their local SQLite databases

The master acts as the **schema controller**; workers are execution nodes.

---

## Environment Variables

| Variable | Default | Used By |
|----------|---------|---------|
| `MASTER_PORT` | `8000` | Master |
| `MASTER_URL` | `http://localhost:8000` | Master, Workers, GUI |
| `PYTHON_WORKER_URL` | `http://localhost:8001` | Master, Node worker |
| `NODE_WORKER_URL` | `http://localhost:8002` | Master, Python worker |
| `PYTHON_WORKER_PORT` | `8001` | Python worker |
| `NODE_WORKER_PORT` | `8002` | Node worker |
| `WORKER_ID` | `worker1`/`worker2` | Workers |
| `WORKER_URL` | auto | Workers |
| `MASTER_WORKER_SECRET` | `distributed-demo-secret` | All nodes |
| `BANK_SQL_PATH` | `../storage/bank_row_by_row.sql` | Master |

---

## Recovery

If a node restarts after a crash:

1. **Worker recovery**: Worker re-registers with the master via
   `POST /register`. On the next import or write, it receives
   replicated data and catches up.

2. **Master recovery**: If a promoted worker is already active with
   a higher term, the old master's requests are rejected. The system
   continues operating through the promoted worker.

For a full data refresh, run "Import / Reset Bank Dataset" from the GUI.
This re-distributes all data across workers.
