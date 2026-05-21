# Distributed Bank Database System

A distributed database system for banking data, built with three
independent nodes communicating over HTTP. Each node uses a different
technology stack to demonstrate heterogeneous distributed computing.

```text
                 Streamlit GUI
                     :8501
                       |
                       v
               Go Master Node           ← metadata-only coordinator
                    :8000
               /             \
              /               \
             v                 v
  Python Flask Worker     Node.js Worker
        :8001                :8002
     [worker1.db]         [worker2.db]   ← actual data lives here
```

## Key Architecture Principles

- **Master stores NO data** — only metadata, catalog, shard map, worker registry
- **Workers store ALL data** — each worker holds its primary shard plus replicas
- **Automatic failover** — heartbeats, Bully election, auto-promotion
- **Split-brain prevention** — term/epoch mechanism rejects stale masters
- **Concurrent replication** — goroutines fan out writes in parallel
- **Concurrent reads** — goroutines query all workers simultaneously
- **HMAC-SHA256 signing** — every master→worker request is authenticated

See [ARCHITECTURE.md](ARCHITECTURE.md) for full technical details.

## Folder Structure

```text
master/
  main.go              Go master node (metadata-only coordinator)
  master_term.json     Created automatically; stores leadership term

workers/
  python_worker/
    app.py             Python Flask worker (shard storage + election)
    worker1.db         Created automatically

  node_worker/
    server.js          Node.js Express worker (shard storage + election)
    worker2.db         Created automatically

gui/
  app.py               Streamlit GUI (auto-discovers active master)

storage/
  bank_row_by_row.sql  Bank dataset (3000 client rows)
```

## Ports

| Node | Default Port | Environment Variable |
|------|-------------|---------------------|
| GUI | 8501 | — |
| Go master | 8000 | `MASTER_PORT` |
| Python worker | 8001 | `PYTHON_WORKER_PORT` |
| Node worker | 8002 | `NODE_WORKER_PORT` |

## Setup and Run Locally

**Terminal 1 — Python worker:**

```powershell
cd workers\python_worker
python -m pip install -r requirements.txt
python app.py
```

**Terminal 2 — Node worker:**

```powershell
cd workers\node_worker
npm install
npm start
```

Requires Node 24+ (uses `node:sqlite`).

**Terminal 3 — Go master:**

```powershell
cd master
go run .
```

**Terminal 4 — Streamlit GUI:**

```powershell
python -m pip install streamlit requests
streamlit run gui\app.py
```

## Run Across Three Laptops

**Laptop 2 (Python worker):**

```powershell
$env:WORKER_URL="http://192.168.1.22:8001"
$env:MASTER_URL="http://192.168.1.21:8000"
$env:NODE_WORKER_URL="http://192.168.1.23:8002"
$env:MASTER_WORKER_SECRET="change-this-shared-secret"
cd workers\python_worker
python app.py
```

**Laptop 3 (Node worker):**

```powershell
$env:WORKER_URL="http://192.168.1.23:8002"
$env:MASTER_URL="http://192.168.1.21:8000"
$env:PYTHON_WORKER_URL="http://192.168.1.22:8001"
$env:MASTER_WORKER_SECRET="change-this-shared-secret"
cd workers\node_worker
npm start
```

**Laptop 1 (Master + GUI):**

```powershell
$env:MASTER_URL="http://192.168.1.21:8000"
$env:PYTHON_WORKER_URL="http://192.168.1.22:8001"
$env:NODE_WORKER_URL="http://192.168.1.23:8002"
$env:MASTER_WORKER_SECRET="change-this-shared-secret"
cd master
go run .
```

```powershell
$env:MASTER_URL="http://192.168.1.21:8000"
$env:PYTHON_WORKER_URL="http://192.168.1.22:8001"
$env:NODE_WORKER_URL="http://192.168.1.23:8002"
streamlit run gui\app.py
```

## API Endpoints

### Master (public)

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Master health + worker list |
| GET | `/cluster-info` | Full cluster state, catalog, shards |
| POST | `/register` | Workers register dynamically |
| POST | `/import-bank` | Import bank SQL dataset |
| POST | `/create-table` | Create a new table |
| POST | `/insert` | Insert a record |
| GET | `/select` | Query records |
| PUT | `/update` | Update records |
| DELETE | `/delete` | Delete records |
| DELETE | `/drop-db` | Drop all tables |

### Workers (internal — require HMAC signature)

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Worker health (public) |
| POST | `/execute` | Primary shard write |
| POST | `/replicate` | Replication write |
| POST | `/query` | Shard read |
| POST | `/heartbeat` | Health check from master |
| POST | `/election` | Bully election message |
| POST | `/new-master` | Election result notification |

Workers expose gateway CRUD endpoints only when promoted after master failure.

## Replication Flow

1. GUI sends `POST /insert` to the master.
2. Master hashes the ID and picks `worker1` or `worker2` as the shard owner.
3. Master sends a signed `POST /execute` to the owner.
4. Master sends signed `POST /replicate` to ALL workers **concurrently** (goroutines).
5. Each worker verifies the HMAC signature and term before executing.
6. Future selects go through the master, which queries workers concurrently and reduces.

## Fault Tolerance

### Heartbeat

The master sends a heartbeat to every worker every 3 seconds carrying the
current term. Workers that don't respond are marked as not alive.

### Automatic Failover

If a worker doesn't receive a heartbeat for 10 seconds:

1. It starts a **Bully election** — sends `/election` to higher-priority peers.
2. If no higher peer responds, it promotes itself with `term + 1`.
3. It notifies remaining peers via `/new-master`.
4. It starts acting as the gateway and sending heartbeats.
5. The GUI auto-discovers the new gateway.

### Split-Brain Prevention

Every request carries an `X-Master-Term` header. Workers reject requests
from a master whose term is lower than the last seen term. This prevents
a recovered old master from issuing stale commands.

## Curl Examples

Import the bank dataset:

```powershell
curl.exe -X POST http://localhost:8000/import-bank
```

Select first 10 clients:

```powershell
curl.exe "http://localhost:8000/select?table=client&limit=10"
```

Insert a new client:

```powershell
curl.exe -X POST http://localhost:8000/insert -H "Content-Type: application/json" -d "{\"table\":\"client\",\"record\":{\"id\":\"3001\",\"name\":\"Demo Client\",\"national_id\":\"12345678901234\",\"phone\":\"01000000000\",\"email\":\"demo@example.com\",\"gender\":\"Male\",\"birth_date\":\"2000-01-01\",\"city\":\"Cairo\",\"address\":\"Demo Address\",\"account_type\":\"Savings\",\"balance\":\"1000.00\",\"created_at\":\"2026-05-20\"}}"
```

Direct worker access is rejected:

```powershell
curl.exe "http://localhost:8001/select?table=client&limit=10"
# Returns 403
```

Check cluster status:

```powershell
curl.exe http://localhost:8000/cluster-info
```

## Demo Walkthrough

1. Start Python worker.
2. Start Node worker.
3. Start Go master.
4. Start Streamlit GUI.
5. Check sidebar — both workers should show 🟢.
6. Click **Import / Reset Bank Dataset**.
7. Select clients from `client` table.
8. Filter by `city=Cairo`.
9. Insert a new demo client.
10. Update that client's balance.
11. Delete that client.
12. Try a worker URL directly — confirm it returns 403.
13. **Failover demo**: Stop the master (Ctrl+C).
14. Wait 10-15 seconds — one worker auto-promotes.
15. Click 🔄 Refresh Cluster in the GUI sidebar.
16. Confirm CRUD still works through the promoted worker.
17. Restart the master — workers reject its stale term.
