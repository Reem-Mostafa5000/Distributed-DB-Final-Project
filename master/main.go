package main

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ────────────────────────────────────────────────────────────────────
// Configuration
// ────────────────────────────────────────────────────────────────────

var masterPort = getEnv("MASTER_PORT", "8000")
var masterURL = getEnv("MASTER_URL", "http://localhost:"+masterPort)
var workerSecret = getEnv("MASTER_WORKER_SECRET", "distributed-demo-secret")
var bankSQLPath = getEnv("BANK_SQL_PATH", "../storage/bank_row_by_row.sql")

// Default worker URLs — workers also register dynamically on startup.
var defaultWorkerURLs = map[string]string{
	"worker1": getEnv("PYTHON_WORKER_URL", ""),
	"worker2": getEnv("NODE_WORKER_URL", ""),
}

const (
	ownerColumn       = "__owner_shard"
	heartbeatInterval = 3 * time.Second
	heartbeatTimeout  = 15 * time.Second
	httpTimeout       = 30 * time.Second
	deadAfterMisses   = 3
	maxRetries        = 3
	termFile          = "master_term.json"
)

var safeName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var sharedTransport = &http.Transport{
	Proxy:                 http.ProxyFromEnvironment,
	MaxIdleConns:          100,
	MaxIdleConnsPerHost:   20,
	IdleConnTimeout:       90 * time.Second,
	TLSHandshakeTimeout:   10 * time.Second,
	ExpectContinueTimeout: 1 * time.Second,
}
var heartbeatHTTPClient = &http.Client{Timeout: heartbeatTimeout, Transport: sharedTransport}
var workerHTTPClient = &http.Client{Timeout: httpTimeout, Transport: sharedTransport}

// Bank table columns — used only during SQL file import.
var bankColumns = []string{
	"id", "name", "national_id", "phone", "email", "gender", "birth_date",
	"city", "address", "account_type", "balance", "created_at",
}

// ────────────────────────────────────────────────────────────────────
// Types
// ────────────────────────────────────────────────────────────────────

type Worker struct {
	ID                string `json:"id"`
	URL               string `json:"url"`
	Alive             bool   `json:"alive"`
	MissedHeartbeats  int    `json:"missed_heartbeats,omitempty"`
	LastHeartbeatUnix int64  `json:"last_heartbeat_unix,omitempty"`
}

type DBRequest struct {
	Table   string           `json:"table"`
	Columns []string         `json:"columns"`
	Record  map[string]any   `json:"record"`
	Records []map[string]any `json:"records"`
	Where   map[string]any   `json:"where"`
}

type WorkerRequest struct {
	Operation  string           `json:"operation"`
	Table      string           `json:"table"`
	Columns    []string         `json:"columns"`
	Record     map[string]any   `json:"record"`
	Records    []map[string]any `json:"records"`
	Where      map[string]any   `json:"where"`
	Limit      int              `json:"limit,omitempty"`
	OwnerShard string           `json:"owner_shard,omitempty"`
}

type workerWriteResponse struct {
	Message string `json:"message"`
	Rows    int64  `json:"rows"`
}

// ────────────────────────────────────────────────────────────────────
// Cluster State — Metadata Only
//
// The master stores NO actual database rows. It holds only:
//   - catalog  : table name → column list (schema registry)
//   - workers  : registered worker nodes
//   - term     : current leadership epoch for split-brain prevention
// ────────────────────────────────────────────────────────────────────

type Cluster struct {
	mu      sync.RWMutex
	Term    int64               `json:"term"`
	Workers map[string]*Worker  `json:"workers"`
	Catalog map[string][]string `json:"catalog"`
}

var cluster = &Cluster{
	Term:    1,
	Workers: make(map[string]*Worker),
	Catalog: make(map[string][]string),
}

func init() {
	for id, url := range defaultWorkerURLs {
		cluster.Workers[id] = &Worker{ID: id, URL: url, Alive: false}
	}
}

// ────────────────────────────────────────────────────────────────────
// Main
// ────────────────────────────────────────────────────────────────────

func main() {
	loadTerm()

	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/cluster-info", clusterInfoHandler)
	http.HandleFunc("/register", registerHandler)
	http.HandleFunc("/import-bank", importBankHandler)
	http.HandleFunc("/create-table", createTableHandler)
	http.HandleFunc("/insert", insertHandler)
	http.HandleFunc("/select", selectHandler)
	http.HandleFunc("/update", updateHandler)
	http.HandleFunc("/delete", deleteHandler)
	http.HandleFunc("/drop-db", dropDBHandler)

	go heartbeatLoop()

	log.Printf("Master API gateway on :%s (term %d)", masterPort, cluster.Term)
	log.Fatal(http.ListenAndServe(":"+masterPort, nil))
}

// ────────────────────────────────────────────────────────────────────
// HTTP Handlers
// ────────────────────────────────────────────────────────────────────

func healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		errorJSON(w, "use GET", http.StatusMethodNotAllowed)
		return
	}
	cluster.mu.RLock()
	defer cluster.mu.RUnlock()
	writeJSON(w, map[string]any{
		"node":    "master",
		"role":    "api-gateway / coordinator / reducer",
		"term":    cluster.Term,
		"workers": workerList(),
	})
}

func clusterInfoHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		errorJSON(w, "use GET", http.StatusMethodNotAllowed)
		return
	}
	cluster.mu.RLock()
	defer cluster.mu.RUnlock()
	writeJSON(w, map[string]any{
		"role":    "master",
		"term":    cluster.Term,
		"workers": workerList(),
		"catalog": cluster.Catalog,
		"shards":  shardNames(),
	})
}

func registerHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorJSON(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	var reg struct {
		ID  string `json:"id"`
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&reg); err != nil || reg.ID == "" || reg.URL == "" {
		errorJSON(w, "id and url are required", http.StatusBadRequest)
		return
	}
	cluster.mu.Lock()
	cluster.Workers[reg.ID] = &Worker{
		ID:                reg.ID,
		URL:               reg.URL,
		Alive:             true,
		MissedHeartbeats:  0,
		LastHeartbeatUnix: time.Now().Unix(),
	}
	cluster.mu.Unlock()
	log.Printf("Worker registered: %s at %s", reg.ID, reg.URL)
	writeJSON(w, map[string]any{"message": "registered", "term": cluster.Term})
}

func createTableHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorJSON(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	req, ok := readRequest(w, r)
	if !ok {
		return
	}
	if !valid(req.Table) || len(req.Columns) == 0 {
		errorJSON(w, "table and columns are required", http.StatusBadRequest)
		return
	}
	for _, col := range req.Columns {
		if !valid(col) {
			errorJSON(w, "invalid column name: "+col, http.StatusBadRequest)
			return
		}
	}
	// Store schema in master catalog (metadata only).
	cluster.mu.Lock()
	cluster.Catalog[req.Table] = req.Columns
	cluster.mu.Unlock()
	// Distribute schema to all workers.
	writeJSON(w, map[string]any{
		"message":     "table created through master gateway",
		"shards":      shardNames(),
		"replication": replicate("create-table", req),
	})
}

func importBankHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorJSON(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	count, err := importBank()
	if err != nil {
		errorJSON(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{
		"message": "bank dataset partitioned and replicated",
		"rows":    count,
		"table":   "client",
		"shards":  shardNames(),
	})
}

func insertHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		errorJSON(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	req, ok := readRequest(w, r)
	if !ok {
		return
	}
	owner := ownerForRecord(req.Record)
	req.Record = withOwner(req.Record, owner)
	rows, err := executePrimary("insert", req, owner)
	if err != nil {
		errorJSON(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{
		"message":     "record inserted through master gateway",
		"owner_shard": owner,
		"rows":        rows,
		"replication": replicate("insert", req),
	})
}

func selectHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		errorJSON(w, "use GET", http.StatusMethodNotAllowed)
		return
	}
	table := r.URL.Query().Get("table")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	where := map[string]any{}
	for key, values := range r.URL.Query() {
		if key != "table" && key != "limit" && len(values) > 0 {
			where[key] = values[0]
		}
	}
	rows, err := coordinatedSelect(table, where, limit)
	if err != nil {
		errorJSON(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, rows)
}

func updateHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		errorJSON(w, "use PUT", http.StatusMethodNotAllowed)
		return
	}
	req, ok := readRequest(w, r)
	if !ok {
		return
	}
	if _, changesID := req.Record["id"]; changesID {
		errorJSON(w, "id updates are not supported because id is the shard key", http.StatusBadRequest)
		return
	}
	rows, err := executeWrite("update", req)
	if err != nil {
		errorJSON(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{
		"message":     "record updated through master gateway",
		"rows":        rows,
		"replication": replicate("update", req),
	})
}

func deleteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		errorJSON(w, "use DELETE", http.StatusMethodNotAllowed)
		return
	}
	req, ok := readRequest(w, r)
	if !ok {
		return
	}
	rows, err := executeWrite("delete", req)
	if err != nil {
		errorJSON(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{
		"message":     "record deleted through master gateway",
		"rows":        rows,
		"replication": replicate("delete", req),
	})
}

func dropDBHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		errorJSON(w, "use DELETE", http.StatusMethodNotAllowed)
		return
	}
	cluster.mu.Lock()
	cluster.Catalog = make(map[string][]string)
	cluster.mu.Unlock()
	writeJSON(w, map[string]any{
		"message":     "database dropped through master gateway",
		"replication": replicate("drop-db", DBRequest{}),
	})
}

// ────────────────────────────────────────────────────────────────────
// Coordinator Logic
// ────────────────────────────────────────────────────────────────────

// coordinatedSelect queries all workers CONCURRENTLY and reduces the
// results into one logical response the client sees as a single DB.
func coordinatedSelect(table string, where map[string]any, limit int) ([]map[string]any, error) {
	if !valid(table) {
		return nil, fmt.Errorf("table is required")
	}
	// Optimisation: if the shard key is known, route to one worker.
	if key, ok := shardKeyFromWhere(where); ok {
		owner := shardForKey(key)
		worker, found := aliveWorker(owner)
		if !found {
			return nil, fmt.Errorf("shard owner %s is not available", owner)
		}
		return queryWorker(*worker, table, where, limit, owner)
	}
	// Fan-out to all workers concurrently using goroutines.
	workers := aliveWorkers()
	if len(workers) == 0 {
		return nil, fmt.Errorf("no workers available")
	}
	type result struct {
		rows []map[string]any
		err  error
	}
	ch := make(chan result, len(workers))
	for _, w := range workers {
		go func(wk *Worker) {
			rows, err := queryWorker(*wk, table, where, limit, wk.ID)
			ch <- result{rows, err}
		}(w)
	}
	var allRows []map[string]any
	for range workers {
		res := <-ch
		if res.err != nil {
			return nil, res.err
		}
		allRows = append(allRows, res.rows...)
	}
	sortRows(allRows)
	if len(allRows) > limit {
		allRows = allRows[:limit]
	}
	return allRows, nil
}

func queryWorker(worker Worker, table string, where map[string]any, limit int, owner string) ([]map[string]any, error) {
	var rows []map[string]any
	payload := WorkerRequest{
		Operation:  "select",
		Table:      table,
		Where:      where,
		Limit:      limit,
		OwnerShard: owner,
	}
	if err := postSigned(worker, "/query", payload, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

// executeWrite routes a write to the correct shard owner(s).
func executeWrite(operation string, req DBRequest) (int64, error) {
	if key, ok := shardKeyFromWhere(req.Where); ok {
		return executePrimary(operation, req, shardForKey(key))
	}
	// Broad update/delete without shard key → broadcast to all workers.
	if operation != "update" && operation != "delete" {
		return 0, fmt.Errorf("write requires a shard key")
	}
	var total int64
	for _, w := range aliveWorkers() {
		var out workerWriteResponse
		payload := workerPayload(operation, req, w.ID)
		if err := postSigned(*w, "/execute", payload, &out); err != nil {
			return total, err
		}
		total += out.Rows
	}
	return total, nil
}

// executePrimary sends a write to the shard-owner worker.
func executePrimary(operation string, req DBRequest, owner string) (int64, error) {
	worker, found := aliveWorker(owner)
	if !found {
		return 0, fmt.Errorf("shard owner %s is not available", owner)
	}
	var out workerWriteResponse
	payload := workerPayload(operation, req, owner)
	if operation == "insert" {
		payload.Record = withOwner(req.Record, owner)
	}
	if err := postSigned(*worker, "/execute", payload, &out); err != nil {
		return 0, err
	}
	if out.Rows == 0 && operation == "insert" {
		return 1, nil
	}
	return out.Rows, nil
}

// ────────────────────────────────────────────────────────────────────
// Replication — Concurrent with Retry
//
// Every write is replicated to ALL workers using goroutines so that
// replication runs in parallel, not sequentially. Failed attempts
// are retried with exponential backoff (1 s → 2 s → 4 s).
// ────────────────────────────────────────────────────────────────────

func replicate(operation string, req DBRequest) []map[string]any {
	payload := workerPayload(operation, req, "")
	workers := aliveWorkers()
	results := make([]map[string]any, 0, len(workers))
	resultCh := make(chan map[string]any, len(workers))
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(wk *Worker) {
			defer wg.Done()
			result := map[string]any{"worker": wk.ID, "url": wk.URL}
			err := replicateWithRetry(*wk, "/replicate", payload)
			result["ok"] = err == nil
			if err != nil {
				result["error"] = err.Error()
			}
			resultCh <- result
		}(w)
	}
	wg.Wait()
	close(resultCh)
	for r := range resultCh {
		results = append(results, r)
	}
	sort.Slice(results, func(i, j int) bool {
		return fmt.Sprint(results[i]["worker"]) < fmt.Sprint(results[j]["worker"])
	})
	return results
}

func replicateWithRetry(worker Worker, path string, payload WorkerRequest) error {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		var out map[string]any
		lastErr = postSigned(worker, path, payload, &out)
		if lastErr == nil {
			return nil
		}
		backoff := time.Duration(1<<uint(attempt)) * time.Second
		log.Printf("Replication to %s failed (attempt %d/%d): %v — retrying in %v",
			worker.ID, attempt+1, maxRetries, lastErr, backoff)
		time.Sleep(backoff)
	}
	log.Printf("Replication to %s failed after %d attempts: %v", worker.ID, maxRetries, lastErr)
	return lastErr
}

// ────────────────────────────────────────────────────────────────────
// Bank Import
//
// The master reads the SQL file, assigns each row to a shard, and
// sends ALL data to ALL workers. The master itself stores NOTHING —
// only the catalog entry (table name + column list).
// ────────────────────────────────────────────────────────────────────

func importBank() (int, error) {
	records := loadBankRowsOnly()
	if len(records) == 0 {
		return 0, fmt.Errorf("no bank rows found in %s", bankSQLPath)
	}
	// Update master catalog (metadata only).
	cluster.mu.Lock()
	cluster.Catalog["client"] = bankColumns
	cluster.mu.Unlock()
	// Assign each row a shard owner.
	owned := make([]map[string]any, 0, len(records))
	for _, rec := range records {
		owner := ownerForRecord(rec)
		owned = append(owned, withOwner(rec, owner))
	}
	// Distribute all rows to all workers via replace-table replication.
	const batchSize = 500
	total := len(owned)

	for start := 0; start < total; start += batchSize {
		end := start + batchSize
		if end > total {
			end = total
		}

		op := "append-table"
		if start == 0 {
			op = "replace-table"
		}

		batch := owned[start:end]
		req := DBRequest{Table: "client", Columns: bankColumns, Records: batch}
		replication := replicate(op, req)

		for _, result := range replication {
			if ok, _ := result["ok"].(bool); !ok {
				log.Printf("Bank import replication warning (batch %d-%d): %v", start, end, result)
			}
		}
	}
	return len(records), nil
}

func loadBankRowsOnly() []map[string]any {
	file, err := os.Open(bankSQLPath)
	if err != nil {
		log.Println("cannot open bank SQL:", err)
		return nil
	}
	defer file.Close()
	var rows []map[string]any
	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 2*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "INSERT INTO client") {
			continue
		}
		start := strings.Index(line, " VALUES (")
		end := strings.LastIndex(line, ");")
		if start < 0 || end < 0 {
			continue
		}
		values := parseSQLValues(line[start+9 : end])
		if len(values) != 11 {
			continue
		}
		rec := map[string]any{"id": strconv.Itoa(len(rows) + 1)}
		for i, col := range bankColumns[1:] {
			rec[col] = values[i]
		}
		rows = append(rows, rec)
	}
	return rows
}

func parseSQLValues(text string) []string {
	var values []string
	var current strings.Builder
	inQuote := false
	for i := 0; i < len(text); i++ {
		ch := text[i]
		if ch == '\'' {
			if inQuote && i+1 < len(text) && text[i+1] == '\'' {
				current.WriteByte('\'')
				i++
			} else {
				inQuote = !inQuote
			}
			continue
		}
		if ch == ',' && !inQuote {
			values = append(values, strings.TrimSpace(current.String()))
			current.Reset()
			continue
		}
		current.WriteByte(ch)
	}
	values = append(values, strings.TrimSpace(current.String()))
	return values
}

// ────────────────────────────────────────────────────────────────────
// Sharding — FNV-1a mod len(workers)
//
// Data is partitioned across worker nodes ONLY. The master never
// owns a shard. Shard list: ["worker1", "worker2"].
// ────────────────────────────────────────────────────────────────────

func shardNames() []string {
	cluster.mu.RLock()
	defer cluster.mu.RUnlock()
	names := make([]string, 0, len(cluster.Workers))
	for id := range cluster.Workers {
		names = append(names, id)
	}
	sort.Strings(names)
	return names
}

func shardForKey(key string) string {
	shards := shardNames()
	if len(shards) == 0 {
		return ""
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return shards[int(h.Sum32())%len(shards)]
}

func ownerForRecord(record map[string]any) string {
	if key, ok := shardKeyFromRecord(record); ok {
		return shardForKey(key)
	}
	body, _ := json.Marshal(record)
	return shardForKey(string(body))
}

func shardKeyFromRecord(record map[string]any) (string, bool) {
	if record == nil {
		return "", false
	}
	if v, ok := record["id"]; ok {
		return fmt.Sprint(v), true
	}
	return "", false
}

func shardKeyFromWhere(where map[string]any) (string, bool) {
	if where == nil {
		return "", false
	}
	if v, ok := where["id"]; ok {
		return fmt.Sprint(v), true
	}
	return "", false
}

// ────────────────────────────────────────────────────────────────────
// Heartbeat System
//
// The master sends a heartbeat to every registered worker every 3 s.
// Each heartbeat carries the current term so workers can detect stale
// masters. Workers that fail to respond are marked as not alive.
// ────────────────────────────────────────────────────────────────────

func heartbeatLoop() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for range ticker.C {
		cluster.mu.RLock()
		snapshot := make([]*Worker, 0, len(cluster.Workers))
		for _, w := range cluster.Workers {
			snapshot = append(snapshot, w)
		}
		term := cluster.Term
		cluster.mu.RUnlock()
		for _, w := range snapshot {
			go sendHeartbeat(w, term)
		}
	}
}

func sendHeartbeat(w *Worker, term int64) {
	payload := map[string]any{
		"term":       term,
		"master_id":  "master",
		"master_url": masterURL,
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, w.URL+"/heartbeat", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Master-Hash", signBody(body))
	req.Header.Set("X-Master-Term", strconv.FormatInt(term, 10))
	resp, err := heartbeatHTTPClient.Do(req)
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	if err != nil {
		w.MissedHeartbeats++
		if w.MissedHeartbeats >= deadAfterMisses {
			if w.Alive {
				log.Printf("Heartbeat to %s failed %d times; marking unavailable: %v",
					w.ID, w.MissedHeartbeats, err)
			}
			w.Alive = false
		} else {
			log.Printf("Heartbeat to %s failed (%d/%d tolerated): %v",
				w.ID, w.MissedHeartbeats, deadAfterMisses, err)
		}
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		w.Alive = true
		w.MissedHeartbeats = 0
		w.LastHeartbeatUnix = time.Now().Unix()
	} else {
		w.MissedHeartbeats++
		if w.MissedHeartbeats >= deadAfterMisses {
			w.Alive = false
		}
		log.Printf("Heartbeat to %s returned %d (%d/%d tolerated)",
			w.ID, resp.StatusCode, w.MissedHeartbeats, deadAfterMisses)
	}
}

// ────────────────────────────────────────────────────────────────────
// Signed Worker Communication
//
// Every request from master → worker carries two security headers:
//   X-Master-Hash : HMAC-SHA256 of the body
//   X-Master-Term : current leadership epoch
// Workers reject requests with an invalid hash or a stale term.
// ────────────────────────────────────────────────────────────────────

func postSigned(worker Worker, path string, payload WorkerRequest, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, worker.URL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Master-Hash", signBody(body))
	cluster.mu.RLock()
	req.Header.Set("X-Master-Term", strconv.FormatInt(cluster.Term, 10))
	cluster.mu.RUnlock()
	resp, err := workerHTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s returned %d: %s", worker.ID, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if out == nil || len(respBody) == 0 {
		return nil
	}
	return json.Unmarshal(respBody, out)
}

func signBody(body []byte) string {
	mac := hmac.New(sha256.New, []byte(workerSecret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// ────────────────────────────────────────────────────────────────────
// Term Persistence
// ────────────────────────────────────────────────────────────────────

func loadTerm() {
	data, err := os.ReadFile(termFile)
	if err != nil {
		cluster.Term = 1
		return
	}
	var saved struct {
		Term int64 `json:"term"`
	}
	if err := json.Unmarshal(data, &saved); err == nil && saved.Term > 0 {
		cluster.Term = saved.Term
	}
}

func saveTerm() {
	data, _ := json.Marshal(map[string]int64{"term": cluster.Term})
	_ = os.WriteFile(termFile, data, 0644)
}

// ────────────────────────────────────────────────────────────────────
// Utilities
// ────────────────────────────────────────────────────────────────────

func workerList() []Worker {
	list := make([]Worker, 0, len(cluster.Workers))
	for _, w := range cluster.Workers {
		list = append(list, *w)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

func aliveWorkers() []*Worker {
	cluster.mu.RLock()
	defer cluster.mu.RUnlock()
	var out []*Worker
	for _, w := range cluster.Workers {
		if w.Alive {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func aliveWorker(id string) (*Worker, bool) {
	cluster.mu.RLock()
	defer cluster.mu.RUnlock()
	w, ok := cluster.Workers[id]
	if !ok || !w.Alive {
		return nil, false
	}
	return w, true
}

func workerPayload(operation string, req DBRequest, owner string) WorkerRequest {
	return WorkerRequest{
		Operation:  operation,
		Table:      req.Table,
		Columns:    req.Columns,
		Record:     req.Record,
		Records:    req.Records,
		Where:      req.Where,
		OwnerShard: owner,
	}
}

func withOwner(record map[string]any, owner string) map[string]any {
	out := map[string]any{}
	for k, v := range record {
		if k != ownerColumn {
			out[k] = v
		}
	}
	out[ownerColumn] = owner
	return out
}

func sortRows(rows []map[string]any) {
	sort.SliceStable(rows, func(i, j int) bool {
		left, lok := rows[i]["id"]
		right, rok := rows[j]["id"]
		if lok && rok {
			li, le := strconv.Atoi(fmt.Sprint(left))
			ri, re := strconv.Atoi(fmt.Sprint(right))
			if le == nil && re == nil {
				return li < ri
			}
		}
		return fmt.Sprint(left) < fmt.Sprint(right)
	})
}

func readRequest(w http.ResponseWriter, r *http.Request) (DBRequest, bool) {
	var req DBRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		errorJSON(w, "invalid JSON body", http.StatusBadRequest)
		return req, false
	}
	return req, true
}

func writeJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

func errorJSON(w http.ResponseWriter, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": message})
}

func valid(name string) bool { return safeName.MatchString(name) }

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
