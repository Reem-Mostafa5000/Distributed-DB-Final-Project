"""
Streamlit GUI — Distributed Bank Database
==========================================
Talks to the Go master by default. If the master is unreachable,
automatically discovers and switches to a promoted worker gateway.
Displays live cluster status in the sidebar.
"""

import os

import requests
import streamlit as st

# ─── Configuration ──────────────────────────────────────────────────

DEFAULT_MASTER = os.environ.get("MASTER_URL", "http://192.168.1.143:8000")
NODE_WORKER = os.environ.get("NODE_WORKER_URL", "http://192.168.1.141:8002")
PYTHON_WORKER = os.environ.get("PYTHON_WORKER_URL", "http://192.168.1.142:8001")

MASTERS = [
    DEFAULT_MASTER,
    NODE_WORKER,
    PYTHON_WORKER
]

# ─── Auto-Discovery ─────────────────────────────────────────────

def get_active_master():
    """Try each known master/gateway in order with a short timeout and return the first responding one."""
    for url in MASTERS:
        try:
            resp = requests.get(f"{url}/health", timeout=2)
            if resp.ok:
                data = resp.json()
                role = data.get("role", "")
                if "gateway" in role or "master" in role or "api-gateway" in role:
                    return url
        except requests.RequestException:
            continue
    return DEFAULT_MASTER  # Fallback.

def discover_active_master():
    return get_active_master()

def get_master_url():
    """Return the cached master URL, refreshing on failure."""
    if "master_url" not in st.session_state:
        st.session_state.master_url = discover_active_master()
    return st.session_state.master_url

def safe_request(method, path, **kwargs):
    """Make a request; on connection failure, re-discover the master."""
    url = get_master_url()
    kwargs.setdefault("timeout", 15)
    try:
        return requests.request(method, f"{url}{path}", **kwargs)
    except requests.RequestException:
        # Master may have failed — try rediscovery.
        st.session_state.master_url = discover_active_master()
        url = st.session_state.master_url
        return requests.request(method, f"{url}{path}", **kwargs)

# ─── Page Setup ─────────────────────────────────────────────────────

st.set_page_config(page_title="Bank Distributed DB", layout="wide")
st.title("Bank Distributed Database")
st.caption("Streamlit GUI → Go Master → Python Worker + Node Worker")

# ─── Sidebar: Cluster Status ───────────────────────────────────────

with st.sidebar:
    st.header("Cluster Status")
    master_url = get_master_url()
    st.write(f"**Active Gateway:** `{master_url}`")

    if st.button("🔄 Refresh Cluster"):
        st.session_state.master_url = discover_active_master()
        st.rerun()

    try:
        info = requests.get(f"{master_url}/cluster-info", timeout=3).json()
        st.write(f"**Role:** {info.get('role', 'unknown')}")
        st.write(f"**Term:** {info.get('term', '?')}")
        workers = info.get("workers", [])
        if workers:
            st.subheader("Workers")
            for w in workers:
                if isinstance(w, dict):
                    alive = "🟢" if w.get("alive") else "🔴"
                    st.write(f"{alive} **{w.get('id')}** — {w.get('url')}")
        shards = info.get("shards", [])
        if shards:
            st.write(f"**Shards:** {', '.join(shards)}")
    except Exception:
        try:
            health = requests.get(f"{master_url}/health", timeout=3).json()
            st.write(f"**Role:** {health.get('role', 'unknown')}")
            st.write(f"**Term:** {health.get('term', '?')}")
        except Exception:
            st.error("Cannot reach the cluster")

# ─── Helpers ────────────────────────────────────────────────────────

def show_response(response):
    try:
        data = response.json()
    except ValueError:
        st.error(response.text)
        return
    if response.ok:
        st.success(data.get("message", "Done"))
    else:
        st.error(data.get("error", "Request failed"))
    st.json(data)

def parse_key_value_lines(text):
    record = {}
    for line in text.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            record[key.strip()] = value.strip()
    return record

# ─── Tabs ───────────────────────────────────────────────────────────

tab_import, tab_select, tab_insert, tab_update, tab_delete, tab_table = st.tabs(
    ["Import Bank Data", "Select Clients", "Insert Client",
     "Update Client", "Delete Client", "Create Table"]
)

with tab_import:
    st.subheader("Import the Bank SQL Dataset")
    st.write("Partitions `storage/bank_row_by_row.sql` across workers and replicates.")
    if st.button("Import / Reset Bank Dataset"):
        try:
            show_response(safe_request("POST", "/import-bank", timeout=60))
        except requests.RequestException as e:
            st.error(str(e))

with tab_select:
    st.subheader("Select Bank Clients")
    col1, col2, col3 = st.columns(3)
    with col1:
        filter_column = st.selectbox(
            "Filter column", ["", "id", "city", "account_type", "gender", "name"])
    with col2:
        filter_value = st.text_input("Filter value", value="")
    with col3:
        limit = st.number_input("Rows", min_value=1, max_value=500, value=50)

    if st.button("Select Clients"):
        params = {"table": "client", "limit": limit}
        if filter_column and filter_value:
            params[filter_column] = filter_value
        try:
            resp = safe_request("GET", "/select", params=params, timeout=10)
            data = resp.json()
            if resp.ok:
                st.dataframe(data, use_container_width=True)
            else:
                st.error(data.get("error", "Request failed"))
        except requests.RequestException as e:
            st.error(str(e))

with tab_insert:
    st.subheader("Insert a New Bank Client")
    default_client = """id=3001
name=Demo Client
national_id=12345678901234
phone=01000000000
email=demo.client@example.com
gender=Male
birth_date=2000-01-01
city=Cairo
address=Demo Address, Cairo
account_type=Savings
balance=1000.00
created_at=2026-05-20"""
    record_text = st.text_area("Client fields", value=default_client, height=260)
    if st.button("Insert Client"):
        body = {"table": "client", "record": parse_key_value_lines(record_text)}
        try:
            show_response(safe_request("POST", "/insert", json=body, timeout=10))
        except requests.RequestException as e:
            st.error(str(e))

with tab_update:
    st.subheader("Update Client Balance")
    client_id = st.text_input("Client id to update", value="1")
    new_balance = st.text_input("New balance", value="999999.99")
    if st.button("Update Balance"):
        body = {"table": "client", "where": {"id": client_id}, "record": {"balance": new_balance}}
        try:
            show_response(safe_request("PUT", "/update", json=body, timeout=10))
        except requests.RequestException as e:
            st.error(str(e))

with tab_delete:
    st.subheader("Delete Client")
    delete_id = st.text_input("Client id to delete", value="3001")
    if st.button("Delete Client"):
        body = {"table": "client", "where": {"id": delete_id}}
        try:
            show_response(safe_request("DELETE", "/delete", json=body, timeout=10))
        except requests.RequestException as e:
            st.error(str(e))

with tab_table:
    st.subheader("Create Any Dynamic Table")
    table = st.text_input("Table name", value="accounts")
    columns = st.text_input("Columns separated by commas", value="id,client_id,type,balance")
    if st.button("Create Table"):
        body = {"table": table, "columns": [c.strip() for c in columns.split(",") if c.strip()]}
        try:
            show_response(safe_request("POST", "/create-table", json=body, timeout=10))
        except requests.RequestException as e:
            st.error(str(e))
