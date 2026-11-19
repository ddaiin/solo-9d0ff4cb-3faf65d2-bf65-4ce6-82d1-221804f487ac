"""Slave (secondary) authoritative node for the lab.test zone.

Pulls full zone snapshots from the master over HTTP, serves DNS over UDP and
samples per-device HTTP metric endpoints.

Guarantees:
- atomic version switch: a snapshot is verified (shape + SHA-256), written to
  SQLite in a single transaction, and only then swapped into memory — clients
  never see a mix of old and new records, and every answer's records and SOA
  come from the same version;
- no rollback: a snapshot whose serial is not greater than the active one is
  rejected, so a late old version can never overwrite a newer one;
- survives master outages and own restarts: the last good version, the metric
  bindings and their last accepted readings are kept in SQLite and reloaded on
  boot; if no version was ever synced, the node answers SERVFAIL
  (unavailable) instead of guessing.

Metric sampling model (the lab looks devices up by name):
- every active (name, IP) binding has a monotonically increasing *generation*;
  a sample probe captures (name, generation) when it is dispatched and its
  result is only accepted while that exact generation is still current, so a
  probe that returns after a re-address (or after the record was deleted and
  the same address was later re-bound) is discarded;
- re-addressing (IP change) or deleting a record invalidates the binding and
  clears its reading immediately inside the snapshot-apply transaction, while
  a new zone version that leaves a device's IP untouched keeps the same
  generation and reading, so probes already in flight stay valid;
- if applying a snapshot fails, the transaction rolls back and the previous
  bindings and readings remain intact and queryable after a restart.
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, closing
from typing import Optional
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from dnslab import dnsproto

ZONE = "lab.test"
DB_PATH = os.environ.get("SLAVE_DB", "/data/slave.db")
MASTER_URL = os.environ.get("MASTER_URL", "http://master:8000").rstrip("/")
DNS_HOST = os.environ.get("DNS_HOST", "0.0.0.0")
DNS_PORT = int(os.environ.get("DNS_PORT", "5353"))
SYNC_INTERVAL = float(os.environ.get("SYNC_INTERVAL", "0"))  # seconds; 0 = manual only
FETCH_TIMEOUT = float(os.environ.get("FETCH_TIMEOUT", "10"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "10"))
# Test-only switch: make apply_snapshot fail on purpose to prove rollback.
SIMULATE_APPLY_FAILURE = os.environ.get("SLAVE_SIMULATE_APPLY_FAILURE", "") == "1"

SOA_TIMERS = {"refresh": 7200, "retry": 3600, "expire": 1209600, "minimum": 300}


# --------------------------------------------------------------------------
# preset metric endpoints, keyed by the IPv4 address currently held in the A
# record. Configured via METRIC_ENDPOINTS as either
#   "10.0.0.1=http://dev1:9000/metrics,10.0.0.2=http://dev2:9000/metrics"
# or a JSON object {"10.0.0.1": "http://...", ...}.
# --------------------------------------------------------------------------

def load_metric_endpoints(raw: str) -> dict[str, str]:
    raw = (raw or "").strip()
    if not raw:
        return {}
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except ValueError as exc:
            raise RuntimeError(f"METRIC_ENDPOINTS is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict):
            raise RuntimeError("METRIC_ENDPOINTS JSON must be an object")
        items: list[tuple[str, str]] = list(parsed.items())
    else:
        items = []
        for pair in raw.split(","):
            pair = pair.strip()
            if not pair:
                continue
            if "=" not in pair:
                raise RuntimeError(f"METRIC_ENDPOINTS bad entry {pair!r}, want ip=url")
            ip, url = pair.split("=", 1)
            items.append((ip.strip(), url.strip()))

    endpoints: dict[str, str] = {}
    for ip, url in items:
        try:
            canon = str(ipaddress.IPv4Address(ip))
        except ValueError as exc:
            raise RuntimeError(f"METRIC_ENDPOINTS bad IPv4 {ip!r}") from exc
        parsed_url = urlparse(url)
        if parsed_url.scheme not in ("http", "https") or not parsed_url.netloc:
            raise RuntimeError(f"METRIC_ENDPOINTS bad URL {url!r} for {canon}")
        endpoints[canon] = url
    return endpoints


METRIC_ENDPOINTS = load_metric_endpoints(os.environ.get("METRIC_ENDPOINTS", ""))


class ZoneData:
    """One immutable, internally consistent zone version."""

    __slots__ = ("serial", "soa", "records")

    def __init__(self, serial: int, soa: dict, records: dict):
        self.serial = serial
        self.soa = soa
        self.records = records  # {fqdn: (ip, ttl)}


class Binding:
    """One active (device name -> IP) binding and its last accepted reading."""

    __slots__ = ("name", "ip", "generation", "reading", "sampled_at",
                 "inflight", "last_error")

    def __init__(self, name: str, ip: str, generation: int,
                 reading=None, sampled_at: Optional[str] = None):
        self.name = name
        self.ip = ip
        self.generation = generation
        self.reading = reading  # parsed JSON of the last accepted probe, or None
        self.sampled_at = sampled_at
        self.inflight = 0       # probes dispatched but not yet settled
        self.last_error: Optional[str] = None


class SlaveState:
    def __init__(self) -> None:
        self.zone: Optional[ZoneData] = None  # swapped atomically
        self.sync_lock = asyncio.Lock()
        self.bindings: dict[str, Binding] = {}
        self.probe_tasks: set[asyncio.Task] = set()
        self.last_attempt: Optional[str] = None
        self.last_success: Optional[str] = None
        self.last_error: Optional[str] = None
        self.last_source: Optional[str] = None
        # probe accounting (helps /docs users and tests observe discards)
        self.probes_dispatched = 0
        self.probes_accepted = 0
        self.probes_dropped = 0
        self.probes_failed = 0


state = SlaveState()
_apply_lock = threading.Lock()    # serializes check+commit+swap of snapshots
_binding_lock = threading.Lock()  # guards state.bindings and probe accounting


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


# --------------------------------------------------------------------------
# persistence
# --------------------------------------------------------------------------

def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    directory = os.path.dirname(DB_PATH)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with closing(connect()) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta(
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS records(
                name TEXT PRIMARY KEY,
                ip   TEXT NOT NULL,
                ttl  INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metric_bindings(
                name       TEXT PRIMARY KEY,
                ip         TEXT NOT NULL,
                generation INTEGER NOT NULL,
                reading    TEXT,
                sampled_at TEXT
            );
            """
        )
        conn.commit()


def _load_bindings(conn: sqlite3.Connection) -> dict[str, Binding]:
    bindings: dict[str, Binding] = {}
    for row in conn.execute(
        "SELECT name, ip, generation, reading, sampled_at FROM metric_bindings"
    ).fetchall():
        reading = None
        if row["reading"]:
            try:
                reading = json.loads(row["reading"])
            except ValueError:
                reading = None
        bindings[row["name"]] = Binding(
            row["name"], row["ip"], int(row["generation"]),
            reading, row["sampled_at"],
        )
    return bindings


def load_persisted() -> Optional[ZoneData]:
    """Rebuild the last successfully synced version from SQLite, if any."""
    with closing(connect()) as conn:
        row = conn.execute("SELECT value FROM meta WHERE key='snapshot'").fetchone()
        if row is None:
            return None
        try:
            snap = json.loads(row["value"])
            verify_snapshot(snap)
            zone = _zone_from_snapshot(snap)
            bindings = _load_bindings(conn)
        except Exception:
            # Corrupt local state: better to report unavailable than serve junk.
            return None
    state.bindings = bindings
    return zone


def _zone_from_snapshot(snap: dict) -> ZoneData:
    records = {r["name"]: (r["ip"], int(r["ttl"])) for r in snap["records"]}
    return ZoneData(snap["serial"], dict(snap["soa"]), records)


# --------------------------------------------------------------------------
# snapshot verification + atomic apply
# --------------------------------------------------------------------------

def verify_snapshot(snap: dict) -> None:
    if not isinstance(snap, dict):
        raise ValueError("snapshot is not an object")
    for key in ("zone", "serial", "soa", "records", "sha256"):
        if key not in snap:
            raise ValueError(f"snapshot missing {key!r}")
    if snap["zone"] != ZONE:
        raise ValueError(f"snapshot is for zone {snap['zone']!r}, not {ZONE!r}")
    if not isinstance(snap["serial"], int) or snap["serial"] < 1:
        raise ValueError("bad serial")
    payload = {k: snap[k] for k in ("zone", "serial", "soa", "records")}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    if digest != snap["sha256"]:
        raise ValueError("sha256 mismatch")
    soa = snap["soa"]
    if not isinstance(soa, dict) or soa.get("serial") != snap["serial"]:
        raise ValueError("SOA serial does not match zone serial")
    if not isinstance(snap["records"], list):
        raise ValueError("records is not a list")
    for r in snap["records"]:
        name = str(r["name"]).rstrip(".").lower()
        if name != ZONE and not name.endswith("." + ZONE):
            raise ValueError(f"record {name!r} outside zone")
        ipaddress.IPv4Address(r["ip"])  # raises on junk
        ttl = int(r["ttl"])
        if not (0 <= ttl <= 2**31 - 1):
            raise ValueError(f"bad ttl {ttl}")


def _next_generation(conn: sqlite3.Connection) -> int:
    """Allocate the next globally-unique binding generation.

    Generations are process-history-wide monotonic, not per-device counters:
    a binding that is deleted and later re-created (even at the same IP) gets
    a brand-new generation, so probes of the dead binding can never be accepted
    by the look-alike replacement.
    """
    row = conn.execute("SELECT value FROM meta WHERE key='binding_gen'").fetchone()
    generation = (int(row["value"]) + 1) if row is not None else 1
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('binding_gen', ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (str(generation),),
    )
    return generation


def _reconcile_bindings(conn: sqlite3.Connection, new_records: dict[str, tuple[str, int]]) -> None:
    """Reconcile metric bindings against the records of the version being applied.

    Runs inside the apply transaction:
    - name present with the SAME ip -> row untouched (generation and reading
      survive, so in-flight probes and the last reading remain valid);
    - name present with a DIFFERENT ip -> fresh globally-unique generation,
      reading cleared (the old binding is invalid the moment the new version
      goes active);
    - name absent -> row deleted (record removed, reading no longer queryable);
    - brand-new or re-created name -> a fresh generation, no reading yet, even
      if the same name/IP combination existed before (delete + re-add).
    """
    old_rows = {
        r["name"]: r
        for r in conn.execute(
            "SELECT name, ip, generation, reading, sampled_at FROM metric_bindings"
        ).fetchall()
    }
    for name, (ip, _ttl) in sorted(new_records.items()):
        old = old_rows.get(name)
        if old is not None and old["ip"] == ip:
            continue  # address unchanged across versions: keep everything
        generation = _next_generation(conn)
        conn.execute(
            "INSERT INTO metric_bindings(name, ip, generation, reading, sampled_at) "
            "VALUES (?, ?, ?, NULL, NULL) "
            "ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, "
            "generation=excluded.generation, reading=NULL, sampled_at=NULL",
            (name, ip, generation),
        )
    for name in old_rows.keys() - new_records.keys():
        conn.execute("DELETE FROM metric_bindings WHERE name=?", (name,))


def apply_snapshot(snap: dict) -> tuple[bool, str]:
    """Apply a verified snapshot iff it is strictly newer than the active one.

    The new version (records, meta and reconciled metric bindings) is committed
    to SQLite in one transaction first; the in-memory pointers are swapped only
    after the commit succeeds, so a crash or a failure can never leave memory
    ahead of durable state, and a failed apply keeps the previous bindings and
    readings fully intact.
    """
    new_serial = snap["serial"]
    with _apply_lock:
        current = state.zone
        if current is not None and new_serial <= current.serial:
            return False, (
                f"stale: offered serial {new_serial} <= current {current.serial}"
            )
        zone = _zone_from_snapshot(snap)
        raw = json.dumps(snap, sort_keys=True)
        conn = connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if SIMULATE_APPLY_FAILURE:
                raise RuntimeError("simulated apply failure (SLAVE_SIMULATE_APPLY_FAILURE=1)")
            conn.execute("DELETE FROM records")
            conn.executemany(
                "INSERT INTO records(name, ip, ttl) VALUES (?, ?, ?)",
                [(n, ip, ttl) for n, (ip, ttl) in sorted(zone.records.items())],
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('serial', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(new_serial),),
            )
            conn.execute(
                "INSERT INTO meta(key, value) VALUES('snapshot', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (raw,),
            )
            _reconcile_bindings(conn, zone.records)
            conn.commit()
        except Exception:
            conn.rollback()
            conn.close()
            raise
        conn.close()
        # Durable commit done: swap memory under the binding lock so a probe
        # completing concurrently can never accept against a half-rebuilt map.
        with _binding_lock:
            with closing(connect()) as reload_conn:
                state.bindings = _load_bindings(reload_conn)
            state.zone = zone  # atomic swap, after durable commit
    return True, f"applied serial {new_serial} ({len(zone.records)} records)"


# --------------------------------------------------------------------------
# sync
# --------------------------------------------------------------------------

class SyncRequest(BaseModel):
    serial: Optional[int] = None  # pull a specific version instead of latest
    url: Optional[str] = None     # override source URL (default: master's snapshot)


async def do_sync(req: SyncRequest) -> dict:
    url = req.url or f"{MASTER_URL}/zone/snapshot"
    if req.serial is not None:
        url += ("&" if "?" in url else "?") + f"serial={req.serial}"
    async with state.sync_lock:
        state.last_attempt = _now()
        state.last_source = url
        try:
            async with httpx.AsyncClient(timeout=FETCH_TIMEOUT) as client:
                resp = await client.get(url)
        except Exception as exc:  # includes mid-stream disconnects
            state.last_error = f"fetch failed: {exc}"
            raise HTTPException(502, state.last_error)
        if resp.status_code != 200:
            state.last_error = f"master returned HTTP {resp.status_code}"
            raise HTTPException(502, state.last_error)
        try:
            snap = json.loads(resp.content)
            verify_snapshot(snap)
        except Exception as exc:
            state.last_error = f"snapshot rejected: {exc}"
            raise HTTPException(502, state.last_error)
        try:
            applied, message = apply_snapshot(snap)
        except Exception as exc:
            # Transaction rolled back: previous zone, bindings and readings stand.
            state.last_error = f"apply failed (previous version kept): {exc}"
            raise HTTPException(502, state.last_error)
        if applied:
            state.last_success = _now()
            state.last_error = None
        return {
            "applied": applied,
            "reason": message,
            "serial": state.zone.serial if state.zone else None,
            "source": url,
        }


async def _poll_loop() -> None:
    while True:
        await asyncio.sleep(SYNC_INTERVAL)
        try:
            await do_sync(SyncRequest())
        except HTTPException:
            pass  # already recorded in state.last_error
        except Exception as exc:
            state.last_error = f"poll failed: {exc}"


# --------------------------------------------------------------------------
# metric sampling
# --------------------------------------------------------------------------

def _normalize_device_name(name: str) -> str:
    return name.strip().rstrip(".").lower()


def _binding_view(b: Binding) -> dict:
    return {
        "name": b.name,
        "ip": b.ip,
        "generation": b.generation,
        "reading": b.reading,       # null until the first accepted sample
        "sampled_at": b.sampled_at,
        "inflight": b.inflight,
        "last_error": b.last_error,
        "metric_endpoint": METRIC_ENDPOINTS.get(b.ip),
    }


async def _run_probe(name: str, generation: int, url: str) -> None:
    """One HTTP probe. The result is accepted only while the same generation
    of the same binding is still active; everything else is dropped."""
    try:
        async with httpx.AsyncClient(timeout=PROBE_TIMEOUT) as client:
            resp = await client.get(url)
        if resp.status_code != 200:
            raise RuntimeError(f"device returned HTTP {resp.status_code}")
        try:
            reading = resp.json()
        except Exception as exc:
            raise RuntimeError(f"response is not JSON: {exc}") from exc
        if not isinstance(reading, dict):
            raise RuntimeError("response JSON is not an object")
        sampled_at = _now()
        with _binding_lock:
            current = state.bindings.get(name)
            if current is None or current.generation != generation:
                # Re-addressed/deleted (possibly rebound to the same address
                # with a new generation) before this response came back.
                state.probes_dropped += 1
                return
            current.reading = reading
            current.sampled_at = sampled_at
            current.last_error = None
            with closing(connect()) as conn:
                conn.execute(
                    "UPDATE metric_bindings SET reading=?, sampled_at=? "
                    "WHERE name=? AND generation=?",
                    (json.dumps(reading), sampled_at, name, generation),
                )
                conn.commit()
            state.probes_accepted += 1
    except Exception as exc:
        with _binding_lock:
            current = state.bindings.get(name)
            if current is not None and current.generation == generation:
                # A failed probe never overwrites the last good reading.
                current.last_error = str(exc)
                state.probes_failed += 1
            else:
                state.probes_dropped += 1
    finally:
        with _binding_lock:
            current = state.bindings.get(name)
            if current is not None:
                current.inflight = max(0, current.inflight - 1)


class SampleRequest(BaseModel):
    delay: Optional[float] = Field(
        None, ge=0, le=30,
        description="Optional seconds forwarded to the device as ?delay=, used "
                    "to keep a probe in flight across a re-address.",
    )
    fail: bool = Field(
        False,
        description="Forward ?fail=1 to the bundled demo device so it answers "
                    "HTTP 500; used to show a failed probe keeps the last good "
                    "reading. Ignored by real endpoints.",
    )


def _resolve_binding(name: str) -> Binding:
    """Resolve a device name against the currently active zone version."""
    if state.zone is None:
        raise HTTPException(503, "no version synced yet")
    n = _normalize_device_name(name)
    if not n:
        raise HTTPException(400, "empty device name")
    if n not in state.zone.records:
        # No active A record (never existed or just deleted): no current reading.
        raise HTTPException(404, f"no active A record for {n!r} in serial {state.zone.serial}")
    with _binding_lock:
        binding = state.bindings.get(n)
    if binding is None:
        # Should be impossible: bindings are reconciled in the same transaction
        # as the records, but fail closed rather than inventing a binding.
        raise HTTPException(500, f"binding for {n!r} missing; re-sync required")
    return binding


# --------------------------------------------------------------------------
# DNS over UDP
# --------------------------------------------------------------------------

def handle_query(data: bytes) -> Optional[bytes]:
    try:
        query = dnsproto.Query(data)
    except dnsproto.DnsError:
        return dnsproto.formerr(data)
    zone = state.zone  # one atomic read -> whole answer from one version
    return dnsproto.answer(query, zone, ZONE)


class DnsProtocol(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        response = handle_query(data)
        if response is not None:
            self.transport.sendto(response, addr)

    def error_received(self, exc):
        pass


# --------------------------------------------------------------------------
# HTTP API
# --------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    persisted = load_persisted()
    if persisted is not None:
        state.zone = persisted
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        DnsProtocol, local_addr=(DNS_HOST, DNS_PORT)
    )
    poller = asyncio.create_task(_poll_loop()) if SYNC_INTERVAL > 0 else None
    try:
        yield
    finally:
        transport.close()
        if poller is not None:
            poller.cancel()
        for task in state.probe_tasks:
            task.cancel()


app = FastAPI(
    title="lab.test DNS slave",
    description="Pulls snapshots from the master, answers A/SOA/NXDOMAIN over "
    "UDP and samples per-device HTTP metric endpoints keyed by the active A "
    "record. Samples returning after a re-address/delete are dropped via "
    "binding generations.",
    version="1.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {"name": "metrics", "description": "Per-device metric sampling by device name"},
        {"name": "dns", "description": "Zone synchronisation and status"},
    ],
)


@app.get("/")
def root() -> dict:
    return {"service": "dns-slave", "zone": ZONE, "serial": state.zone.serial if state.zone else None}


@app.get("/status", tags=["dns"])
def status() -> dict:
    """Active version, sync health and probe accounting."""
    zone = state.zone
    return {
        "serving": zone is not None,
        "serial": zone.serial if zone else None,
        "records": len(zone.records) if zone else 0,
        "zone": ZONE,
        "master_url": MASTER_URL,
        "dns_port": DNS_PORT,
        "last_sync_attempt": state.last_attempt,
        "last_sync_success": state.last_success,
        "last_error": state.last_error,
        "last_source": state.last_source,
        "metric_endpoints_configured": len(METRIC_ENDPOINTS),
        "metric_bindings": len(state.bindings),
        "probes": {
            "dispatched": state.probes_dispatched,
            "accepted": state.probes_accepted,
            "dropped_stale": state.probes_dropped,
            "failed": state.probes_failed,
        },
    }


@app.get("/zone", tags=["dns"])
def zone_dump() -> dict:
    """The version currently being served (503 if none)."""
    zone = state.zone
    if zone is None:
        raise HTTPException(503, "no version synced yet")
    return {
        "serial": zone.serial,
        "soa": zone.soa,
        "records": [
            {"name": n, "ip": ip, "ttl": ttl}
            for n, (ip, ttl) in sorted(zone.records.items())
        ],
    }


@app.post("/sync", tags=["dns"])
async def sync(req: Optional[SyncRequest] = None) -> dict:
    """Pull a snapshot from the master and apply it if complete and newer."""
    return await do_sync(req or SyncRequest())


@app.post("/metrics/sample/{name}", tags=["metrics"])
async def sample_metric(name: str, req: Optional[SampleRequest] = None) -> dict:
    """Dispatch one metric sample for a device, looked up by name.

    The device is resolved to the IPv4 of its *current* A record; the preset
    endpoint for that IP is probed asynchronously and the reading is only
    recorded when the probe returns while the same binding generation is still
    active. Re-addressing or deleting the record empties the reading at once,
    and late probes of the old binding are discarded.
    """
    req = req or SampleRequest()
    binding = _resolve_binding(name)
    endpoint = METRIC_ENDPOINTS.get(binding.ip)
    if endpoint is None:
        raise HTTPException(
            422,
            f"no preset metric endpoint for the current IP {binding.ip} of "
            f"{binding.name!r}; configure METRIC_ENDPOINTS",
        )
    url = endpoint
    extra = []
    if req.delay:
        extra.append(f"delay={req.delay}")
    if req.fail:
        extra.append("fail=1")
    if extra:
        url += ("&" if "?" in url else "?") + "&".join(extra)
    with _binding_lock:
        generation = binding.generation
        binding.inflight += 1
        state.probes_dispatched += 1
        task = asyncio.create_task(_run_probe(binding.name, generation, url))
        state.probe_tasks.add(task)
        task.add_done_callback(state.probe_tasks.discard)
    return {
        "name": binding.name,
        "ip": binding.ip,
        "generation": generation,
        "metric_endpoint": endpoint,
        "status": "dispatched",
        "hint": "GET /metrics/readings/" + binding.name + " for the recorded reading",
    }


@app.get("/metrics/readings/{name}", tags=["metrics"])
def get_reading(name: str) -> dict:
    """Last accepted reading of the device's *current* binding.

    Returns reading=null when no sample has been accepted yet, and 404 once the
    A record has been re-addressed away or deleted (the current binding no
    longer exists).
    """
    binding = _resolve_binding(name)
    return _binding_view(binding)


@app.get("/metrics/bindings", tags=["metrics"])
def list_bindings() -> dict:
    """All current bindings with their generations and last readings."""
    if state.zone is None:
        raise HTTPException(503, "no version synced yet")
    with _binding_lock:
        return {
            "serial": state.zone.serial,
            "bindings": [_binding_view(b) for _, b in sorted(state.bindings.items())],
        }
