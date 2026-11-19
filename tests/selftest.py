#!/usr/bin/env python3
"""End-to-end self-test for the lab.test master/slave DNS setup.

Spins up real master and slave processes (uvicorn) on loopback and drives
them over HTTP and DNS/UDP. Exits non-zero if any check fails.

Run:  python tests/selftest.py
Env:  PYBIN (python with fastapi/uvicorn/httpx installed, default sys.executable)
      MASTER_PORT (18080) SLAVE_PORT (18081) SLAVE_DNS_PORT (15353)
      SLAVE2_PORT (18082) SLAVE2_DNS_PORT (15354)
"""

from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from dnslab import dnsproto  # noqa: E402

PYBIN = os.environ.get("PYBIN", sys.executable)
MASTER_PORT = int(os.environ.get("MASTER_PORT", "18080"))
SLAVE_PORT = int(os.environ.get("SLAVE_PORT", "18081"))
SLAVE_DNS_PORT = int(os.environ.get("SLAVE_DNS_PORT", "15353"))
SLAVE2_PORT = int(os.environ.get("SLAVE2_PORT", "18082"))
SLAVE2_DNS_PORT = int(os.environ.get("SLAVE2_DNS_PORT", "15354"))
DEVICE1_PORT = int(os.environ.get("DEVICE1_PORT", "19001"))
DEVICE2_PORT = int(os.environ.get("DEVICE2_PORT", "19002"))

MASTER = f"http://127.0.0.1:{MASTER_PORT}"
SLAVE = f"http://127.0.0.1:{SLAVE_PORT}"
SLAVE2 = f"http://127.0.0.1:{SLAVE2_PORT}"

# Preset metric endpoint table handed to the slave(s), keyed by the IPv4 held
# in the active A record. Mirrors the docker-compose METRIC_ENDPOINTS setup.
METRIC_ENDPOINT_MAP = {
    "10.0.0.1": f"http://127.0.0.1:{DEVICE1_PORT}/metrics",
    "10.0.0.2": f"http://127.0.0.1:{DEVICE2_PORT}/metrics",
    "10.0.0.9": f"http://127.0.0.1:{DEVICE1_PORT}/metrics",
    "10.0.0.10": f"http://127.0.0.1:{DEVICE2_PORT}/metrics",
}
METRIC_ENDPOINTS_ENV = ",".join(f"{ip}={url}" for ip, url in METRIC_ENDPOINT_MAP.items())

RESULTS: list[tuple[bool, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((bool(cond), name, detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail and not cond else ""))


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def http(method: str, url: str, body: dict | None = None, timeout: float = 10.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return resp.status, json.loads(raw or b"{}")
            except ValueError:
                return resp.status, {"_raw": raw[:200].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:
            return e.code, {}
    except Exception as e:
        return None, {"error": str(e)}


def dns_query(name: str, qtype: int, port: int, timeout: float = 3.0) -> dict:
    xid = 0x1234
    qname = dnsproto.encode_name(name)
    query = struct.pack("!HHHHHH", xid, 0x0100, 1, 0, 0, 0) + qname + struct.pack("!HH", qtype, 1)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(query, ("127.0.0.1", port))
        data, _ = sock.recvfrom(4096)
    finally:
        sock.close()
    rxid, flags, qd, an, ns, _ar = struct.unpack("!HHHHHH", data[:12])
    off = 12
    for _ in range(qd):
        _, off = dnsproto.parse_name(data, off)
        off += 4

    def parse_rrs(count, off):
        rrs = []
        for _ in range(count):
            rname, off = dnsproto.parse_name(data, off)
            rtype, _rclass, ttl, rdlen = struct.unpack("!HHIH", data[off:off + 10])
            off += 10
            rdata_off = off
            off += rdlen
            if rtype == dnsproto.QTYPE_A:
                val = ".".join(str(b) for b in data[rdata_off:rdata_off + rdlen])
            elif rtype == dnsproto.QTYPE_SOA:
                mname, p = dnsproto.parse_name(data, rdata_off)
                rname2, p = dnsproto.parse_name(data, p)
                serial, refresh, retry, expire, minimum = struct.unpack("!IIIII", data[p:p + 20])
                val = {"mname": mname, "rname": rname2, "serial": serial,
                       "refresh": refresh, "retry": retry, "expire": expire, "minimum": minimum}
            else:
                val = data[rdata_off:rdata_off + rdlen].hex()
            rrs.append({"name": rname, "type": rtype, "ttl": ttl, "value": val})
        return rrs, off

    answers, off = parse_rrs(an, off)
    authority, off = parse_rrs(ns, off)
    return {"xid": rxid, "rcode": flags & 0xF, "aa": bool(flags & dnsproto.FLAG_AA),
            "answers": answers, "authority": authority}


class Node:
    def __init__(self, name: str, module: str, port: int, env: dict, logdir: str, plain: bool = False):
        self.name, self.module, self.port = name, module, port
        self.env, self.logdir = env, logdir
        self.plain = plain
        self.proc = None

    def start(self):
        log = open(os.path.join(self.logdir, f"{self.name}.log"), "ab")
        if self.plain:
            argv = [PYBIN, "-m", self.module]
        else:
            argv = [PYBIN, "-m", "uvicorn", self.module, "--host", "127.0.0.1", "--port", str(self.port)]
        self.proc = subprocess.Popen(
            argv,
            cwd=REPO, env={**os.environ, **self.env}, stdout=log, stderr=subprocess.STDOUT,
        )

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)

    def alive(self):
        return self.proc is not None and self.proc.poll() is None


def wait_http(url: str, node: Node, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not node.alive():
            return False
        status, _ = http("GET", url, timeout=2)
        if status == 200:
            return True
        time.sleep(0.25)
    return False


def wait_url(url: str, node: Node, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not node.alive():
            return False
        status, _ = http("GET", url, timeout=2)
        if status == 200:
            return True
        time.sleep(0.1)
    return False


def wait_until(deadline_s: float, predicate, interval: float = 0.1) -> bool:
    while time.time() < deadline_s:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


# --------------------------------------------------------------------------
# test flow
# --------------------------------------------------------------------------

def main() -> int:
    tmp = tempfile.mkdtemp(prefix="dnslab-test-")
    print(f"# workdir: {tmp}")
    slave_env = {
        "SLAVE_DB": os.path.join(tmp, "slave.db"),
        "MASTER_URL": MASTER,
        "DNS_PORT": str(SLAVE_DNS_PORT),
        "SYNC_INTERVAL": "0",
        "METRIC_ENDPOINTS": METRIC_ENDPOINTS_ENV,
    }
    slave = Node("slave", "dnslab.slave_app:app", SLAVE_PORT, slave_env, tmp)
    master = Node("master", "dnslab.master_app:app", MASTER_PORT,
                  {"MASTER_DB": os.path.join(tmp, "master.db")}, tmp)
    device1 = Node("device1", "dnslab.fake_device", DEVICE1_PORT,
                   {"DEVICE_ID": "instrument-1", "DEVICE_PORT": str(DEVICE1_PORT)}, tmp, plain=True)
    device2 = Node("device2", "dnslab.fake_device", DEVICE2_PORT,
                   {"DEVICE_ID": "instrument-2", "DEVICE_PORT": str(DEVICE2_PORT)}, tmp, plain=True)
    device1.start()
    device2.start()
    assert wait_url(f"http://127.0.0.1:{DEVICE1_PORT}/metrics", device1), "device1 did not start"
    assert wait_url(f"http://127.0.0.1:{DEVICE2_PORT}/metrics", device2), "device2 did not start"

    try:
        # ---- 1. slave up, master down: must report unavailable --------------
        print("\n== 1. initial sync failure -> unavailable ==")
        slave.start()
        assert wait_http(f"{SLAVE}/status", slave), "slave did not start"
        st, body = http("GET", f"{SLAVE}/status")
        check("status: not serving before first sync", st == 200 and body.get("serving") is False and body.get("serial") is None, json.dumps(body))
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync with master down -> 502", st == 502, f"got {st} {body}")
        r = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("A query before any sync -> SERVFAIL", r["rcode"] == dnsproto.RCODE_SERVFAIL, json.dumps(r))
        r = dns_query("lab.test", dnsproto.QTYPE_SOA, SLAVE_DNS_PORT)
        check("SOA query before any sync -> SERVFAIL", r["rcode"] == dnsproto.RCODE_SERVFAIL, json.dumps(r))

        # ---- 2. publish v1, sync, serve ------------------------------------
        print("\n== 2. publish v1 -> sync -> serve ==")
        master.start()
        assert wait_http(f"{MASTER}/zone/serial", master), "master did not start"
        st, body = http("POST", f"{MASTER}/records/bulk", {"records": [
            {"name": "host1.lab.test", "ip": "10.0.0.1"},
            {"name": "host2.lab.test", "ip": "10.0.0.2", "ttl": 60},
        ]})
        check("bulk publish v1 accepted", st == 200, f"got {st} {body}")
        v1 = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync v1 applied", st == 200 and body.get("applied") is True and body.get("serial") == v1, f"got {st} {body}")
        r = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("A host1 answered with 10.0.0.1, AA set",
              r["rcode"] == 0 and r["aa"] and any(a["value"] == "10.0.0.1" for a in r["answers"]), json.dumps(r))
        r = dns_query("host2.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("A host2 answered with ttl=60",
              r["rcode"] == 0 and any(a["value"] == "10.0.0.2" and a["ttl"] == 60 for a in r["answers"]), json.dumps(r))
        r = dns_query("lab.test", dnsproto.QTYPE_SOA, SLAVE_DNS_PORT)
        soa = r["answers"][0]["value"] if r["answers"] else {}
        check("SOA answered, serial == v1", r["rcode"] == 0 and soa.get("serial") == v1, json.dumps(r))
        r = dns_query("nosuch.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        auth_soa = r["authority"][0]["value"] if r["authority"] else {}
        check("NXDOMAIN for missing name, SOA in authority with same serial",
              r["rcode"] == dnsproto.RCODE_NXDOMAIN and auth_soa.get("serial") == v1, json.dumps(r))
        r = dns_query("example.com", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("out-of-zone query -> REFUSED", r["rcode"] == dnsproto.RCODE_REFUSED, json.dumps(r))

        # ---- 3. batch update -> atomic switch to v2 -------------------------
        print("\n== 3. batch update -> atomic switch ==")
        st, body = http("POST", f"{MASTER}/records/bulk", {"records": [
            {"name": "host1.lab.test", "ip": "10.9.9.1"},   # changed
            {"name": "host3.lab.test", "ip": "10.0.0.3"},   # added
        ]})                                                  # host2 removed
        v2 = body.get("serial")
        check("bulk publish v2 accepted", st == 200 and isinstance(v2, int) and v2 > v1, f"got {st} {body}")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync v2 applied", st == 200 and body.get("serial") == v2, f"got {st} {body}")
        r1 = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        r2 = dns_query("host2.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        r3 = dns_query("host3.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        rs = dns_query("lab.test", dnsproto.QTYPE_SOA, SLAVE_DNS_PORT)
        check("v2: host1 new IP", any(a["value"] == "10.9.9.1" for a in r1["answers"]), json.dumps(r1))
        check("v2: host2 removed -> NXDOMAIN", r2["rcode"] == dnsproto.RCODE_NXDOMAIN, json.dumps(r2))
        check("v2: host3 present", any(a["value"] == "10.0.0.3" for a in r3["answers"]), json.dumps(r3))
        check("v2: SOA serial == v2 (records and SOA same version)",
              rs["answers"] and rs["answers"][0]["value"]["serial"] == v2, json.dumps(rs))
        check("v2: NXDOMAIN authority SOA serial == v2",
              r2["authority"] and r2["authority"][0]["value"]["serial"] == v2, json.dumps(r2))

        # ---- 4. late old version must not overwrite -------------------------
        print("\n== 4. late old version rejected ==")
        st, body = http("POST", f"{SLAVE}/sync", {"serial": v1})
        check("re-pull v1 -> not applied (stale)", st == 200 and body.get("applied") is False and body.get("serial") == v2, f"got {st} {body}")
        st, body = http("POST", f"{SLAVE}/sync", {"serial": 1})
        check("re-pull serial 1 -> not applied (stale)", st == 200 and body.get("applied") is False and body.get("serial") == v2, f"got {st} {body}")
        r = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("still serving v2 after stale pulls", any(a["value"] == "10.9.9.1" for a in r["answers"]), json.dumps(r))

        # ---- 5. broken transfer / tampered payload --------------------------
        print("\n== 5. truncated / corrupt snapshot rejected ==")
        st, body = http("POST", f"{SLAVE}/sync", {"url": f"{MASTER}/debug/snapshot/truncated"})
        check("truncated stream -> 502, sync fails", st == 502, f"got {st} {body}")
        st, body = http("POST", f"{SLAVE}/sync", {"url": f"{MASTER}/debug/snapshot/corrupt"})
        check("corrupt checksum -> 502, sync fails", st == 502, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/status")
        check("still serving v2 after broken syncs", st == 200 and body.get("serial") == v2 and body.get("serving") is True, json.dumps(body))
        r = dns_query("host3.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("DNS still answers v2 after broken syncs", any(a["value"] == "10.0.0.3" for a in r["answers"]), json.dumps(r))

        # ---- 6. concurrent publish + sync storm -----------------------------
        print("\n== 6. concurrent publish/sync interleaving ==")
        stop = threading.Event()
        serials_seen = []
        sync_errors = []

        def publisher():
            for i in range(15):
                st, b = http("PUT", f"{MASTER}/records/storm{i}.lab.test", {"ip": f"10.1.0.{i}"})
                if st != 200:
                    sync_errors.append(f"publish {i}: {st} {b}")
                time.sleep(0.02)

        def syncer():
            while not stop.is_set():
                st, b = http("POST", f"{SLAVE}/sync", {})
                if st != 200:
                    sync_errors.append(f"sync: {st} {b}")
                st2, b2 = http("GET", f"{SLAVE}/status")
                if st2 == 200 and b2.get("serial") is not None:
                    serials_seen.append(b2["serial"])
                time.sleep(0.01)

        threads = [threading.Thread(target=publisher)] + [threading.Thread(target=syncer) for _ in range(3)]
        for t in threads:
            t.start()
        threads[0].join()
        time.sleep(0.5)
        stop.set()
        for t in threads[1:]:
            t.join()
        check("no sync errors during storm", not sync_errors, "; ".join(sync_errors[:3]))
        check("served serial monotonically non-decreasing during storm",
              all(a <= b for a, b in zip(serials_seen, serials_seen[1:])),
              f"serials: {serials_seen[:20]}...")
        st, mser = http("GET", f"{MASTER}/zone/serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("final sync converges to master serial", st == 200 and body.get("serial") == mser.get("serial"), f"got {st} {body}, master {mser}")
        st, snap = http("GET", f"{MASTER}/zone/snapshot", None)
        st, szone = http("GET", f"{SLAVE}/zone")
        master_recs = {(r["name"], r["ip"], r["ttl"]) for r in snap.get("records", [])}
        slave_recs = {(r["name"], r["ip"], r["ttl"]) for r in szone.get("records", [])}
        check("slave zone content exactly matches master snapshot at same serial (no mixed state)",
              snap.get("serial") == szone.get("serial") and master_recs == slave_recs,
              f"master serial {snap.get('serial')} slave serial {szone.get('serial')} "
              f"only-master={sorted(master_recs - slave_recs)[:3]} only-slave={sorted(slave_recs - master_recs)[:3]}")
        r = dns_query("storm14.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("storm record answered correctly", any(a["value"] == "10.1.0.14" for a in r["answers"]), json.dumps(r))

        # ---- 7. master outage: slave keeps serving last version -------------
        print("\n== 7. master outage ==")
        master.stop()
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync with master down -> 502", st == 502, f"got {st} {body}")
        r = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("still answers last version during outage", any(a["value"] == "10.9.9.1" for a in r["answers"]), json.dumps(r))
        rs = dns_query("lab.test", dnsproto.QTYPE_SOA, SLAVE_DNS_PORT)
        check("SOA serial unchanged during outage",
              rs["answers"] and rs["answers"][0]["value"]["serial"] == mser.get("serial"), json.dumps(rs))

        # ---- 8. slave restart with master still down ------------------------
        print("\n== 8. slave restart, master still down ==")
        slave.stop()
        time.sleep(0.5)
        slave.start()
        assert wait_http(f"{SLAVE}/status", slave), "slave did not restart"
        st, body = http("GET", f"{SLAVE}/status")
        check("after restart: serving persisted version without any sync",
              st == 200 and body.get("serving") is True and body.get("serial") == mser.get("serial"), json.dumps(body))
        r = dns_query("host3.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("after restart: DNS answers persisted version", any(a["value"] == "10.0.0.3" for a in r["answers"]), json.dumps(r))

        # ---- 9. fresh slave, master down -> unavailable ---------------------
        print("\n== 9. fresh slave with master down -> unavailable ==")
        slave2 = Node("slave2", "dnslab.slave_app:app", SLAVE2_PORT, {
            "SLAVE_DB": os.path.join(tmp, "slave2.db"),
            "MASTER_URL": MASTER,
            "DNS_PORT": str(SLAVE2_DNS_PORT),
            "SYNC_INTERVAL": "0",
        }, tmp)
        try:
            slave2.start()
            assert wait_http(f"{SLAVE2}/status", slave2), "slave2 did not start"
            r = dns_query("host1.lab.test", dnsproto.QTYPE_A, SLAVE2_DNS_PORT)
            check("fresh slave + master down -> SERVFAIL", r["rcode"] == dnsproto.RCODE_SERVFAIL, json.dumps(r))
            st, body = http("GET", f"{SLAVE2}/status")
            check("fresh slave status: not serving", st == 200 and body.get("serving") is False, json.dumps(body))
        finally:
            slave2.stop()

        # ---- 10. /docs and recovery after master returns --------------------
        print("\n== 10. /docs usable; recovery when master returns ==")
        master.start()
        assert wait_http(f"{MASTER}/zone/serial", master), "master did not restart"
        for base, paths in ((MASTER, ("/records", "/records/bulk", "/zone/serial", "/zone/snapshot")),
                            (SLAVE, ("/sync", "/status", "/metrics/sample/{name}",
                                     "/metrics/readings/{name}", "/metrics/bindings"))):
            st, _ = http("GET", f"{base}/docs")
            check(f"/docs reachable on {base}", st == 200)
            st, spec = http("GET", f"{base}/openapi.json")
            missing = [p for p in paths if p not in spec.get("paths", {})]
            check(f"openapi on {base} exposes {paths}", st == 200 and not missing, f"missing: {missing}")
        st, body = http("PUT", f"{MASTER}/records/back.lab.test", {"ip": "10.7.7.7"})
        new_serial = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync recovers after master returns", st == 200 and body.get("serial") == new_serial, f"got {st} {body}")
        r = dns_query("back.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
        check("new record served after recovery", any(a["value"] == "10.7.7.7" for a in r["answers"]), json.dumps(r))

        # ---- 11. metric sampling basics ------------------------------------
        print("\n== 11. metric sampling by device name ==")
        st, body = http("POST", f"{MASTER}/records/bulk", {"records": [
            {"name": "meter1.lab.test", "ip": "10.0.0.1"},
            {"name": "meter2.lab.test", "ip": "10.0.0.2"},
        ]})
        s_base = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync metric baseline zone", st == 200 and body.get("serial") == s_base, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("reading empty before first sample (first binding, reading null)",
              st == 200 and isinstance(body.get("generation"), int) and body.get("reading") is None
              and body.get("ip") == "10.0.0.1", json.dumps(body))
        gen_meter1_v1 = body.get("generation")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {})
        check("sample dispatched against current A-record IP",
              st == 200 and body.get("status") == "dispatched"
              and body.get("ip") == "10.0.0.1" and body.get("generation") == gen_meter1_v1, json.dumps(body))
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("reading") is not None)
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("reading recorded after probe returns", ok and body.get("reading", {}).get("device_id") == "instrument-1",
              json.dumps(body))
        first_reading = body.get("reading")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter2.lab.test", {})
        ok2 = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")[1].get("reading") is not None)
        st, body2 = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        check("meter2 reading comes from the endpoint of its own IP (10.0.0.2)",
              ok2 and body2.get("reading", {}).get("device_id") == "instrument-2", json.dumps(body2))
        st, body = http("GET", f"{SLAVE}/metrics/bindings")
        check("bindings view lists both devices at serial",
              st == 200 and body.get("serial") == s_base
              and {b["name"] for b in body.get("bindings", [])} == {"meter1.lab.test", "meter2.lab.test"},
              json.dumps(body))
        st, body = http("GET", f"{SLAVE}/metrics/readings/nope.lab.test")
        check("unknown device -> 404 (no active A record)", st == 404, f"got {st} {body}")

        # ---- 12. late sample across a re-address is discarded --------------
        print("\n== 12. probe in flight across re-address -> dropped ==")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {"delay": 2.0})
        check("slow probe dispatched on the first meter1 generation",
              st == 200 and body.get("generation") == gen_meter1_v1, json.dumps(body))
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("inflight counter shows the probe in flight", st == 200 and body.get("inflight") >= 1, json.dumps(body))
        # Re-address BEFORE the slow probe returns.
        st, body = http("PUT", f"{MASTER}/records/meter1.lab.test", {"ip": "10.0.0.9"})
        s_move = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync re-address version", st == 200 and body.get("serial") == s_move, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("reading immediately empty after re-address; generation bumped",
              st == 200 and body.get("reading") is None and body.get("generation") > gen_meter1_v1
              and body.get("ip") == "10.0.0.9", json.dumps(body))
        gen_meter1_v2 = body.get("generation")
        time.sleep(2.2)  # let the old (first-generation) probe come back
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("late old-binding probe discarded (reading stays null, new generation)",
              body.get("reading") is None and body.get("generation") == gen_meter1_v2 and body.get("inflight") == 0,
              json.dumps(body))
        st, body = http("GET", f"{SLAVE}/status")
        check("probe accounting shows a dropped stale probe",
              body.get("probes", {}).get("dropped_stale", 0) >= 1, json.dumps(body))
        # A fresh sample on the new binding works and records a new reading.
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {})
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("reading") is not None)
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("new binding accepts its own samples (new generation)",
              ok and body.get("generation") == gen_meter1_v2 and body.get("reading", {}).get("device_id") == "instrument-1",
              json.dumps(body))

        # ---- 13. same-address republish keeps binding & in-flight probes ---
        print("\n== 13. version change without address change keeps binding ==")
        st, body = http("PUT", f"{MASTER}/records/meter1.lab.test", {"ip": "10.0.0.9", "ttl": 120})
        s_sameip = body.get("serial")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {"delay": 1.5})
        gen_before = body.get("generation")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync same-IP new version", st == 200 and body.get("serial") == s_sameip, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("generation and reading kept when IP unchanged",
              body.get("generation") == gen_before and body.get("reading") is not None
              and body.get("ip") == "10.0.0.9", json.dumps(body))
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("reading", {}).get("seq", 0) > (first_reading or {}).get("seq", 0))
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("in-flight probe from before the republish is still accepted", ok, json.dumps(body))

        # ---- 14. delete record empties reading; restore same IP = new gen ---
        print("\n== 14. delete -> empty; same address restored -> old probes still dropped ==")
        st, pre = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        meter2_old_gen = pre.get("generation")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter2.lab.test", {"delay": 2.0})
        check("meter2 slow probe dispatched on its current generation",
              st == 200 and body.get("generation") == meter2_old_gen, json.dumps(body))
        st, body = http("DELETE", f"{MASTER}/records/meter2.lab.test")
        s_del = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync deletion version", st == 200 and body.get("serial") == s_del, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        check("deleted record -> 404, no current reading", st == 404, f"got {st} {body}")
        # Re-create at the SAME address the old probe was sent to.
        st, body = http("PUT", f"{MASTER}/records/meter2.lab.test", {"ip": "10.0.0.2"})
        s_readd = body.get("serial")
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("sync re-add version", st == 200 and body.get("serial") == s_readd, f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        check("re-added same IP gets a fresh unique generation with empty reading (new binding)",
              st == 200 and body.get("generation") != meter2_old_gen and body.get("reading") is None,
              json.dumps(body))
        readd_gen = body.get("generation")
        time.sleep(2.2)  # the pre-deletion (old binding) probe returns now
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        check("old-binding probe dropped even though the address was restored",
              body.get("reading") is None and body.get("generation") == readd_gen, json.dumps(body))

        # ---- 15. failed probe does not overwrite the last good reading ------
        print("\n== 15. probe failure keeps last good reading ==")
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {})
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("reading") is not None)
        st, before = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("baseline reading present before fault", ok and before.get("reading") is not None, json.dumps(before))
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {"fail": True})
        check("failing probe dispatched", st == 200 and body.get("status") == "dispatched", json.dumps(body))
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("last_error") is not None)
        st, after = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("500 probe recorded as last_error but did NOT overwrite the reading",
              ok and after.get("last_error") is not None and after.get("reading") == before.get("reading"),
              json.dumps(after))
        st, body = http("GET", f"{SLAVE}/status")
        check("probe accounting counts the failure separately",
              body.get("probes", {}).get("failed", 0) >= 1, json.dumps(body))
        # A subsequent healthy probe clears the error and refreshes the reading.
        st, body = http("POST", f"{SLAVE}/metrics/sample/meter1.lab.test", {})
        ok = wait_until(time.time() + 5, lambda: http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")[1].get("last_error") is None)
        st, after = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("healthy re-sample clears the error and keeps a reading",
              ok and after.get("last_error") is None and after.get("reading") is not None, json.dumps(after))

        # ---- 16. readings survive a slave restart ---------------------------
        print("\n== 16. bindings and readings survive slave restart ==")
        st, before = http("GET", f"{SLAVE}/metrics/bindings")
        before_view = {b["name"]: {"ip": b["ip"], "generation": b["generation"],
                                   "reading": b["reading"], "sampled_at": b["sampled_at"]}
                       for b in before.get("bindings", [])}
        slave.stop()
        time.sleep(0.5)
        slave.start()
        assert wait_http(f"{SLAVE}/status", slave), "slave did not restart"
        st, after = http("GET", f"{SLAVE}/metrics/bindings")
        after_view = {b["name"]: {"ip": b["ip"], "generation": b["generation"],
                                  "reading": b["reading"], "sampled_at": b["sampled_at"]}
                      for b in after.get("bindings", [])}
        check("bindings, generations and last readings restored from SQLite after restart",
              st == 200 and after_view == before_view and before_view, json.dumps(after_view))
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter1.lab.test")
        check("meter1 reading directly queryable after restart",
              body.get("reading") is not None and body.get("generation") == before_view["meter1.lab.test"]["generation"],
              json.dumps(body))

        # ---- 17. failed snapshot apply keeps old bindings and readings ------
        print("\n== 17. apply failure keeps previous bindings and readings ==")
        st, body = http("PUT", f"{MASTER}/records/meter1.lab.test", {"ip": "10.0.0.1"})
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("normal sync still works before fault injection", st == 200 and body.get("applied") is True, f"got {st} {body}")
        # Baseline captured AFTER the last successful apply: this is what a
        # failed next apply must leave untouched.
        st, before = http("GET", f"{SLAVE}/metrics/bindings")
        before_serial = before.get("serial")
        before_tuples = {b["name"]: (b["ip"], b["generation"], b["reading"], b["sampled_at"])
                         for b in before.get("bindings", [])}
        st, body = http("PUT", f"{MASTER}/records/meter2.lab.test", {"ip": "10.0.0.10"})
        new_pending_serial = body.get("serial")
        slave.stop()
        fault_env = dict(slave_env)
        fault_env["SLAVE_SIMULATE_APPLY_FAILURE"] = "1"
        faulty = Node("slave-fault", "dnslab.slave_app:app", SLAVE_PORT, fault_env, tmp)
        try:
            faulty.start()
            assert wait_http(f"{SLAVE}/status", faulty), "faulty slave did not start"
            st, body = http("POST", f"{SLAVE}/sync", {})
            check("forced apply failure -> 502", st == 502, f"got {st} {body}")
            st, body = http("GET", f"{SLAVE}/metrics/bindings")
            check("old bindings and readings intact after failed apply",
                  st == 200 and body.get("serial") == before_serial
                  and {b["name"]: (b["ip"], b["generation"], b["reading"], b["sampled_at"])
                       for b in body.get("bindings", [])} == before_tuples,
                  json.dumps(body))
            r = dns_query("meter1.lab.test", dnsproto.QTYPE_A, SLAVE_DNS_PORT)
            check("DNS still serves the previous version after failed apply",
                  any(a["value"] == "10.0.0.1" for a in r["answers"]), json.dumps(r))
        finally:
            faulty.stop()
        time.sleep(0.5)
        # Restart again without the fault switch: durable state is still the old one.
        slave.start()
        assert wait_http(f"{SLAVE}/status", slave), "slave did not restart"
        st, body = http("GET", f"{SLAVE}/metrics/bindings")
        check("after restart post-failure: previous bindings/readings still queryable",
              body.get("serial") == before_serial
              and {b["name"]: (b["ip"], b["generation"], b["reading"], b["sampled_at"])
                   for b in body.get("bindings", [])} == before_tuples,
              json.dumps(body))
        st, body = http("POST", f"{SLAVE}/sync", {})
        check("next normal sync applies the pending version once fault switch is off",
              st == 200 and body.get("applied") is True and body.get("serial") == new_pending_serial,
              f"got {st} {body}")
        st, body = http("GET", f"{SLAVE}/metrics/readings/meter2.lab.test")
        check("meter2 re-address to 10.0.0.10 now active with fresh generation and empty reading",
              body.get("ip") == "10.0.0.10" and body.get("reading") is None, json.dumps(body))

    finally:
        slave.stop()
        master.stop()
        device1.stop()
        device2.stop()

    failed = [r for r in RESULTS if not r[0]]
    print(f"\n{'=' * 60}\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed; logs in {tmp}")
    if failed:
        print("FAILED:")
        for _, name, detail in failed:
            print(f"  - {name}  {detail}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
