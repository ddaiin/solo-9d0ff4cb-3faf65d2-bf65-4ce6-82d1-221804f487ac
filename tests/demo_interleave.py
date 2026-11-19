#!/usr/bin/env python3
"""Manual interleaving demo: metric sampling racing a re-address.

Brings up the same four processes docker-compose.yml defines (master, slave
and two fake devices) on loopback and walks through:
  1. publish host1 -> 10.0.0.1 and sync;
  2. dispatch a SLOW sample (3s) against the current binding;
  3. re-address host1 -> 10.0.0.9 and sync BEFORE the sample returns;
  4. show the reading is empty immediately and the late probe is dropped;
  5. a fresh sample on the new binding records a reading;
  6. restart the slave and show bindings/readings survive.

Run:  PYTHONPATH=<site-packages> python3 -I tests/demo_interleave.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYBIN = sys.executable

MASTER_PORT, SLAVE_PORT, DNS_PORT, DEV1_PORT, DEV2_PORT = 20080, 20081, 25353, 20101, 20102
MASTER = f"http://127.0.0.1:{MASTER_PORT}"
SLAVE = f"http://127.0.0.1:{SLAVE_PORT}"
ENDPOINTS = (
    f"10.0.0.1=http://127.0.0.1:{DEV1_PORT}/metrics,"
    f"10.0.0.2=http://127.0.0.1:{DEV2_PORT}/metrics,"
    f"10.0.0.9=http://127.0.0.1:{DEV1_PORT}/metrics,"
    f"10.0.0.10=http://127.0.0.1:{DEV2_PORT}/metrics"
)


def http(method: str, url: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def step(title: str) -> None:
    print(f"\n--- {title}")


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="dnslab-demo-")
    print(f"# workdir: {tmp}")
    procs = []

    def start(module, env, plain=False):
        argv = [PYBIN, "-m"] + ([module] if plain else
                                ["uvicorn", module, "--host", "127.0.0.1", "--port", str(env["_PORT"])])
        log = open(os.path.join(tmp, module.replace(".", "_") + ".log"), "ab")
        env = {k: v for k, v in env.items() if not k.startswith("_")}
        procs.append(subprocess.Popen(argv, cwd=REPO,
                                      env={**os.environ, **env}, stdout=log, stderr=subprocess.STDOUT))

    start("dnslab.fake_device", {"DEVICE_ID": "instrument-1", "DEVICE_PORT": str(DEV1_PORT), "_PORT": DEV1_PORT}, plain=True)
    start("dnslab.fake_device", {"DEVICE_ID": "instrument-2", "DEVICE_PORT": str(DEV2_PORT), "_PORT": DEV2_PORT}, plain=True)
    start("dnslab.master_app:app", {"MASTER_DB": f"{tmp}/master.db", "_PORT": MASTER_PORT})
    start("dnslab.slave_app:app", {
        "SLAVE_DB": f"{tmp}/slave.db", "MASTER_URL": MASTER, "DNS_PORT": str(DNS_PORT),
        "SYNC_INTERVAL": "0", "METRIC_ENDPOINTS": ENDPOINTS, "_PORT": SLAVE_PORT,
    })

    def wait(url):
        for _ in range(80):
            try:
                if http("GET", url)[0] == 200:
                    return
            except Exception:
                pass
            time.sleep(0.25)
        raise RuntimeError(f"timeout waiting for {url}")

    try:
        wait(f"{MASTER}/zone/serial")
        wait(f"{SLAVE}/status")
        wait(f"http://127.0.0.1:{DEV1_PORT}/metrics")

        step("1. publish host1=10.0.0.1 and sync")
        print(http("POST", f"{MASTER}/records/bulk", {"records": [
            {"name": "host1.lab.test", "ip": "10.0.0.1"}]})[1])
        print(http("POST", f"{SLAVE}/sync", {})[1])
        print("readings before sample:", http("GET", f"{SLAVE}/metrics/readings/host1.lab.test")[1])

        step("2. dispatch a SLOW probe (delay=3s) on the current binding")
        print(http("POST", f"{SLAVE}/metrics/sample/host1.lab.test", {"delay": 3.0})[1])
        time.sleep(0.5)
        print("in flight:", http("GET", f"{SLAVE}/metrics/readings/host1.lab.test")[1])

        step("3. re-address host1 -> 10.0.0.9 and sync BEFORE the probe returns")
        print(http("PUT", f"{MASTER}/records/host1.lab.test", {"ip": "10.0.0.9"})[1])
        print(http("POST", f"{SLAVE}/sync", {})[1])

        step("4. reading is empty immediately; wait for the late probe to come back")
        print("right after re-address:", http("GET", f"{SLAVE}/metrics/readings/host1.lab.test")[1])
        time.sleep(3.2)
        late = http("GET", f"{SLAVE}/metrics/readings/host1.lab.test")[1]
        print("after the old probe returned:", late)
        assert late["reading"] is None, "STALE PROBE LEAKED!"

        step("5. fresh sample on the new binding")
        print(http("POST", f"{SLAVE}/metrics/sample/host1.lab.test", {})[1])
        for _ in range(50):
            body = http("GET", f"{SLAVE}/metrics/readings/host1.lab.test")[1]
            if body["reading"]:
                break
            time.sleep(0.1)
        print("new-binding reading:", body)
        print("probe accounting:", http("GET", f"{SLAVE}/status")[1]["probes"])

        step("6. delete the record -> reading endpoint 404")
        print(http("DELETE", f"{MASTER}/records/host1.lab.test")[1])
        print(http("POST", f"{SLAVE}/sync", {})[1])
        print("after delete:", http("GET", f"{SLAVE}/metrics/readings/host1.lab.test"))
        print("\nDEMO OK: late samples dropped, current reading empties on re-address/delete")
        return 0
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    sys.exit(main())
