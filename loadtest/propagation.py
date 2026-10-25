#!/usr/bin/env python3
"""Measures how long a weight change takes to reach the gateway: from sending the publish to the
first request that is routed according to it. Publishes through the same Lua script the control
plane uses, over one persistent Redis connection (no `docker exec` overhead), and counts any
non-200 response seen while flipping.

    python3 loadtest/propagation.py            # 40 flips
    python3 loadtest/propagation.py 100

Needs the stack (scripts/stack.sh up). The measurement includes one HTTP round trip.
"""
import datetime
import http.client
import os
import socket
import statistics
import sys
import time

REDIS = (os.environ.get("REDIS_HOST", "localhost"), int(os.environ.get("REDIS_PORT", "6379")))
GATEWAY = (os.environ.get("GATEWAY_HOST", "localhost"), int(os.environ.get("GATEWAY_PORT", "8080")))
DEPLOYMENT_ID = os.environ.get("DEPLOYMENT_ID", "workload-service")  # matches application.yml's configured route
LUA = open(os.path.join(os.path.dirname(__file__), "..", "common-lib", "src", "main", "resources", "redis",
                        "publish-canary-weight.lua")).read()


def resp(*args):
    out = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


def publish(sock, percent):
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t = time.perf_counter()
    sock.sendall(resp("EVAL", LUA, 2, f"statecraft:canary-weight:version:{DEPLOYMENT_ID}", f"statecraft:canary-weight:current:{DEPLOYMENT_ID}",
                      DEPLOYMENT_ID, percent, "propagation-probe", now, f"statecraft:canary-weight-updates:{DEPLOYMENT_ID}"))
    sock.recv(4096)
    return t


def routed(conn):
    conn.request("GET", "/workload/version", headers={"X-User-Id": "probe-%d" % time.perf_counter_ns()})
    r = conn.getresponse()
    r.read()
    return r.status, r.getheader("X-Statecraft-Routed-To")


def main():
    flips = int(sys.argv[1]) if len(sys.argv) > 1 else 40
    sock = socket.create_connection(REDIS)
    conn = http.client.HTTPConnection(*GATEWAY)
    publish(sock, 0)
    time.sleep(0.5)
    for _ in range(50):
        routed(conn)

    samples = {"to canary": [], "to stable": []}
    bad = timeouts = 0
    for i in range(flips):
        percent, want, key = (100, "canary", "to canary") if i % 2 == 0 else (0, "stable", "to stable")
        t0 = publish(sock, percent)
        while True:
            status, who = routed(conn)
            if status != 200:
                bad += 1
            if who == want:
                samples[key].append((time.perf_counter() - t0) * 1000)
                break
            if time.perf_counter() - t0 > 2:
                timeouts += 1
                break
        time.sleep(0.1)
    publish(sock, 0)

    allms = sorted(samples["to canary"] + samples["to stable"])
    for k, v in samples.items():
        v.sort()
        print(f"{k:10} n={len(v):3}  p50={statistics.median(v):6.1f}ms  max={v[-1]:6.1f}ms")
    print(f"overall    n={len(allms):3}  p50={statistics.median(allms):6.1f}ms  "
          f"p95={allms[max(0, int(len(allms) * .95) - 1)]:6.1f}ms  max={allms[-1]:6.1f}ms")
    print(f"non-200 responses: {bad}   flips that never took effect within 2s: {timeouts}")
    ok = bad == 0 and timeouts == 0 and allms[-1] < 250
    print("PASS" if ok else "FAIL (a flip took 250ms or more, failed, or never landed)")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
