#!/usr/bin/env python3
"""All-routes HTTP performance benchmark for a live Galpi cluster.

Benchmarks all 28 public Galpi routes (collections, artifacts, blobs,
collection-scoped blobs, blob_hash references, releases, health, metrics)
at configurable concurrency, plus a realistic mixed concurrent workload.

Zero third-party dependencies (Python 3 standard library only).
"""
import argparse
import concurrent.futures
import hashlib
import http.client
import json
import os
import random
import statistics
import sys
import threading
import time
import urllib.parse


class ClientPool:
    """Thread-local HTTP/1.1 keep-alive connection helper."""

    def __init__(self, base_url: str, timeout: float = 30.0):
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"invalid base URL: {base_url}")
        self.scheme = parsed.scheme
        self.host = parsed.hostname
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.base_path = parsed.path.rstrip("/")
        self.timeout = timeout
        self._local = threading.local()

    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            cls = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
            conn = cls(self.host, self.port, timeout=self.timeout)
            self._local.conn = conn
        return conn

    def _reset(self):
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    def request(self, method: str, path: str, body: bytes | None = None, headers: dict | None = None):
        hdrs = {"Connection": "keep-alive"}
        if headers:
            hdrs.update(headers)
        full_path = self.base_path + path
        for attempt in range(2):
            conn = self._conn()
            try:
                conn.request(method, full_path, body=body, headers=hdrs)
                resp = conn.getresponse()
                data = resp.read()
                return resp.status, data
            except (http.client.HTTPException, OSError):
                self._reset()
                if attempt == 1:
                    raise
        raise RuntimeError("unreachable")


def multipart_artifact(meta: dict, body_bytes: bytes, boundary: str = "----GalpiBenchAllRoutes"):
    meta_bytes = json.dumps(meta).encode()
    payload = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="metadata"\r\n'
        f"Content-Type: application/json\r\n\r\n"
    ).encode() + meta_bytes + (
        f"\r\n--{boundary}\r\n"
        f'Content-Disposition: form-data; name="body"; filename="payload.bin"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + body_bytes + f"\r\n--{boundary}--\r\n".encode()
    return payload, f"multipart/form-data; boundary={boundary}"


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = max(0, min(len(sorted_vals) - 1, int(len(sorted_vals) * pct) - 1))
    return sorted_vals[idx]


def run_bench(name: str, count: int, concurrency: int, fn):
    latencies: list[float] = []
    errors = 0
    lock = threading.Lock()
    t0 = time.perf_counter()

    def worker(i: int):
        nonlocal errors
        ts = time.perf_counter()
        try:
            ok = fn(i)
            dt = (time.perf_counter() - ts) * 1000.0
            with lock:
                if ok:
                    latencies.append(dt)
                else:
                    errors += 1
        except Exception:
            with lock:
                errors += 1

    if concurrency <= 1:
        for i in range(count):
            worker(i)
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
            futs = [ex.submit(worker, i) for i in range(count)]
            for f in futs:
                f.result()

    total = time.perf_counter() - t0
    latencies.sort()
    ok_count = len(latencies)
    return {
        "route": name,
        "concurrency": concurrency,
        "count": count,
        "ok": ok_count,
        "errors": errors,
        "total_s": round(total, 3),
        "rps": round(ok_count / total, 2) if total > 0 else 0.0,
        "p50_ms": round(statistics.median(latencies), 2) if latencies else 0.0,
        "p95_ms": round(percentile(latencies, 0.95), 2),
        "p99_ms": round(percentile(latencies, 0.99), 2),
        "max_ms": round(max(latencies), 2) if latencies else 0.0,
    }


def main():
    parser = argparse.ArgumentParser(description="Benchmark all Galpi HTTP routes.")
    parser.add_argument("--url", default="http://127.0.0.1:8081", help="Galpi base URL")
    parser.add_argument("--workspace", default=f"bench-{int(time.time())}", help="Workspace name")
    parser.add_argument("--write-count", type=int, default=20, help="Requests per write route")
    parser.add_argument("--read-count", type=int, default=60, help="Requests per read route")
    parser.add_argument("--read-concurrency", type=int, default=8, help="Concurrency for read routes")
    parser.add_argument("--artifact-bytes", type=int, default=4096, help="Artifact payload bytes (default 4 KiB)")
    parser.add_argument("--blob-bytes", type=int, default=65536, help="Blob payload bytes (default 64 KiB)")
    parser.add_argument("--mixed-duration", type=float, default=8.0, help="Mixed workload duration seconds")
    parser.add_argument("--mixed-concurrency", type=int, default=12, help="Mixed workload concurrency")
    parser.add_argument("--json-out", default="", help="Optional JSON output file path")
    args = parser.parse_args()

    pool = ClientPool(args.url)
    ws = args.workspace
    art_base = f"/api/v1/artifact/workspaces/{ws}/collections"
    blob_base = f"/api/v1/blobs/workspaces/{ws}"
    doc_payload = os.urandom(args.artifact_bytes)
    blob_payload = os.urandom(args.blob_bytes)
    blob_hash = hashlib.sha256(blob_payload).hexdigest()

    results = []

    # 0. Health / readiness / metrics baseline
    results.append(run_bench("GET /healthz", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", "/healthz")[0] == 200))
    results.append(run_bench("GET /readyz", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", "/readyz")[0] == 200))
    results.append(run_bench("GET /metrics", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", "/metrics")[0] == 200))

    # 1. Collection CRUD
    results.append(run_bench("PUT /collections/{col} (upsert)", args.write_count, 1,
                             lambda i: pool.request("PUT", f"{art_base}/assets",
                                                    json.dumps({"blob_enabled": True}).encode(),
                                                    {"Content-Type": "application/json"})[0] == 200))
    # Also register pages (blob_enabled=false)
    st, _ = pool.request("PUT", f"{art_base}/pages", b'{"blob_enabled":false}', {"Content-Type": "application/json"})
    assert st == 200, f"setup pages failed: {st}"

    results.append(run_bench("GET /collections/{col}", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/assets")[0] == 200))
    results.append(run_bench("GET /collections (list)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}?limit=100")[0] == 200))

    # 2. Artifact writes, updates, retries, reads, metadata
    revs = {}
    ops = {}

    def do_rev_write(i):
        op = f"op-write-{i}"
        body, ct = multipart_artifact({"actor": "bench", "operation": op}, doc_payload)
        st, data = pool.request("PUT", f"{art_base}/pages/artifacts/doc-{i}", body, {"Content-Type": ct})
        if st == 200:
            revs[i] = json.loads(data)["revision"]
            ops[i] = op
            return True
        return False

    results.append(run_bench("PUT /artifacts/{name} (create 4KiB)", args.write_count, 1, do_rev_write))

    updated_revs = {}

    def do_rev_update(i):
        parent = revs[i]
        op = f"op-upd-{i}"
        body, ct = multipart_artifact({"parent": parent, "actor": "bench", "operation": op}, doc_payload)
        st, data = pool.request("PUT", f"{art_base}/pages/artifacts/doc-{i}", body, {"Content-Type": ct})
        if st == 200:
            updated_revs[i] = json.loads(data)["revision"]
            return True
        return False

    results.append(run_bench("PUT /artifacts/{name} (update CAS)", args.write_count, 1, do_rev_update))

    def do_rev_retry(i):
        idx = i % args.write_count
        body, ct = multipart_artifact({"actor": "bench", "operation": ops[idx]}, doc_payload)
        st, _ = pool.request("PUT", f"{art_base}/pages/artifacts/doc-{idx}", body, {"Content-Type": ct})
        return st == 200

    results.append(run_bench("PUT /artifacts/{name} (idempotent retry)", args.write_count, 1, do_rev_retry))
    results.append(run_bench("GET /artifacts/{name}/revisions/{rev} (QueryLocal)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/artifacts/doc-{i % args.write_count}/revisions/{updated_revs[i % args.write_count]}")[0] == 200))
    results.append(run_bench("GET /artifacts/{name}?operation=... (lookup)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/artifacts/doc-{i % args.write_count}?operation={ops[i % args.write_count]}")[0] == 200))
    results.append(run_bench("GET /artifacts/{name}/head", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/artifacts/doc-{i % args.write_count}/head")[0] == 200))
    results.append(run_bench("GET /artifacts/{name}/versions", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/artifacts/doc-{i % args.write_count}/versions")[0] == 200))
    results.append(run_bench("GET /artifacts (list)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/artifacts?limit=100")[0] == 200))

    # 3. Direct Blob routes
    def do_blob_write(i):
        p = blob_payload[:-4] + i.to_bytes(4, "big")
        st, _ = pool.request("POST", blob_base, p, {"Content-Type": "application/octet-stream"})
        return st in (200, 201)

    results.append(run_bench("POST /blobs (write 64KiB)", args.write_count, 1, do_blob_write))
    st, _ = pool.request("POST", blob_base, blob_payload, {"Content-Type": "application/octet-stream"})
    assert st in (200, 201)
    results.append(run_bench("POST /blobs (dedup retry 64KiB)", args.write_count, 1,
                             lambda i: pool.request("POST", blob_base, blob_payload, {"Content-Type": "application/octet-stream"})[0] == 200))
    results.append(run_bench("GET /blobs/{sha256} (read 64KiB)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{blob_base}/{blob_hash}")[0] == 200))
    results.append(run_bench("GET /blobs/{sha256} (range 16KiB)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{blob_base}/{blob_hash}", headers={"Range": "bytes=0-16383"})[0] == 206))

    # 4. Collection-scoped Blob & blob_hash Artifact Reference routes
    col_hashes = {}

    def do_col_blob_write(i):
        p = blob_payload[:-4] + (10000 + i).to_bytes(4, "big")
        h = hashlib.sha256(p).hexdigest()
        st, _ = pool.request("POST", f"{art_base}/assets/blobs", p, {"Content-Type": "application/octet-stream"})
        if st in (200, 201):
            col_hashes[i] = h
            return True
        return False

    results.append(run_bench("POST /collections/{col}/blobs (write 64KiB)", args.write_count, 1, do_col_blob_write))
    results.append(run_bench("GET /collections/{col}/blobs/{sha256} (read)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/assets/blobs/{col_hashes[i % args.write_count]}")[0] == 200))

    def do_blob_ref_write(i):
        payload = json.dumps({
            "operation": f"op-blobref-{i}",
            "actor": "bench",
            "blob_hash": col_hashes[i],
            "content_type": "application/octet-stream",
            "filename": f"asset-{i}.bin",
        }).encode()
        st, _ = pool.request("PUT", f"{art_base}/assets/artifacts/asset-{i}", payload, {"Content-Type": "application/json"})
        return st == 200

    results.append(run_bench("PUT /artifacts/{name} (JSON blob_hash ref)", args.write_count, 1, do_blob_ref_write))

    # 5. Releases, activation, rollback, active, history
    rel_ids = []

    def do_rel_create(i):
        rid = f"rel-{i:03d}"
        payload = json.dumps({
            "id": rid,
            "references": [{"name": f"doc-{i}", "revision": updated_revs[i]}],
        }).encode()
        st, _ = pool.request("POST", f"{art_base}/pages/releases", payload, {"Content-Type": "application/json"})
        if st == 200:
            rel_ids.append(rid)
            return True
        return False

    results.append(run_bench("POST /releases (create)", args.write_count, 1, do_rel_create))
    results.append(run_bench("GET /releases/{id} (QueryLocal)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/releases/{rel_ids[i % len(rel_ids)]}")[0] == 200))
    results.append(run_bench("GET /releases (list)", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/releases?limit=100")[0] == 200))

    gen_state = {"gen": 0}

    def do_activate(i):
        rid = rel_ids[i % len(rel_ids)]
        payload = json.dumps({
            "release_id": rid,
            "expected_generation": gen_state["gen"],
            "operation": f"op-act-{i}",
        }).encode()
        st, data = pool.request("PUT", f"{art_base}/pages/active", payload, {"Content-Type": "application/json"})
        if st == 200:
            gen_state["gen"] = json.loads(data)["generation"]
            return True
        return False

    results.append(run_bench("PUT /active (activate)", min(10, args.write_count), 1, do_activate))

    def do_rollback(i):
        payload = json.dumps({
            "release_id": rel_ids[0],
            "expected_generation": gen_state["gen"],
            "operation": f"op-rb-{i}",
        }).encode()
        st, data = pool.request("PUT", f"{art_base}/pages/active", payload, {"Content-Type": "application/json"})
        if st == 200:
            gen_state["gen"] = json.loads(data)["generation"]
            return True
        return False

    results.append(run_bench("PUT /active (rollback)", min(10, args.write_count), 1, do_rollback))
    results.append(run_bench("GET /active", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/active")[0] == 200))
    results.append(run_bench("GET /history", args.read_count, args.read_concurrency,
                             lambda i: pool.request("GET", f"{art_base}/pages/history?limit=100")[0] == 200))

    # 6. Mixed realistic concurrent workload
    mixed_lats = []
    mixed_errs = 0
    mixed_lock = threading.Lock()
    mixed_counter = {"n": 0}
    stop_at = time.perf_counter() + args.mixed_duration

    def mixed_worker(wid: int):
        nonlocal mixed_errs
        rng = random.Random(1000 + wid)
        while time.perf_counter() < stop_at:
            r = rng.random()
            ts = time.perf_counter()
            ok = False
            try:
                if r < 0.55:
                    idx = rng.randrange(args.write_count)
                    ok = pool.request("GET", f"{art_base}/pages/artifacts/doc-{idx}/revisions/{updated_revs[idx]}")[0] == 200
                elif r < 0.70:
                    rid = rel_ids[rng.randrange(len(rel_ids))]
                    ok = pool.request("GET", f"{art_base}/pages/releases/{rid}")[0] == 200
                elif r < 0.85:
                    idx = rng.randrange(args.write_count)
                    ok = pool.request("GET", f"{art_base}/pages/artifacts/doc-{idx}/head")[0] == 200
                elif r < 0.95:
                    with mixed_lock:
                        mixed_counter["n"] += 1
                        seq = mixed_counter["n"]
                    body, ct = multipart_artifact({"actor": "mixed", "operation": f"op-mix-{seq}"}, doc_payload)
                    ok = pool.request("PUT", f"{art_base}/pages/artifacts/mix-{seq}", body, {"Content-Type": ct})[0] == 200
                elif r < 0.98:
                    idx = rng.randrange(args.write_count)
                    ok = pool.request("GET", f"{art_base}/assets/blobs/{col_hashes[idx]}")[0] == 200
                else:
                    ok = pool.request("GET", "/metrics")[0] == 200
            except Exception:
                ok = False
            dt = (time.perf_counter() - ts) * 1000.0
            with mixed_lock:
                if ok:
                    mixed_lats.append(dt)
                else:
                    mixed_errs += 1

    mt0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.mixed_concurrency) as ex:
        futs = [ex.submit(mixed_worker, wid) for wid in range(args.mixed_concurrency)]
        for f in futs:
            f.result()
    mtot = time.perf_counter() - mt0
    mixed_lats.sort()
    mixed_res = {
        "route": f"MIXED (70% imm-read, 15% head, 10% write, 3% blob, 2% metrics)",
        "concurrency": args.mixed_concurrency,
        "count": len(mixed_lats) + mixed_errs,
        "ok": len(mixed_lats),
        "errors": mixed_errs,
        "total_s": round(mtot, 3),
        "rps": round(len(mixed_lats) / mtot, 2) if mtot > 0 else 0.0,
        "p50_ms": round(statistics.median(mixed_lats), 2) if mixed_lats else 0.0,
        "p95_ms": round(percentile(mixed_lats, 0.95), 2),
        "p99_ms": round(percentile(mixed_lats, 0.99), 2),
        "max_ms": round(max(mixed_lats), 2) if mixed_lats else 0.0,
    }
    results.append(mixed_res)

    # Print Markdown table
    print("| Route | Conc | OK/Total | Err | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in results:
        print(f"| `{r['route']}` | {r['concurrency']} | {r['ok']}/{r['count']} | {r['errors']} | {r['rps']:.2f} | {r['p50_ms']:.2f} | {r['p95_ms']:.2f} | {r['p99_ms']:.2f} | {r['max_ms']:.2f} |")

    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump({"url": args.url, "workspace": ws, "results": results}, f, indent=2)

    total_errors = sum(r["errors"] for r in results)
    if total_errors > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
