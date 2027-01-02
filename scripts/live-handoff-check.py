"""Exercise a disposable Galpi workspace during a planned handoff. No retries."""

import argparse
import concurrent.futures
import json
import time
import uuid
from email.parser import BytesParser
from email.policy import default
from urllib.request import Request, urlopen

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("base_url")
parser.add_argument("--seconds", type=int, default=75)
args = parser.parse_args()
base = args.base_url.rstrip("/") + "/api/v1/artifact/workspaces/test/collections/pages/artifacts/"
prefix = uuid.uuid4().hex[:12]


def request(name, suffix="", data=None):
    headers = {"Content-Type": "multipart/form-data; boundary=galpi"} if data else {}
    req = Request(base + name + suffix, data, headers, method="PUT" if data else "GET")
    with urlopen(req, timeout=200) as resp:
        if resp.status != 200:
            raise ValueError(resp.status)
        return resp.headers["Content-Type"], resp.read()


def write(name):
    meta = json.dumps({"parent": "", "operation": "write-" + name})
    body = (
        '--galpi\r\nContent-Disposition: form-data; name="metadata"\r\n'
        f'Content-Type: application/json\r\n\r\n{meta}\r\n'
        '--galpi\r\nContent-Disposition: form-data; name="body"\r\n'
        f'Content-Type: application/octet-stream\r\n\r\nhello-{name}\r\n--galpi--\r\n'
    )
    return json.loads(request(name, data=body.encode())[1])["revision"]


def check(name, rev, full=False):
    if not rev or json.loads(request(name, "/head")[1])["revision"] != rev:
        raise ValueError("revision mismatch")
    if full:
        kind, data = request(name, "?operation=write-" + name)
        msg = BytesParser(policy=default).parsebytes(
            f"Content-Type: {kind}\r\n\r\n".encode() + data
        )
        if ("hello-" + name).encode() not in [p.get_payload(decode=True) for p in msg.iter_parts()]:
            raise ValueError("body mismatch")


def gateway(phase):
    with urlopen(args.base_url.rstrip("/") + "/handoff/status", timeout=5) as resp:
        status = json.load(resp)
    if status["Phase"] != phase or status["Uncertain"]:
        raise SystemExit(f"expected healthy {phase} gateway, got {status}")
    return status


if args.seconds < 1:
    parser.error("--seconds must be positive")
before = gateway("blue")
seed = write(prefix)
check(prefix, seed, True)
print("seed verified", prefix, flush=True)


def exercise(i):
    name = f"{prefix}-{i}"
    start = time.monotonic()
    mode = "read" if i % 2 else "write"
    try:
        rev = write(name) if mode == "write" else check(prefix, seed)
        return mode, time.monotonic() - start, name, rev
    except Exception as err:
        print(mode, name, err, flush=True)
        return "error", time.monotonic() - start, name, None


with concurrent.futures.ThreadPoolExecutor(max_workers=100) as pool:
    jobs = []
    for i in range(args.seconds * 8):
        jobs.append(pool.submit(exercise, i))
        time.sleep(0.125)
    results = [job.result() for job in jobs]
    for mode in ("read", "write", "error"):
        times = [dt for op, dt, _, _ in results if op == mode]
        print(mode, len(times), "over_1s", sum(t > 1 for t in times), "max_s", max(times, default=0))
    after = gateway("green")
    if after["Queued"] <= before["Queued"] or after["Pending"]:
        raise SystemExit(f"no completed queue drain observed: {after}")
    print("queued", after["Queued"] - before["Queued"])
    writes = [(n, rev) for op, _, n, rev in results if op == "write"]
    for name, rev in [(prefix, seed)] + writes:
        check(name, rev, True)
    print("verified", len(writes) + 1)
    if any(op == "error" for op, *_ in results):
        raise SystemExit(1)
