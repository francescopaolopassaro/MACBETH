#!/usr/bin/env python3
"""Smoke test of the two server images on a local Docker: `python docker/test-images.py [tag]`.

First login and forced password change, data kept over a restart and `kill -9`, tenant state, with the Redis of the image and with an external one.
It creates and removes containers, volumes and a network whose names begin with `mbtest`; ports 28080 must be free.
"""
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

TAG = sys.argv[1] if len(sys.argv) > 1 else "0.2.1"
IMAGES = {"net": "digitalsolutionsdotit/macbeth-server", "rust": "digitalsolutionsdotit/macbeth-server-rust"}
BASE = "http://127.0.0.1:28080/api/v1"
NEW_PASSWORD = "image-test-password-1234"


def docker(*args, check=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and result.returncode:
        raise SystemExit(f"docker {' '.join(args[:3])}: {result.stderr[-600:]}")
    return result.stdout + result.stderr


def call(method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(BASE + path, method=method, headers=headers,
                                     data=None if body is None else json.dumps(body).encode())
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()
    except OSError as error:
        return 0, str(error).encode()


def wait():
    for _ in range(100):
        if call("GET", "/health")[0] == 200:
            return
        time.sleep(0.3)
    raise SystemExit("the server did not start:\n" + docker("logs", "mbtest-server")[-2000:])


def login(password):
    status, body = call("POST", "/auth/login", {"username": "admin", "password": password})
    return status, json.loads(body) if status == 200 else {}


def answer(method, path, token, body=None):
    status, raw = call(method, path, body, token)
    return json.loads(raw) if status < 300 and raw else {"status": status}


def state_and_crash(token):
    """Tenant state in the Redis, then `kill -9` with a lease taken, a message acknowledged and a committed offset."""
    once = {"tenant": "acme", "key": "order-1", "ttlSeconds": 600}
    expect("deduplication: the first time", answer("POST", "/state/dedup", token, once).get("first"), True)
    expect("deduplication: the second", answer("POST", "/state/dedup", token, once).get("first"), False)
    call("POST", "/state/presence/pump", {"tenant": "acme", "ttlSeconds": 600}, token)
    expect("presence", answer("GET", "/state/presence/pump?tenant=acme", token).get("online"), True)
    limit = {"tenant": "acme", "key": "pump", "limit": 1, "windowSeconds": 600}
    expect("rate limit per device", [call("POST", "/state/ratelimit", limit, token)[0] for _ in range(2)], [200, 429])
    call("PUT", "/state/shadow/pump/desired", {"tenant": "acme", "json": '{"on":true}'}, token)
    expect("device shadow", call("GET", "/state/shadow/pump?tenant=acme", token=token)[0], 200)
    lock = {"tenant": "acme", "owner": "one", "ttlSeconds": 600}
    held = answer("POST", "/state/locks/job", token, lock)
    expect("lock taken", held.get("acquired"), True)
    expect("lock refused to another owner", call("POST", "/state/locks/job", dict(lock, owner="two"), token)[0], 409)

    expect("new stream", call("POST", "/streams", {"name": "all", "rules": []}, token)[0] < 300, True)
    for number in range(3):
        call("POST", "/messages", {"topic": "a/b", "payload": str(number)}, token)
    leases = answer("POST", "/queues/kept/dequeue?max=2", token)
    expect("two leases", len(leases), 2)
    call("POST", "/queues/kept/ack", {"token": leases[0]["token"]}, token)
    read = answer("GET", "/streams/all/read?group=g&max=2", token)
    call("POST", "/streams/all/commit", {"group": "g", "nextOffset": read["nextOffset"]}, token)

    docker("kill", "--signal", "KILL", "mbtest-server")
    docker("start", "mbtest-server")
    wait()
    token = login(NEW_PASSWORD)[1].get("token")
    stats = answer("GET", "/queues/kept/stats", token)
    expect("after kill -9 the two unacknowledged messages are there, the acknowledged one is not",
           stats.get("ready", 0) + stats.get("inFlight", 0) + stats.get("delayed", 0), 2)
    again = answer("GET", "/streams/all/read?group=g&max=10", token)
    expect("after kill -9 the group goes on from its commit", len(again.get("records", [])), 1)
    expect("after kill -9 the lock is still held, with its token",
           answer("GET", "/state/locks/job?tenant=acme", token).get("token"), held["token"])
    expect("after kill -9 the deduplication key is still known",
           answer("POST", "/state/dedup", token, once).get("first"), False)


def expect(what, actual, wanted):
    if actual != wanted:
        raise SystemExit(f"FAILED {what}: {actual!r}, expected {wanted!r}")
    print("  ok", what)


def clean():
    docker("rm", "-f", "mbtest-server", "mbtest-redis", check=False)
    docker("volume", "rm", "mbtest-data", check=False)
    docker("network", "rm", "mbtest", check=False)


try:
    for kind, image in IMAGES.items():
        for external in (False, True):
            print(kind, "with an external Redis" if external else "with its own Redis")
            clean()
            docker("network", "create", "mbtest")
            environment = []
            if external:
                docker("run", "-d", "--name", "mbtest-redis", "--network", "mbtest", "redis:7-alpine")
                name = "ConnectionStrings__redis" if kind == "net" else "MACBETH_REDIS"
                environment = ["-e", name + "=mbtest-redis:6379"]
            docker("run", "-d", "--name", "mbtest-server", "--network", "mbtest", "-p", "127.0.0.1:28080:8080",
                   "-v", "mbtest-data:/data", *environment, f"{image}:{TAG}")
            wait()
            first = re.search(r"first password of the user 'admin'.*?: (\S+)", docker("logs", "mbtest-server")).group(1)
            expect("admin/admin is refused from outside", login("admin")[0], 401)
            status, session = login(first)
            expect("the generated password works", (status, session.get("mustChangePassword")), (200, True))
            token = session["token"]
            expect("nothing before the change", call("GET", "/queues", token=token)[0], 423)
            body = {"currentPassword": first, "newPassword": NEW_PASSWORD}
            expect("password change", call("POST", "/auth/password", body, token)[0], 204)
            expect("new queue", call("POST", "/queues", {"name": "kept"}, token)[0], 201)
            if external:
                expect("the account is in the external Redis",
                       docker("exec", "mbtest-redis", "redis-cli", "dbsize").strip() != "0", True)
            docker("restart", "mbtest-server")
            wait()
            status, session = login(NEW_PASSWORD)
            expect("the password is kept over a restart", status, 200)
            expect("the queue too", call("GET", "/queues/kept/stats", token=session.get("token"))[0], 200)
            state_and_crash(session["token"])
    print("all passed")
finally:
    clean()
