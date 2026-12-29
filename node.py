"""One node: chat with logical clocks, a replicated key-value store and Chandy-Lamport snapshots."""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
ADDRESS = {p.split(":")[0]: p for p in PEERS}   # "node-b" -> "node-b:8000"

lock = threading.Condition()                    # one lock protects all the state below

# chat
lamport = 0
vc = {}                                         # vector clock of this node
log = []                                        # delivered messages, in order
delivered = {}                                  # sender -> how many of its messages are in the log
waiting = []                                    # messages that arrived before their causes

# key-value store
store = {}                                      # key -> list of concurrent {"value", "vc"}
writes = {}                                     # key -> highest own counter used

# bank and snapshots
balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "recording"}

# channels: one FIFO queue per peer
outbox = {p: deque() for p in ADDRESS}
sent = {p: 0 for p in ADDRESS}                  # last sequence number given to an item
received = {p: 0 for p in ADDRESS}              # last sequence number processed from a peer


def send(peer, kind, data):
    """Put an item on the channel to a peer. Call with the lock held."""
    sent[peer] += 1
    outbox[peer].append({"seq": sent[peer], "kind": kind, "data": data})
    lock.notify_all()


def sender(peer):
    """Deliver the queue of one peer in order. An item is removed only after the peer confirmed it."""
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = list(outbox[peer])[:100]
        body = json.dumps({"from": NODE_ID, "items": batch}).encode()
        request = urllib.request.Request(f"http://{ADDRESS[peer]}/internal", body,
                                         {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=1):
                pass
        except OSError:                         # peer unreachable or slow: try the same items again
            time.sleep(0.2)
            continue
        with lock:
            for _ in batch:
                outbox[peer].popleft()


def receive(peer, items):
    """Process each item of a channel exactly once, in the order it was sent."""
    with lock:
        for item in items:
            if item["seq"] != received[peer] + 1:   # a repeat of something already processed
                continue
            received[peer] += 1
            HANDLERS[item["kind"]](peer, item["data"])


# ---------- Parts 1-3: chat ----------

def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
        seen = dict(delivered)                  # what the sender had before this message
        log.append(message)
        delivered[NODE_ID] = delivered.get(NODE_ID, 0) + 1
        for peer in ADDRESS:
            send(peer, "chat", {"message": message, "seen": seen})


def on_chat(peer, data):
    """Show the message when everything its sender had seen is shown here (causal order)."""
    global lamport
    waiting.append(data)
    progress = True
    while progress:
        progress = False
        for item in list(waiting):
            if any(delivered.get(n, 0) < count for n, count in item["seen"].items()):
                continue
            waiting.remove(item)
            message = item["message"]
            lamport = max(lamport, message["lamport"]) + 1
            for n, count in message["vc"].items():
                vc[n] = max(vc.get(n, 0), count)
            vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
            log.append(message)
            delivered[message["from"]] = delivered.get(message["from"], 0) + 1
            progress = True


# ---------- Part 4: replicated store ----------

def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                                  # we already have this version or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    with lock:
        clock = dict(context)
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        clock[NODE_ID] = writes[key]
        version = {"value": value, "vc": clock}
        add_version(key, version)
        for peer in ADDRESS:
            send(peer, "kv", {"key": key, "version": version})


def on_kv(peer, data):
    add_version(data["key"], data["version"])


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------

def transfer(to, amount):
    global balance
    with lock:
        balance -= amount
        send(to, "money", amount)


def on_money(peer, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():         # the money was in flight when the snapshot started
        if peer in snapshot["recording"]:
            snapshot["in_flight"][peer].append(amount)


def record(sid):
    """Record the own state, start recording every incoming channel and send markers."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in ADDRESS}, "recording": set(ADDRESS)}
    for peer in ADDRESS:
        send(peer, "marker", sid)


def on_marker(peer, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["recording"].discard(peer)   # this channel is now complete


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # drop connections that a partition left half open

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        with lock:                              # copy the state under the lock, send it outside
            status, answer = 200, None
            if self.path == "/log":
                answer = {"messages": list(log)}
            elif self.path == "/balance":
                answer = {"balance": balance}
            elif self.path.startswith("/kv/"):
                answer = {"versions": list(store.get(self.path[len("/kv/"):], []))}
            elif self.path.startswith("/snapshot/") and self.path[len("/snapshot/"):] in snapshots:
                s = snapshots[self.path[len("/snapshot/"):]]
                answer = {"done": not s["recording"], "balance": s["balance"],
                          "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            else:
                status, answer = 404, {"error": "not found"}
        self.reply(status, answer)

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            say(body["text"])
        elif self.path == "/internal":
            receive(body["from"], body["items"])
        elif self.path == "/transfer":
            if body["to"] not in ADDRESS or body["amount"] <= 0:
                return self.reply(400, {"error": "unknown node"})
            transfer(body["to"], body["amount"])
        elif self.path == "/snapshot":
            sid = uuid.uuid4().hex
            with lock:
                record(sid)
            return self.reply(200, {"id": sid})
        else:
            return self.reply(404, {"error": "not found"})
        self.reply(200, {"ok": True})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        put(self.path[len("/kv/"):], body["value"], body.get("context") or {})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for p in ADDRESS:
    threading.Thread(target=sender, args=(p,), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
