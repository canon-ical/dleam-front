#!/usr/bin/env python3
"""置く側の Worker(app/deploy/)の偽物。前段の試し(screen-front.sh)が /screen/register・/screen/manage の段を通すのに使う。
口の形は app/deploy/src/index.js と同じ(H1a:H2 の置く側の App の形。/jev・/put・/get・/delete、Bearer の token。/copy は無い〈404〉、
欄 `screen` は 400 unknown_field)。本物の Worker の試しは app/deploy/test と
app/worker/test/ci.sh(本物の前段 → 本物の置く側 → dleam.app の Worker)。

  deploy_stub.py <port> <dir> <token>
    <dir>/objects/<db>/<app>/<sha>.html     置いた物
    <dir>/calls.jsonl                        受けた要求(口・db・app・sha256。HTML は書かない)
    <dir>/jev_down・<dir>/put_down・<dir>/get_down・<dir>/delete_down があれば、その口は 503(届かない・置けない)
Jev の答えは HTML の印で決める:`JEV-FAKE-BLOCK:<条>` → block、`JEV-FAKE-TOO-LARGE` → 400 too_large_for_review(本物は片が 8 を越える画面)、
`JEV-FAKE-TRUNCATED` → pass で truncated: true(r1 の形の答え。前段が通さないことを見る)。それ以外は pass。
/jev は {db, app, sha256, html}(1 App)→ {ok, app, verdict, categories, truncated, parts}。
/delete は {db, app, sha256s}(名指した object だけ)・{db, app}(App の全部)・{db}(database の全部)。sha256s だけは 400(本物と同じ)。
"""
import hashlib
import json
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, DIR, TOKEN = int(sys.argv[1]), sys.argv[2], sys.argv[3]
DB_RE = re.compile(r"^[a-z][a-z0-9]{0,19}_[a-z][a-z0-9]{2,19}$")
APP_RE = re.compile(r"^[a-z][a-z0-9]{0,19}$")
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
FIELDS = {"/jev": {"db", "app", "sha256", "html"}, "/put": {"db", "app", "sha256", "html"}, "/get": {"db", "app", "sha256"},
          "/delete": {"db", "app", "sha256s"}}


def path_of(db, app, sha):
    return os.path.join(DIR, "objects", db, app, sha + ".html")


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, obj=None, body=None, ctype="application/json", cache=None):
        data = body if body is not None else json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("content-type", ctype)
        if cache is not None:
            self.send_header("cache-control", cache)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        n = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(n)
        if self.headers.get("authorization") != "Bearer " + TOKEN:
            return self.reply(401, {"ok": False, "error": "unauthorized"})
        if self.headers.get("neon-connection-string") is not None:
            return self.reply(400, {"ok": False, "error": "unknown_field"})
        p = self.path
        if p not in FIELDS:
            return self.reply(404, {"ok": False, "error": "not_found"})
        try:
            b = json.loads(raw)
        except Exception:
            return self.reply(400, {"ok": False, "error": "bad_request"})
        extra = set(b) - FIELDS[p]
        if extra:
            return self.reply(400, {"ok": False, "error": "unknown_field", "fields": sorted(extra)})
        if not DB_RE.match(b.get("db", "")):
            return self.reply(400, {"ok": False, "error": "bad_request"})
        name = p.strip("/")
        log = {"op": name, "db": b["db"]}
        if "app" in b and not APP_RE.match(b["app"]):
            return self.reply(400, {"ok": False, "error": "bad_request"})
        for k in ("app", "sha256", "sha256s"):
            if k in b:
                log[k] = b[k]
        with open(os.path.join(DIR, "calls.jsonl"), "a") as f:
            f.write(json.dumps(log) + "\n")
        if os.path.exists(os.path.join(DIR, name + "_down")):
            return self.reply(503, {"ok": False, "error": "jev_unavailable" if name == "jev" else "store_unavailable"})
        if name == "jev":
            if "JEV-FAKE-TOO-LARGE" in b["html"]:
                return self.reply(400, {"ok": False, "error": "too_large_for_review", "message": "too large", "app": b["app"]})
            if hashlib.sha256(b["html"].encode()).hexdigest() != b["sha256"]:
                return self.reply(400, {"ok": False, "error": "sha256_mismatch"})
            m = re.search(r"JEV-FAKE-BLOCK:([a-z_]+)", b["html"])
            return self.reply(200, {"ok": True, "app": b["app"], "verdict": "block" if m else "pass", "categories": [m.group(1)] if m else [],
                                    "truncated": "JEV-FAKE-TRUNCATED" in b["html"], "parts": 1})
        if name == "put":
            data = b["html"].encode()
            if not SHA_RE.match(b["sha256"]) or hashlib.sha256(data).hexdigest() != b["sha256"]:
                return self.reply(400, {"ok": False, "error": "sha256_mismatch"})
            fp = path_of(b["db"], b["app"], b["sha256"])
            os.makedirs(os.path.dirname(fp), exist_ok=True)
            with open(fp, "wb") as f:
                f.write(data)
            return self.reply(200, {"ok": True, "bytes": len(data)})
        if name == "get":
            fp = path_of(b["db"], b["app"], b["sha256"])
            if not os.path.exists(fp):
                return self.reply(404, {"ok": False, "error": "not_found"})
            with open(fp, "rb") as f:
                # 本物と同じ:画面の中身は byte のまま(text/html で返さない。便 Tgt)
                return self.reply(200, body=f.read(), ctype="application/octet-stream", cache="no-store, no-transform")
        if name == "delete":
            count = 0
            if "sha256s" in b:
                shas = b.get("sha256s")
                if "app" not in b or not isinstance(shas, list) or not all(isinstance(x, str) and SHA_RE.match(x) for x in shas):
                    return self.reply(400, {"ok": False, "error": "bad_request"})
                for sha in set(shas):
                    fp = path_of(b["db"], b["app"], sha)
                    if os.path.exists(fp):
                        os.remove(fp)
                    count += 1
                return self.reply(200, {"ok": True, "deleted": count})
            base = os.path.join(DIR, "objects", b["db"], b["app"]) if "app" in b else os.path.join(DIR, "objects", b["db"])
            for root, _dirs, files in os.walk(base, topdown=False):
                for fn in files:
                    os.remove(os.path.join(root, fn))
                    count += 1
            return self.reply(200, {"ok": True, "deleted": count})


os.makedirs(os.path.join(DIR, "objects"), exist_ok=True)
ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
