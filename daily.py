# -*- coding: utf-8 -*-
"""چالش روزانه: ۱۰ سوال یکسان برای همه؛ نتیجه‌ها در همان دیتابیس حساب‌ها ذخیره می‌شود (هر حساب، هر روز، هر زبان یک بار)."""
import datetime
import sqlite3
import threading
import time

import accounts

TEH = datetime.timezone(datetime.timedelta(hours=3, minutes=30))     # وقت ایران
_conn_fn = None
_lock = threading.Lock()
_last = {}


def setup(conn_fn):
    global _conn_fn
    _conn_fn = conn_fn
    c = conn_fn()
    try:
        with c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS daily(
              date TEXT NOT NULL, lang TEXT NOT NULL, uid INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
              ok INTEGER NOT NULL, n INTEGER NOT NULL, ms INTEGER NOT NULL, ts INTEGER NOT NULL,
              PRIMARY KEY(date, lang, uid));
            """)
    finally:
        c.close()


def teh_date(ts=None):
    return datetime.datetime.fromtimestamp(ts if ts is not None else time.time(), TEH).strftime("%Y-%m-%d")


def left_ms():
    n = datetime.datetime.now(TEH)
    nxt = (n + datetime.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return int((nxt - n).total_seconds() * 1000)


def board(c, date, lang, uid):
    rows = c.execute("SELECT d.uid uid, u.name name, d.ok ok, d.n n, d.ms ms FROM daily d JOIN users u ON u.id=d.uid "
                     "WHERE d.date=? AND d.lang=? ORDER BY d.ok DESC, d.ms ASC, d.ts ASC", (date, lang)).fetchall()
    players, me = [], None
    for i, r in enumerate(rows, 1):
        it = {"rank": i, "nm": r["name"], "ok": r["ok"], "n": r["n"], "ms": r["ms"]}
        if uid is not None and r["uid"] == uid:
            it["me"] = True
            me = {"rank": i, "ok": r["ok"], "n": r["n"], "ms": r["ms"]}
        if i <= 20:
            players.append(it)
    return {"date": date, "players": players, "me": me, "total": len(rows)}


def handle(h, method, url):
    path = url.path
    if not path.startswith("/daily/"):
        return False
    from urllib.parse import parse_qs
    q = parse_qs(url.query)
    g = lambda k, d="": (q.get(k) or [d])[0]
    try:
        if method == "GET" and path == "/daily/info":
            return accounts._send(h, 200, {"date": teh_date(), "left": left_ms(), "now": int(time.time() * 1000)})
        if method == "GET" and path == "/daily/top":
            lang = g("lang", "fa") if g("lang", "fa") in ("fa", "en") else "fa"
            d = g("date") if len(g("date")) == 10 and g("date")[4] == "-" and g("date")[7] == "-" else teh_date()
            c = _conn_fn()
            try:
                u = accounts.user_from(h, c)
                return accounts._send(h, 200, board(c, d, lang, u["id"] if u else None))
            finally:
                c.close()
        if method == "POST" and path == "/daily/submit":
            b = accounts._body(h)
            lang = b.get("lang")
            if lang not in ("fa", "en"):
                raise ValueError
            ok, n, ms = accounts._int(b.get("ok"), 0, 10), accounts._int(b.get("n"), 10, 10), accounts._int(b.get("ms"), 0, 900000)
            if ok > n:
                raise ValueError
            date = teh_date()
            if b.get("date") != date:
                return accounts._send(h, 409, {"e": "date", "date": date})
            c = _conn_fn()
            try:
                u = accounts.user_from(h, c)
                if not u:
                    return accounts._send(h, 401, {"e": "auth"})
                if time.time() - _last.get(u["id"], 0) < 2:
                    return accounts._send(h, 429, {"e": "rate"})
                _last[u["id"]] = time.time()
                dup = False
                with _lock, c:
                    try:
                        c.execute("INSERT INTO daily(date,lang,uid,ok,n,ms,ts) VALUES(?,?,?,?,?,?,?)",
                                  (date, lang, u["id"], ok, n, ms, int(time.time())))
                    except sqlite3.IntegrityError:
                        dup = True
                    c.execute("DELETE FROM daily WHERE date<?", (teh_date(time.time() - 14 * 86400),))
                r = board(c, date, lang, u["id"])
                return accounts._send(h, 200, {"ok": True, "dup": dup, "rank": (r["me"] or {}).get("rank"), "total": r["total"]})
            finally:
                c.close()
    except (ValueError, TypeError, KeyError):
        return accounts._send(h, 400, {"e": "bad"})
    except sqlite3.Error:
        return accounts._send(h, 500, {"e": "db"})
    return accounts._send(h, 404, {"e": "nf"})
