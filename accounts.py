# -*- coding: utf-8 -*-
"""حساب کاربری + ذخیره‌ی تجربه (XP) و رکوردها روی سرور — فقط با کتابخانه‌ی استاندارد.

* همان فایل دیتابیس لیدربورد (LB_DB) استفاده می‌شود؛ پس همان Volume ماندگار کافی است.
  روی Railway: یک Volume بسازید، مثلاً در /data، و متغیر LB_DB=/data/lb.db را بگذارید.
  بدون Volume، با هر ری‌استارت یا دیپلوی همه‌چیز (حساب‌ها هم) پاک می‌شود.
* رمزها با PBKDF2-SHA256 (۲۴۰ هزار دور + نمک تصادفی) ذخیره می‌شوند و هرگز به‌صورت متن ساده نه.
* نشست‌ها با توکن تصادفی هستند و فقط هش آن‌ها در دیتابیس می‌ماند (۶۰ روز اعتبار).
* بازیابی رمز با ایمیل وجود ندارد. مدیر سرور می‌تواند رمز را عوض کند:
      python accounts.py setpw <نام_کاربری> <رمز_جدید>
"""
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
import time

PBKDF2_ITERS = 240_000
SESSION_DAYS = 60
MAX_BODY = 200 * 1024
NAME_RE = re.compile(r"^[\w\u0600-\u06FF]{3,20}$")
DAY = 86400

_lock = threading.Lock()
_fails, _regs, _prof_last = {}, {}, {}
_conn_fn = None
_ok_n, _ok_modes = (10, 25, 50), {"solo", "ai", "online", "near"}


def setup(conn_fn, ok_n, ok_modes):
    global _conn_fn, _ok_n, _ok_modes
    _conn_fn, _ok_n, _ok_modes = conn_fn, tuple(ok_n), set(ok_modes)
    c = _conn_fn()
    try:
        with c:
            c.execute("PRAGMA foreign_keys=ON")
            c.executescript("""
            CREATE TABLE IF NOT EXISTS users(
              id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE COLLATE NOCASE,
              salt BLOB NOT NULL, pw BLOB NOT NULL, iters INTEGER NOT NULL, created INTEGER NOT NULL,
              es INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS sessions(
              th TEXT PRIMARY KEY, uid INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE, exp INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS xp(
              uid INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE, k TEXT NOT NULL, n TEXT NOT NULL,
              t INTEGER NOT NULL, PRIMARY KEY(uid,k));
            CREATE TABLE IF NOT EXISTS profile(
              uid INTEGER PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE, j TEXT NOT NULL, t INTEGER NOT NULL);
            """)
    finally:
        c.close()


def pid_of(uid):
    return "u%07x" % uid           # با الگوی ^[a-z0-9]{6,32}$ لیدربورد سازگار است


def _hash(pw, salt, iters):
    return hashlib.pbkdf2_hmac("sha256", pw.encode("utf-8"), salt, iters)


def _th(token):
    return hashlib.sha256(token.encode()).hexdigest()


def _ip(h):
    xf = (h.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
    return xf or h.client_address[0] or ""


def _limited(store, key, limit, window):
    now = time.time()
    arr = [t for t in store.get(key, []) if now - t < window]
    store[key] = arr
    if len(store) > 20000:
        store.clear()
    return len(arr) >= limit


def _note(store, key):
    store.setdefault(key, []).append(time.time())


def user_from(h, c=None):
    """(id, name, es) کاربر وارد‌شده یا None."""
    a = h.headers.get("Authorization") or ""
    if not a.startswith("Bearer ") or len(a) > 200:
        return None
    own = c is None
    c = c or _conn_fn()
    try:
        return c.execute("SELECT u.id id, u.name name, u.es es FROM sessions s JOIN users u ON u.id=s.uid "
                         "WHERE s.th=? AND s.exp>?", (_th(a[7:].strip()), int(time.time()))).fetchone()
    finally:
        if own:
            c.close()


def _snapshot(c, u):
    xp = {r["k"]: {"n": r["n"], "t": r["t"]} for r in c.execute("SELECT k,n,t FROM xp WHERE uid=?", (u["id"],))}
    gm = [{"s": r["s"], "n": r["n"], "pc": r["pc"], "m": r["m"], "d": r["ts"] * 1000}
          for r in c.execute("SELECT s,n,pc,m,ts FROM scores WHERE pid=? ORDER BY ts DESC LIMIT 300", (pid_of(u["id"]),))]
    gm.reverse()
    es = c.execute("SELECT es FROM users WHERE id=?", (u["id"],)).fetchone()["es"]
    pr = c.execute("SELECT j FROM profile WHERE uid=?", (u["id"],)).fetchone()
    try:
        prof = json.loads(pr["j"]) if pr else None
    except ValueError:
        prof = None
    return {"user": u["name"], "xp": xp, "es": es, "games": gm, "prof": prof}


def _new_session(c, uid):
    tok = secrets.token_urlsafe(32)
    now = int(time.time())
    c.execute("DELETE FROM sessions WHERE exp<?", (now,))
    c.execute("INSERT INTO sessions(th,uid,exp) VALUES(?,?,?)", (_th(tok), uid, now + SESSION_DAYS * DAY))
    return tok


def _int(v, lo, hi):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v:
        raise ValueError
    v = int(v)
    if not lo <= v <= hi:
        raise ValueError
    return v


def _body(h):
    n = int(h.headers.get("Content-Length") or "0")
    if n < 0 or n > MAX_BODY:
        raise ValueError
    b = json.loads(h.rfile.read(n).decode("utf-8")) if n else {}
    if not isinstance(b, dict):
        raise ValueError
    return b


def _send(h, code, obj=None):
    body = b"" if obj is None else json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    h._send(code, body, "application/json; charset=utf-8" if body else None, {"Cache-Control": "no-store"})
    return True


def handle(h, method, url):
    """اگر مسیر مربوط به حساب بود، پاسخ را می‌دهد و True برمی‌گرداند."""
    path = url.path
    if not (path.startswith("/auth/") or path == "/me" or path.startswith("/me/")):
        return False
    try:
        if method == "GET":
            if path != "/me":
                return _send(h, 404, {"e": "nf"})
            c = _conn_fn()
            try:
                u = user_from(h, c)
                return _send(h, 200, _snapshot(c, u)) if u else _send(h, 401, {"e": "auth"})
            finally:
                c.close()
        b = _body(h)
        if path == "/auth/register":
            return _register(h, b)
        if path == "/auth/login":
            return _login(h, b)
        if path == "/auth/logout":
            c = _conn_fn()
            try:
                a = h.headers.get("Authorization") or ""
                if a.startswith("Bearer "):
                    with c:
                        c.execute("DELETE FROM sessions WHERE th=?", (_th(a[7:].strip()),))
            finally:
                c.close()
            return _send(h, 204)
        c = _conn_fn()
        try:
            with _lock, c:
                u = user_from(h, c)
                if not u:
                    return _send(h, 401, {"e": "auth"})
                return _me_post(h, c, u, path, b)
        finally:
            c.close()
    except (ValueError, TypeError, KeyError, IndexError, UnicodeDecodeError, json.JSONDecodeError):
        return _send(h, 400, {"e": "bad"})
    except sqlite3.Error:
        return _send(h, 500, {"e": "db"})


def _me_post(h, c, u, path, b):
    uid = u["id"]
    if path == "/me/xp":
        d = b.get("d")
        if not isinstance(d, list) or len(d) > 60:
            raise ValueError
        total = 0
        for it in d:
            k, n, v = str(it[0])[:20].lower(), str(it[1])[:20], _int(it[2], 0, 2000)
            total += v
            if total > 6000:
                raise ValueError
            if v:
                c.execute("INSERT INTO xp(uid,k,n,t) VALUES(?,?,?,?) ON CONFLICT(uid,k) DO UPDATE SET t=t+?, n=excluded.n",
                          (uid, k, n, v, v))
        return _send(h, 200, {"ok": True})
    if path == "/me/profile":                      # پروفایل: آمار، دستاوردها، تاریخچه‌ی چالش روزانه (برای ادامه روی دستگاه دیگر)
        d = b.get("d")
        if not isinstance(d, dict) or len(json.dumps(d, ensure_ascii=False)) > 24000:
            raise ValueError
        if time.time() - _prof_last.get(uid, 0) < 2:
            return _send(h, 429, {"e": "rate"})
        _prof_last[uid] = time.time()
        keep = {k: d[k] for k in ("av", "stat", "ach", "dly", "cr") if k in d}
        c.execute("INSERT INTO profile(uid,j,t) VALUES(?,?,?) ON CONFLICT(uid) DO UPDATE SET j=excluded.j, t=excluded.t",
                  (uid, json.dumps(keep, ensure_ascii=False, separators=(",", ":")), int(time.time())))
        return _send(h, 204)
    if path == "/me/es":
        c.execute("UPDATE users SET es=? WHERE id=?", (_int(b.get("es"), 0, 2), uid))
        return _send(h, 204)
    if path == "/me/import":                       # انتقال رکوردهای قدیمیِ همین دستگاه؛ فقط برای حساب خالی
        pid = pid_of(uid)
        if c.execute("SELECT COUNT(*) x FROM scores WHERE pid=?", (pid,)).fetchone()["x"] or \
                c.execute("SELECT COUNT(*) x FROM xp WHERE uid=?", (uid,)).fetchone()["x"]:
            return _send(h, 409, {"e": "not_empty"})
        xp = b.get("xp") if isinstance(b.get("xp"), dict) else {}
        best = 0
        for v in list(xp.values())[:200]:
            try:
                best = max(best, _int((v or {}).get("t"), 0, 5_000_000))
            except (ValueError, AttributeError):
                pass
        if best:
            c.execute("INSERT INTO xp(uid,k,n,t) VALUES(?,?,?,?)", (uid, u["name"].lower()[:20], u["name"][:20], best))
        now = int(time.time())
        gm = b.get("games") if isinstance(b.get("games"), list) else []
        for g in gm[-500:]:
            try:
                n, s = _int(g["n"], 1, 100), _int(g["s"], 0, 100)
                m = str(g.get("m") or "")
                if n not in _ok_n or s > n or m not in _ok_modes:
                    continue
                ts = min(now, _int(g["d"], 0, 4_000_000_000_000) // 1000)
                c.execute("INSERT INTO scores(pid,nm,s,n,pc,m,ts) VALUES(?,?,?,?,?,?,?)",
                          (pid, u["name"][:20], s, n, round(s * 100 / n), m, ts))
            except (KeyError, ValueError, TypeError):
                continue
        return _send(h, 200, _snapshot(c, u))
    return _send(h, 404, {"e": "nf"})


def _register(h, b):
    ip, u, p = _ip(h), b.get("u"), b.get("p")
    if not isinstance(u, str) or not NAME_RE.match(u):
        return _send(h, 400, {"e": "bad_user"})
    if not isinstance(p, str) or not 6 <= len(p) <= 128:
        return _send(h, 400, {"e": "bad_pass"})
    if _limited(_regs, ip, 10, 3600):
        return _send(h, 429, {"e": "rate"})
    salt = os.urandom(16)
    pw = _hash(p, salt, PBKDF2_ITERS)
    c = _conn_fn()
    try:
        with _lock, c:
            try:
                cur = c.execute("INSERT INTO users(name,salt,pw,iters,created) VALUES(?,?,?,?,?)",
                                (u, salt, pw, PBKDF2_ITERS, int(time.time())))
            except sqlite3.IntegrityError:
                return _send(h, 409, {"e": "taken"})
            _note(_regs, ip)
            tok = _new_session(c, cur.lastrowid)
    finally:
        c.close()
    return _send(h, 201, {"token": tok, "user": u, "xp": {}, "es": 0, "games": []})


def _login(h, b):
    ip, u, p = _ip(h), b.get("u"), b.get("p")
    if not isinstance(u, str) or not isinstance(p, str) or len(u) > 40 or len(p) > 128:
        return _send(h, 400, {"e": "bad"})
    k1, k2 = "ip:" + ip, "u:" + u.lower()
    if _limited(_fails, k1, 20, 900) or _limited(_fails, k2, 8, 900):
        return _send(h, 429, {"e": "rate"})
    c = _conn_fn()
    try:
        r = c.execute("SELECT id,name,salt,pw,iters FROM users WHERE name=?", (u,)).fetchone()
        ok = bool(r) and hmac.compare_digest(_hash(p, r["salt"], r["iters"]), r["pw"])
        if not r:
            _hash(p, b"\0" * 16, PBKDF2_ITERS)            # زمان پاسخ برای کاربر ناموجود هم مشابه باشد
        if not ok:
            _note(_fails, k1)
            _note(_fails, k2)
            return _send(h, 401, {"e": "bad_login"})
        _fails.pop(k2, None)
        with _lock, c:
            tok = _new_session(c, r["id"])
        data = _snapshot(c, {"id": r["id"], "name": r["name"]})
    finally:
        c.close()
    data["token"] = tok
    return _send(h, 200, data)


if __name__ == "__main__":       # ابزار مدیر: تغییر رمز یک کاربر
    if len(sys.argv) == 4 and sys.argv[1] == "setpw":
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import server                    # noqa: برای خواندن همان مسیر LB_DB
        setup(server.lb_conn, server.LB_N, server.LB_MODES)
        name, pw = sys.argv[2], sys.argv[3]
        if not 6 <= len(pw) <= 128:
            sys.exit("رمز باید ۶ تا ۱۲۸ کاراکتر باشد")
        salt = os.urandom(16)
        c = _conn_fn()
        with c:
            n = c.execute("UPDATE users SET salt=?, pw=?, iters=? WHERE name=?",
                          (salt, _hash(pw, salt, PBKDF2_ITERS), PBKDF2_ITERS, name)).rowcount
            c.execute("DELETE FROM sessions WHERE uid IN (SELECT id FROM users WHERE name=?)", (name,))
        print("رمز عوض شد" if n else "کاربری با این نام پیدا نشد")
    else:
        print("استفاده: python accounts.py setpw <نام_کاربری> <رمز_جدید>")
