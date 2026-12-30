"""Хранение данных бота на его сервере: база SQLite в папке службы (доступ — владельцу).

Раньше всё лежало в Upstash; у него лимит, и, когда он кончился, бот не смог прочитать ни сделки, ни ключи. Теперь:
  * каждая запись сразу на диске (synchronous=FULL) — перезапуск и перезагрузка сервера её не теряют;
  * раз в сутки — копия базы рядом (хранятся последние KEEP_COPIES) и копия настроек в Upstash на случай потери сервера;
  * прежние данные переносятся один раз: сами из Upstash, когда он отвечает, или из его файла Export (RDB) — /upload.
Пока перенос не случился, база пустая и бот ничего не пишет: пустой список монет не должен лечь поверх настоящего.
Команды — те же, что понимал Upstash: SET, GET, DEL, EXPIRE, TTL, RPUSH, LLEN, LRANGE."""

import asyncio
import hashlib
import json
import mmap
import os
import secrets
import sqlite3
import struct
import threading
import time

DIR = os.environ.get("STATE_DIRECTORY")  # задаёт systemd (StateDirectory); нет — работаем по-старому, через Upstash
PATH = os.path.join(DIR.split(":")[0], "state.db") if DIR else None
UPLOAD_FILE = "/var/lib/htx-upload/db.rdb"   # сюда страница загрузки (ops_server.py) кладёт файл
UPLOAD_SEC = 3600
KEEP_COPIES = 5
SPLIT = {"arb:config"}   # большой словарь: храним по полям и пишем только изменившиеся
STATE_KEYS = ("arb:", "spread_bot:")
MAIN_KEY = "arb:config"  # без него это не база бота

_lock = threading.Lock()
_db = None
_fields = {}   # ключ из SPLIT → {поле: что записано}


def enabled():
    return PATH is not None


def _con():
    global _db
    if _db is None:
        fd = os.open(PATH, os.O_RDWR | os.O_CREAT, 0o600)
        os.close(fd)
        db = sqlite3.connect(PATH, check_same_thread=False, isolation_level=None)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        for q in ("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT NOT NULL, exp REAL)",
                  "CREATE TABLE IF NOT EXISTS fields(k TEXT, f TEXT, n INTEGER, v TEXT NOT NULL, PRIMARY KEY(k, f))",
                  "CREATE TABLE IF NOT EXISTS lists(id INTEGER PRIMARY KEY, k TEXT NOT NULL, old INTEGER NOT NULL, v TEXT NOT NULL)",
                  "CREATE INDEX IF NOT EXISTS lists_k ON lists(k, old, id)",
                  "CREATE TABLE IF NOT EXISTS lexp(k TEXT PRIMARY KEY, exp REAL)",
                  "CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)"):
            db.execute(q)
        _db = db
    return _db


class _tx:
    """Всё внутри записывается целиком или не записывается вовсе."""

    def __enter__(self):
        _lock.acquire()
        try:
            self.db = _con()
            self.db.execute("BEGIN IMMEDIATE")
        except BaseException:
            _lock.release()
            raise
        return self.db

    def __exit__(self, t, e, tb):
        try:
            self.db.execute("ROLLBACK" if t else "COMMIT")
            if t:
                _fields.clear()
        finally:
            _lock.release()


def meta(k):
    with _lock:
        r = _con().execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r[0] if r else None


def set_meta(k, v):
    with _tx() as db:
        db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (k, v))


_ready = {"on": False}


def ready():
    """Прежние данные уже перенесены — можно читать и писать."""
    if not _ready["on"] and enabled() and not _ready.get("busy"):
        _ready["on"] = bool(meta("moved"))
    return _ready["on"]


# ---------- команды ----------

def _set(db, k, v, exp=None):
    v = v if isinstance(v, str) else str(v)
    if k in SPLIT:
        try:
            d = json.loads(v)
        except ValueError:
            d = None
        if isinstance(d, dict) and d:
            new = {f: json.dumps(x, ensure_ascii=False) for f, x in d.items()}
            old = _fields.get(k)
            if old is None:
                old = dict(db.execute("SELECT f, v FROM fields WHERE k=?", (k,)).fetchall())
            db.execute("DELETE FROM kv WHERE k=?", (k,))
            db.executemany("INSERT OR REPLACE INTO fields VALUES(?,?,?,?)",
                           [(k, f, n, x) for n, (f, x) in enumerate(new.items()) if old.get(f) != x])
            db.executemany("DELETE FROM fields WHERE k=? AND f=?", [(k, f) for f in old if f not in new])
            _fields[k] = new
            return
        db.execute("DELETE FROM fields WHERE k=?", (k,))
        _fields.pop(k, None)
    db.execute("INSERT OR REPLACE INTO kv VALUES(?,?,?)", (k, v, exp))


def _get(db, k):
    if k in SPLIT:
        rows = db.execute("SELECT f, v FROM fields WHERE k=? ORDER BY n, rowid", (k,)).fetchall()
        if rows:
            return "{" + ", ".join(f"{json.dumps(f, ensure_ascii=False)}: {v}" for f, v in rows) + "}"
    r = db.execute("SELECT v, exp FROM kv WHERE k=?", (k,)).fetchone()
    return r[0] if r and (r[1] is None or r[1] > time.time()) else None


def _run(cmd, *a):
    cmd = cmd.upper()
    if cmd == "GET":
        with _lock:
            return _get(_con(), a[0])
    if cmd == "LLEN":
        with _lock:
            return _con().execute("SELECT COUNT(*) FROM lists WHERE k=?", (a[0],)).fetchone()[0]
    if cmd == "LRANGE":
        i, j = int(a[1]), int(a[2])
        if i < 0 or j < -1:
            raise ValueError("LRANGE с конца списка не нужен и не сделан")
        with _lock:
            return [r[0] for r in _con().execute("SELECT v FROM lists WHERE k=? ORDER BY old DESC, id LIMIT ? OFFSET ?",
                                                 (a[0], -1 if j == -1 else max(j - i + 1, 0), i))]
    with _tx() as db:
        if cmd == "SET":
            _set(db, a[0], a[1])
            return "OK"
        if cmd == "DEL":
            n = 0
            for k in a:
                n += sum(db.execute(f"DELETE FROM {t} WHERE k=?", (k,)).rowcount for t in ("kv", "fields", "lists", "lexp"))
                _fields.pop(k, None)
            return int(n > 0)
        if cmd == "RPUSH":
            db.executemany("INSERT INTO lists(k, old, v) VALUES(?,0,?)", [(a[0], v) for v in a[1:]])
            return db.execute("SELECT COUNT(*) FROM lists WHERE k=?", (a[0],)).fetchone()[0]
        if cmd == "EXPIRE":
            exp = time.time() + float(a[1])
            if db.execute("SELECT 1 FROM lists WHERE k=? LIMIT 1", (a[0],)).fetchone():
                db.execute("INSERT OR REPLACE INTO lexp VALUES(?,?)", (a[0], exp))
                return 1
            return db.execute("UPDATE kv SET exp=? WHERE k=?", (exp, a[0])).rowcount
    raise ValueError(f"команда {cmd} не поддерживается")


async def cmd(*args):
    return await asyncio.to_thread(_run, *args)


# ---------- перенос прежних данных ----------

def _put_old(db, items):
    """items: (ключ, "s" | "l", значение, срок жизни до | None). Прежние строки списков встают перед уже записанными."""
    n = 0
    for k, kind, v, exp in items:
        if not k.startswith(STATE_KEYS + ("dl:",)) or (exp is not None and exp < time.time()):
            continue
        n += 1
        if kind == "s":
            _set(db, k, v, exp)
        else:
            db.execute("DELETE FROM lists WHERE k=? AND old=1", (k,))
            db.executemany("INSERT INTO lists(k, old, v) VALUES(?,1,?)", [(k, x) for x in v])
            if exp:
                db.execute("INSERT OR REPLACE INTO lexp VALUES(?,?)", (k, exp))
    return n


_pull = {"lock": None, "loop": None, "next": 0.0, "err": None}


async def pull(remote):
    """Забрать настройки, сделки и ключи из Upstash. Не вышло — ошибка (спрашиваем не чаще раза в 50 с)."""
    loop = asyncio.get_running_loop()
    if _pull["loop"] is not loop:
        _pull.update(loop=loop, lock=asyncio.Lock())
    async with _pull["lock"]:
        if ready():
            return
        if time.time() < _pull["next"]:
            raise RuntimeError(_pull["err"])
        try:
            keys, cur = [], "0"
            for _ in range(1000):
                cur, part = await remote("SCAN", cur, "COUNT", 500)
                keys += part
                if str(cur) == "0":
                    break
            state = [k for k in dict.fromkeys(keys) if k.startswith(STATE_KEYS)]
            if MAIN_KEY not in state:
                raise RuntimeError("в Upstash нет данных бота")
            items = []
            for k in state:
                v = await remote("GET", k)
                if v is not None:
                    items.append((k, "s", v, None))
        except Exception as e:
            _pull.update(next=time.time() + 50, err=str(e)[:200] or type(e).__name__)
            raise

        def write():
            if meta("moved"):
                return
            with _tx() as db:
                n = _put_old(db, items)
                db.execute("INSERT OR REPLACE INTO meta VALUES('moved', ?)", (f"upstash {int(time.time())} {n}",))
                db.execute("INSERT OR REPLACE INTO meta VALUES('lists', 'upstash')")
        await asyncio.to_thread(write)
        print(f"[данные] перенёс из Upstash на сервер: ключей {len(items)}", flush=True)


async def pull_lists(remote):
    """Собранные данные для анализа (списки dl:…) — в фоне, по одному; оборвалось — продолжим с этого места."""
    cur, keys = "0", []
    for _ in range(1000):
        cur, part = await remote("SCAN", cur, "MATCH", "dl:*", "COUNT", 500)
        keys += part
        if str(cur) == "0":
            break
    done = set(json.loads(meta("lists_done") or "[]"))
    for k in sorted(set(keys) - done, reverse=True):
        rows, n = [], int(await remote("LLEN", k) or 0)
        for i in range(0, n, 20):
            rows += await remote("LRANGE", k, i, i + 19) or []
        ttl = int(await remote("TTL", k) or -1)

        def write():
            with _tx() as db:
                _put_old(db, [(k, "l", rows, time.time() + ttl if ttl > 0 else None)])
                db.execute("INSERT OR REPLACE INTO meta VALUES('lists_done', ?)", (json.dumps(sorted(done | {k})),))
        await asyncio.to_thread(write)
        done.add(k)
        await asyncio.sleep(0.2)
    set_meta("lists", "done")
    print(f"[данные] собранные данные перенесены: списков {len(done)}", flush=True)


def import_rdb(path):
    """Перенос из файла Export: настройки, сделки, ключи. Возвращает число ключей; не та база или файл испорчен — ошибка,
    ничего не записано."""
    if meta("moved"):
        raise RuntimeError("данные уже перенесены раньше")
    _ready["busy"] = True  # пока разбираем файл, на базу не заглядываем: бот не должен из-за этого замирать
    try:
        with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
            items = list(read_rdb(m, lambda k: k.startswith(STATE_KEYS)))
        if not any(k == MAIN_KEY and v for k, _, v, _ in items):
            raise RuntimeError("в файле нет данных бота — проверь, что это Export той самой базы")
        with _tx() as db:
            if db.execute("SELECT 1 FROM meta WHERE k='moved'").fetchone():
                raise RuntimeError("данные уже перенесены раньше")
            n = _put_old(db, items)
            db.execute("INSERT OR REPLACE INTO meta VALUES('moved', ?)", (f"rdb {int(time.time())} {n}",))
            db.execute("INSERT OR REPLACE INTO meta VALUES('lists', 'upstash')")
        return n
    finally:
        _ready.pop("busy", None)


def import_rdb_lists(path):
    """Из того же файла — собранные данные для анализа, по одному списку: торговле не мешаем."""
    n = 0
    with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
        for item in read_rdb(m, lambda k: k.startswith("dl:")):
            with _tx() as db:
                n += _put_old(db, [item])
    set_meta("lists", "done")
    return n


# ---------- файл Redis (RDB) ----------

def _lzf(src, size):
    out, i = bytearray(), 0
    while i < len(src):
        c = src[i]
        i += 1
        if c < 32:
            out += src[i:i + c + 1]
            i += c + 1
        else:
            n = c >> 5
            if n == 7:
                n += src[i]
                i += 1
            back = len(out) - ((c & 31) << 8) - src[i] - 1
            i += 1
            if back < 0:
                raise ValueError("файл испорчен (сжатие)")
            for x in range(n + 2):
                out.append(out[back + x])
    if len(out) != size:
        raise ValueError("файл испорчен (длина)")
    return bytes(out)


def _listpack(b):
    out, i = [], 6
    while b[i] != 0xFF:
        c, s = b[i], i
        if c < 0x80:
            v, i = c, i + 1
        elif c < 0xC0:
            v, i = b[i + 1:i + 1 + (c & 63)], i + 1 + (c & 63)
        elif c < 0xE0:
            v = ((c & 31) << 8) | b[i + 1]
            v, i = v - 8192 if v > 4095 else v, i + 2
        elif c < 0xF0:
            n = ((c & 15) << 8) | b[i + 1]
            v, i = b[i + 2:i + 2 + n], i + 2 + n
        elif c == 0xF0:
            n = struct.unpack_from("<I", b, i + 1)[0]
            v, i = b[i + 5:i + 5 + n], i + 5 + n
        else:
            n = {0xF1: 2, 0xF2: 3, 0xF3: 4, 0xF4: 8}[c]
            v, i = int.from_bytes(b[i + 1:i + 1 + n], "little", signed=True), i + 1 + n
        n = i - s
        i += 1 if n < 128 else 2 if n < 16384 else 3 if n < 2097152 else 4 if n < 268435456 else 5
        out.append(v if isinstance(v, bytes) else str(v).encode())
    return out


def _ziplist(b):
    out, i = [], 10
    while b[i] != 0xFF:
        i += 5 if b[i] == 0xFE else 1
        c = b[i]
        if c < 0x40:
            n, i = c, i + 1
        elif c < 0x80:
            n, i = ((c & 63) << 8) | b[i + 1], i + 2
        elif c < 0xC0:
            n, i = struct.unpack_from(">I", b, i + 1)[0], i + 5
        else:
            if c >= 0xF1 and c <= 0xFD:
                out.append(str((c & 15) - 1).encode())
                i += 1
                continue
            w = {0xC0: 2, 0xD0: 4, 0xE0: 8, 0xF0: 3, 0xFE: 1}[c]
            out.append(str(int.from_bytes(b[i + 1:i + 1 + w], "little", signed=True)).encode())
            i += 1 + w
            continue
        out.append(b[i:i + n])
        i += n
    return out


def read_rdb(m, want=lambda k: True):
    """Ключи из файла RDB: (ключ, "s" | "l", значение, срок до | None). Другие типы пропускаем — бот их не использует."""
    if m[:5] != b"REDIS":
        raise ValueError("это не файл Export из Upstash (RDB)")
    p = 9

    def length():
        nonlocal p
        c = m[p]
        p += 1
        if c >> 6 == 0:
            return c, False
        if c >> 6 == 1:
            p += 1
            return ((c & 63) << 8) | m[p - 1], False
        if c >> 6 == 3:
            return c & 63, True
        w = 4 if c == 0x80 else 8
        p += w
        return int.from_bytes(m[p - w:p], "big"), False

    def raw(need=True):
        nonlocal p
        n, special = length()
        if not special:
            p += n
            if p > len(m):
                raise ValueError("файл обрывается — загрузи его ещё раз")
            return m[p - n:p] if need else b""
        if n < 3:
            w = 1 << n
            p += w
            return str(int.from_bytes(m[p - w:p], "little", signed=True)).encode()
        if n != 3:
            raise ValueError("файл испорчен")
        c, size = length()[0], length()[0]
        p += c
        return _lzf(m[p - c:p], size) if need else b""

    def score():
        nonlocal p
        n = m[p]
        p += 1 + (n if n < 253 else 0)

    exp = None
    while True:
        if p >= len(m):
            raise ValueError("файл обрывается — загрузи его ещё раз")
        t = m[p]
        p += 1
        if t == 0xFF:
            return
        if t == 0xFC:
            exp = struct.unpack_from("<Q", m, p)[0] / 1000
            p += 8
        elif t == 0xFD:
            exp = float(struct.unpack_from("<I", m, p)[0])
            p += 4
        elif t == 0xFE or t == 0xF8:
            length()
        elif t == 0xF9:
            p += 1
        elif t == 0xFB:
            length(), length()
        elif t == 0xFA:
            raw(), raw()
        elif t in (0xF5,):
            raw()
        elif t > 0xEF:
            raise ValueError(f"в файле незнакомая запись {t}")
        else:
            k, kind, v = raw().decode("utf-8", "replace"), None, None
            need = want(k)
            if t == 0:
                kind, v = "s", raw(need).decode("utf-8", "replace")
            elif t == 1:
                kind, v = "l", [raw(need) for _ in range(length()[0])]
            elif t == 10:
                kind, v = "l", _ziplist(raw(need)) if need else raw(False)
            elif t == 14:
                kind, v = "l", [x for _ in range(length()[0]) for b in [raw(need)] for x in (_ziplist(b) if need else [])]
            elif t == 18:
                kind, v = "l", []
                for _ in range(length()[0]):
                    plain, b = length()[0] == 1, raw(need)
                    v += [] if not need else [b] if plain else _listpack(b)
            elif t in (2, 4):
                for _ in range(length()[0] * (2 if t == 4 else 1)):
                    raw()
            elif t in (3, 5):
                for _ in range(length()[0]):
                    raw()
                    if t == 5:
                        p += 8
                    else:
                        score()
            elif t in (9, 11, 12, 13, 16, 17, 20):
                raw()
            else:
                raise ValueError(f"в файле незнакомый тип данных {t}")
            if kind == "l" and need:
                v = [x.decode("utf-8", "replace") for x in v]
            if kind and need:
                yield k, kind, v, exp
            exp = None


# ---------- загрузка файла по одноразовой ссылке ----------

def new_upload():
    """Код для ссылки. На диске — только его отпечаток и срок; страница загрузки сверяет их."""
    code = secrets.token_urlsafe(32)
    path = os.path.join(os.path.dirname(PATH), "upload.json")
    fd = os.open(path + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({"sha": hashlib.sha256(code.encode()).hexdigest(), "until": int(time.time() + UPLOAD_SEC)}, f)
    os.replace(path + ".tmp", path)
    return code


def _uploaded():
    try:
        return os.path.getsize(UPLOAD_FILE) > 0
    except OSError:
        return False


async def upload_loop(say):
    """Файл загружен — перенести данные и стереть его: внутри ключи бирж."""
    while not ready():
        await asyncio.sleep(3)
        if not _uploaded():
            continue
        try:
            n = await asyncio.to_thread(import_rdb, UPLOAD_FILE)
            print(f"[данные] перенёс из файла: ключей {n}", flush=True)
            try:  # ссылка больше не нужна
                os.remove(os.path.join(os.path.dirname(PATH), "upload.json"))
            except OSError:
                pass
            await say("✅ Файл прочитан, данные теперь на сервере. Читаю монеты, ключи и сделки — до минуты.")
            try:
                n = await asyncio.to_thread(import_rdb_lists, UPLOAD_FILE)
                print(f"[данные] собранные данные из файла: списков {n}", flush=True)
            except Exception as e:  # настройки уже перенесены; эти данные дозаберём из Upstash
                print(f"[данные] собранные данные из файла не прочитаны: {type(e).__name__} {str(e)[:150]}", flush=True)
        except Exception as e:
            print(f"[данные] файл не прочитан: {type(e).__name__} {str(e)[:200]}", flush=True)
            if not ready():
                await say(f"⚠️ Файл не подошёл: {str(e)[:200]}. Ничего не изменил. Новая ссылка — /upload")
        finally:
            try:
                os.truncate(UPLOAD_FILE, 0)
            except OSError as e:
                print(f"[данные] загруженный файл не стёр: {e}", flush=True)


# ---------- копии ----------

def _copy():
    day = time.strftime("%Y-%m-%d", time.gmtime())
    folder = os.path.join(os.path.dirname(PATH), "copies")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    dst = os.path.join(folder, f"state-{day}.db")
    if os.path.exists(dst):
        return False
    with _tx() as db:  # заодно убираем то, чей срок вышел
        now = time.time()
        for (k,) in db.execute("SELECT k FROM lexp WHERE exp<?", (now,)).fetchall():
            db.execute("DELETE FROM lists WHERE k=?", (k,))
            db.execute("DELETE FROM lexp WHERE k=?", (k,))
        db.execute("DELETE FROM kv WHERE exp<?", (now,))
    os.close(os.open(dst + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600))
    src, out = sqlite3.connect(PATH), sqlite3.connect(dst + ".tmp")
    try:
        src.backup(out, pages=2000, sleep=0.01)
        ok = out.execute("PRAGMA quick_check").fetchone()[0]
    finally:
        out.close()
        src.close()
    if ok != "ok":
        raise RuntimeError(f"копия базы с ошибкой: {ok[:100]}")
    os.replace(dst + ".tmp", dst)
    for name in sorted(n for n in os.listdir(folder) if n.startswith("state-") and n.endswith(".db"))[:-KEEP_COPIES]:
        os.remove(os.path.join(folder, name))
    return True


async def keep_loop(remote):
    """Раз в сутки: копия на диске и настройки, ключи, сделки — в Upstash. Там же дозабираем собранные данные."""
    while True:
        await asyncio.sleep(600)
        if not ready():
            continue
        try:
            if await asyncio.to_thread(_copy):
                print("[данные] копия базы за сегодня сделана", flush=True)
        except Exception as e:
            print(f"[данные] копия базы не сделана: {type(e).__name__} {str(e)[:150]}", flush=True)
        if not remote or time.time() - float(meta("remote_try") or 0) < 86400:
            continue
        set_meta("remote_try", str(time.time()))
        try:
            if meta("lists") == "upstash":
                await pull_lists(remote)

            def state():
                with _lock:
                    db = _con()
                    ks = [r[0] for r in db.execute("SELECT k FROM kv UNION SELECT DISTINCT k FROM fields")]
                    return [(k, _get(db, k)) for k in ks if k.startswith(STATE_KEYS)]
            for k, v in await asyncio.to_thread(state):
                if v is not None:
                    await remote("SET", k, v)
            print("[данные] копия настроек в Upstash обновлена", flush=True)
        except Exception as e:
            print(f"[данные] копия в Upstash не обновлена: {type(e).__name__} {str(e)[:150]}", flush=True)
