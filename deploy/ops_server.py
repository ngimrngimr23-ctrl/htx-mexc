"""Служебная страница сервера бота (за HTTPS-прокси Caddy, только с токеном): логи, состояние, проверка бирж.

Нужна, чтобы обслуживать бота без SSH: читать логи, видеть, какая версия кода запущена, и проверять,
пускают ли биржи IP сервера. Только чтение — ничего на сервере не меняет. Слушает 127.0.0.1:8088.
  GET /ops/status[?bot=<имя>]           версия кода, бот запущен ли, IP, память, диск (другой бот — /opt/<имя>)
  GET /ops/logs?lines=500&since=...     журнал (unit=htx-bot | htx-update | htx-ops | caddy | <имя>-bot | <имя>-update)
  GET /ops/chat[?old=1]                 последние сообщения чата с ботом и нажатия (без ключей, chatlog.py)
  GET /ops/chat?days=1                  какие дни есть в архиве чата; ?day=2026-12-26 — сам день
  GET /ops/signals?lines=1000&skip=0    сообщения платного бота (signalbot.py), последние; skip — отступить назад
  GET /ops/check                        доступ к API бирж и Telegram с этого сервера
  /ops/upload/<код>                     страница загрузки файла с данными бота (единственное, что пишет на диск): код
                                        одноразовый, его выдаёт бот командой /upload, файл попадает только боту
  /ops/signin/<код>                     вход второго аккаунта Telegram (одноразовый код выдаёт бот, страницу отдаёт он же)
Заголовок: Authorization: Bearer <токен из /etc/htx-ops/token>.
"""
import hashlib
import hmac
import http.client
import json
import os
import pwd
import re
import shutil
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

APP = "/opt/htx-mexc"
CHAT = "/var/lib/htx-bot/chat.jsonl"
CHAT_OLD = "/var/lib/htx-bot/history.jsonl"
SIGNIN = "/var/lib/htx-bot/signin.sock"
SIGNALS = "/var/lib/htx-bot/signals.jsonl"
CHAT_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
TOKEN = open("/etc/htx-ops/token").read().strip()
UNITS = {"htx-bot", "htx-update", "htx-ops", "caddy"}
# Другие боты на этом сервере: службы <имя>-bot и <имя>-update (их ставят свои скрипты установки).
UNIT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,40}-(bot|update)$")
SINCE_RE = re.compile(r"^[0-9A-Za-z :.+-]{1,40}$")
CHECKS = {
    "HTX": "https://api.huobi.pro/v1/common/timestamp",
    "Gate": "https://api.gateio.ws/api/v4/spot/time",
    "Bybit": "https://api.bybit.com/v5/market/time",
    "BingX": "https://open-api.bingx.com/openApi/spot/v1/common/symbols?symbol=BTC-USDT",
    "Bitunix": "https://openapi.bitunix.com/api/spot/v1/market/last_price?symbol=BTCUSDT",
    "DigiFinex": "https://openapi.digifinex.com/v3/ping",
    "Telegram": "https://api.telegram.org/",
    "GitHub": "https://api.github.com/",
}


def run(cmd, timeout=30):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout).stdout.strip()
    except Exception as e:
        return f"error: {e}"


def fetch(url, timeout=10):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(300).decode("utf-8", "replace")
            return {"http": r.status, "ms": round((time.time() - t0) * 1000), "body": body[:120]}
    except urllib.error.HTTPError as e:
        return {"http": e.code, "ms": round((time.time() - t0) * 1000),
                "body": e.read(300).decode("utf-8", "replace")[:120]}
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"[:200]}


def unit_ok(unit):
    return unit in UNITS or bool(UNIT_RE.match(unit))


def status(name="htx"):
    """name — бот на сервере: htx (этот) или другой, установленный в /opt/<name> со службой <name>-bot."""
    app = APP if name == "htx" else f"/opt/{name}"
    unit = f"{name}-bot"
    ip = fetch("https://api.ipify.org").get("body", "?")
    return {
        "bot": name,
        "commit": run(["git", "-c", f"safe.directory={app}", "-C", app, "log", "-1", "--format=%h %cI %s"]),
        "bot_active": run(["systemctl", "is-active", unit]),
        "bot_enabled": run(["systemctl", "is-enabled", unit]),
        "bot_since": run(["systemctl", "show", unit, "-p", "ActiveEnterTimestamp", "--value"]),
        "bot_restarts": run(["systemctl", "show", unit, "-p", "NRestarts", "--value"]),
        "bot_memory": run(["systemctl", "show", unit, "-p", "MemoryCurrent", "--value"]),
        "vps_enabled_flag": run(["cat", f"{app}/deploy/vps_enabled"]),
        "all_bots": run(["bash", "-c", "systemctl list-units --type=service --all --no-legend '*-bot.service' "
                                       "| awk '{print $1, $3, $4}'"]),
        "public_ip": ip,
        "uptime": run(["uptime", "-p"]),
        "cpu": run(["bash", "-c", "echo \"ядер: $(nproc); нагрузка 1/5/15 мин: $(cut -d' ' -f1-3 /proc/loadavg)\""]),
        "swap": run(["swapon", "--show"]),
        "traffic_iface": run(["bash", "-c", "ip -s link show eth0 | sed -n '3,6p'"]),
        "memory": run(["free", "-m"]),
        "disk": run(["df", "-h", "/"]),
        "last_update": run(["journalctl", "-u", f"{name}-update", "-n", "5", "--no-pager", "-o", "short-iso"]),
    }


UP_CODE = "/var/lib/htx-bot/upload.json"
UP_DIR = "/var/lib/htx-upload"
UP_MAX = 1_000_000_000
UP_LOCK = threading.Lock()
UP_PAGE = """<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Загрузка данных</title><style>body{font:17px/1.5 system-ui,sans-serif;max-width:480px;margin:0 auto;padding:24px 16px;background:#fff;color:#111}
input,button{font:inherit;width:100%;box-sizing:border-box;margin:12px 0;padding:14px;border-radius:12px;border:1px solid #888}
button{background:#1769e0;color:#fff;border:0}button:disabled{opacity:.5}@media(prefers-color-scheme:dark){body{background:#111;color:#eee}}</style>
<h2>Данные бота из Upstash</h2><p>Выбери файл, который скачал в Upstash (Backups → Export), и нажми «Загрузить».</p>
<input type="file" id="f"><button id="b">Загрузить</button><p id="s"></p><script>
const f=document.getElementById("f"),b=document.getElementById("b"),s=document.getElementById("s");
b.onclick=()=>{if(!f.files[0]){s.textContent="Сначала выбери файл";return}
const x=new XMLHttpRequest();b.disabled=true;x.open("POST",location.pathname);
x.upload.onprogress=e=>{s.textContent="Загружаю: "+Math.round(e.loaded/e.total*100)+"%"};
x.onload=()=>{let t="";try{t=JSON.parse(x.responseText).text}catch(e){}s.textContent=t||("Ошибка "+x.status);b.disabled=x.status==200};
x.onerror=()=>{s.textContent="Связь оборвалась, попробуй ещё раз";b.disabled=false};x.send(f.files[0])}</script></html>"""


def up_ok(code):
    """Код из ссылки верный и не просрочен."""
    try:  # папку может менять пользователь bot: по ссылкам не ходим
        with os.fdopen(os.open(UP_CODE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as f:
            x = json.loads(f.read(1000))
        return time.time() < float(x["until"]) and hmac.compare_digest(str(x["sha"]).encode(), hashlib.sha256(code.encode()).hexdigest().encode())
    except (OSError, ValueError, KeyError, TypeError):
        return False


def up_save(stream, size):
    """Файл — в папку root, сам файл принадлежит боту (внутри ключи: читать может только он)."""
    who = pwd.getpwnam("bot")
    os.makedirs(UP_DIR, mode=0o711, exist_ok=True)
    os.chmod(UP_DIR, 0o711)
    tmp = os.path.join(UP_DIR, "db.tmp")
    try:
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), "wb") as f:
            while size > 0:
                part = stream.read(min(size, 1 << 20))
                if not part:
                    raise OSError("обрыв")
                f.write(part)
                size -= len(part)
            os.fchown(f.fileno(), who.pw_uid, who.pw_gid)
        os.replace(tmp, os.path.join(UP_DIR, "db.rdb"))
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


class Handler(BaseHTTPRequestHandler):
    timeout = 120

    def _upload(self, code):
        if not up_ok(code):
            return self._send(404, {"text": "Ссылка устарела или уже использована. Новая — команда /upload в боте."})
        if self.command == "GET":
            return self._send(200, UP_PAGE, "text/html")
        try:
            size = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            size = 0
        if not 0 < size <= UP_MAX or shutil.disk_usage("/").free < size + 3_000_000_000:
            return self._send(400, {"text": "Файл пустой или слишком большой."})
        if not UP_LOCK.acquire(blocking=False):
            return self._send(409, {"text": "Файл уже загружается."})
        try:
            up_save(self.rfile, size)
        except (OSError, KeyError):
            return self._send(400, {"text": "Файл не догрузился, попробуй ещё раз."})
        finally:
            UP_LOCK.release()
        return self._send(200, {"text": "Готово. Файл у бота, результат он напишет в чат."})

    def _signin(self, code):
        """Страница входа второго аккаунта: её отдаёт сам бот через сокет (signalbot.py), здесь только передаём."""
        try:
            size = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            size = -1
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", code) or not 0 <= size <= 2000:
            self.close_connection = True
            return self._send(404, {"text": "Ссылка неверная."})
        conn = http.client.HTTPConnection("localhost", timeout=90)
        try:
            conn.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            conn.sock.settimeout(90)
            conn.sock.connect(SIGNIN)
            conn.request(self.command, "/" + code, self.rfile.read(size) if size else None)
            r = conn.getresponse()
            return self._send(r.status, r.read(100_000).decode(), r.headers.get_content_type())
        except (OSError, http.client.HTTPException):
            return self._send(503, {"text": "Бот не отвечает (перезапускается?). Возьми в боте новую ссылку."})
        finally:
            conn.close()

    def do_POST(self):
        if self.path.startswith("/ops/signin/"):
            return self._signin(self.path[len("/ops/signin/"):])
        if self.path.startswith("/ops/upload/"):
            return self._upload(self.path[len("/ops/upload/"):])
        self.close_connection = True
        return self._send(404, {"error": "not found"})

    def _send(self, code, body, ctype="application/json"):
        data = body.encode() if isinstance(body, str) else json.dumps(body, ensure_ascii=False, indent=1).encode()
        self.send_response(code)
        self.send_header("Content-Type", f"{ctype}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/ops/signin/"):
            return self._signin(self.path[len("/ops/signin/"):])
        if self.path.startswith("/ops/upload/"):
            return self._upload(self.path[len("/ops/upload/"):])
        auth = self.headers.get("Authorization", "")
        if not hmac.compare_digest(auth.encode(), f"Bearer {TOKEN}".encode()):
            return self._send(401, {"error": "unauthorized"})
        path, _, query = self.path.partition("?")
        q = {k: v[-1] for k, v in parse_qs(query).items()}
        if path == "/ops/status":
            name = q.get("bot", "htx")
            if not re.match(r"^[a-z0-9][a-z0-9_-]{0,40}$", name):
                return self._send(400, {"error": "bot"})
            return self._send(200, status(name))
        if path == "/ops/chat":
            folder, src = os.path.dirname(CHAT), CHAT_OLD if q.get("old") else CHAT
            if q.get("days"):
                try:
                    names = sorted(n for n in os.listdir(folder) if n.startswith("chat-") and n.endswith(".jsonl"))
                    return self._send(200, {n[5:-6]: os.lstat(os.path.join(folder, n)).st_size for n in names})
                except OSError as e:
                    return self._send(404, {"error": type(e).__name__})
            if q.get("day"):
                if not CHAT_DAY.fullmatch(q["day"]):
                    return self._send(400, {"error": "day"})
                src = os.path.join(folder, f"chat-{q['day']}.jsonl")
            try:  # папку может менять пользователь bot: по ссылкам не ходим
                with os.fdopen(os.open(src, os.O_RDONLY | os.O_NOFOLLOW)) as f:
                    return self._send(200, f.read(20_000_000), "text/plain")
            except OSError as e:
                return self._send(404, {"error": type(e).__name__})
        if path == "/ops/signals":
            try:
                n, skip = max(1, min(int(q.get("lines", "1000")), 5000)), max(0, int(q.get("skip", "0")))
                with os.fdopen(os.open(SIGNALS, os.O_RDONLY | os.O_NOFOLLOW)) as f:
                    rows = f.readlines()
            except ValueError:
                return self._send(400, {"error": "lines/skip"})
            except OSError as e:
                return self._send(404, {"error": type(e).__name__})
            end = max(0, len(rows) - skip)
            return self._send(200, "".join(rows[max(0, end - n):end]), "text/plain")
        if path == "/ops/check":
            return self._send(200, {name: fetch(url) for name, url in CHECKS.items()})
        if path == "/ops/logs":
            unit = q.get("unit", "htx-bot")
            if not unit_ok(unit):
                return self._send(400, {"error": "unit"})
            try:
                lines = max(1, min(int(q.get("lines", "500")), 50000))
            except ValueError:
                return self._send(400, {"error": "lines"})
            cmd = ["journalctl", "-u", unit, "--no-pager", "-o", "short-iso", "-n", str(lines)]
            since = q.get("since")
            if since:
                if not SINCE_RE.match(since):
                    return self._send(400, {"error": "since"})
                cmd += ["--since", since]
            return self._send(200, run(cmd, timeout=60), "text/plain")
        return self._send(404, {"error": "not found"})

    def log_message(self, fmt, *args):
        pass  # токен в журнал не пишем


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", 8088), Handler).serve_forever()
