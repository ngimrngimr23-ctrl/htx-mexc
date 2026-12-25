"""Служебная страница сервера бота (за HTTPS-прокси Caddy, только с токеном): логи, состояние, проверка бирж.

Нужна, чтобы обслуживать бота без SSH: читать логи, видеть, какая версия кода запущена, и проверять,
пускают ли биржи IP сервера. Только чтение — ничего на сервере не меняет. Слушает 127.0.0.1:8088.
  GET /ops/status[?bot=<имя>]           версия кода, бот запущен ли, IP, память, диск (другой бот — /opt/<имя>)
  GET /ops/logs?lines=500&since=...     журнал (unit=htx-bot | htx-update | htx-ops | caddy | <имя>-bot | <имя>-update)
  GET /ops/chat[?old=1]                 последние сообщения чата с ботом и нажатия (без ключей, chatlog.py)
  GET /ops/chat?days=1                  какие дни есть в архиве чата; ?day=2026-12-26 — сам день
  GET /ops/check                        доступ к API бирж и Telegram с этого сервера
Заголовок: Authorization: Bearer <токен из /etc/htx-ops/token>.
"""
import hmac
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

APP = "/opt/htx-mexc"
CHAT = "/var/lib/htx-bot/chat.jsonl"
CHAT_OLD = "/var/lib/htx-bot/history.jsonl"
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


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        data = body.encode() if isinstance(body, str) else json.dumps(body, ensure_ascii=False, indent=1).encode()
        self.send_response(code)
        self.send_header("Content-Type", f"{ctype}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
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
