#!/bin/bash
# Установка бота htx-mexc на чистый VPS (Ubuntu 24.04). Запуск на сервере:
#   curl -fsSL https://raw.githubusercontent.com/ngimrngimr23-ctrl/htx-mexc/main/deploy/setup_vps.sh -o setup.sh && sudo bash setup.sh
# Что делает: ставит Python/git/Caddy, кладёт код в /opt/htx-mexc, забирает ключи бота из Render
# (Render API key вводится здесь, в чат его слать не надо), ставит автообновление с GitHub и служебную
# страницу логов за HTTPS с токеном. Бота НЕ запускает: его включает файл deploy/vps_enabled в репозитории
# (после остановки бота на Render — чтобы не работали две копии сразу).
set -euo pipefail
REPO=https://github.com/ngimrngimr23-ctrl/htx-mexc.git
APP=/opt/htx-mexc
SERVICE=srv-dbuksi0ae00c73eru37g
[ "$(id -u)" = 0 ] || { echo "Запусти через sudo: sudo bash setup.sh"; exit 1; }
export DEBIAN_FRONTEND=noninteractive

echo "== 1/6 Пакеты"
apt-get update -q
apt-get install -y -q python3-venv python3-pip git curl ufw openssl debian-keyring debian-archive-keyring \
  apt-transport-https gnupg < /dev/null
# Caddy — из официального репозитория: версия из Ubuntu 24.04 (2.6.2) падает при получении сертификата.
if ! caddy version 2>/dev/null | grep -Eq '^v?2\.([7-9]|[1-9][0-9])\.'; then
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | gpg --batch --yes --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' > /etc/apt/sources.list.d/caddy-stable.list
  apt-get update -q
  apt-get install -y -q -o Dpkg::Options::=--force-confold caddy < /dev/null
fi

echo "== 2/6 Код бота"
id bot >/dev/null 2>&1 || useradd --system --create-home --home-dir /home/bot --shell /usr/sbin/nologin bot
[ -d "$APP/.git" ] || git clone -q "$REPO" "$APP"
chown -R bot:bot "$APP"
sudo -u bot python3 -m venv "$APP/venv"
sudo -u bot "$APP/venv/bin/pip" install -q --upgrade pip < /dev/null
sudo -u bot "$APP/venv/bin/pip" install -q -r "$APP/requirements.txt" < /dev/null

echo "== 3/6 Ключи бота из Render"
if [ -s "$APP/.env" ]; then
  echo "  .env уже есть — оставляю как есть"
else
  printf "Вставь Render API key (символы не отображаются) и нажми Enter: "
  read -rs RKEY < /dev/tty; echo
  RENDER_KEY="$RKEY" python3 - "$SERVICE" > "$APP/.env.tmp" <<'PY'
import json, os, sys, urllib.request
svc, key, out, cursor = sys.argv[1], os.environ["RENDER_KEY"], {}, None
while True:
    url = f"https://api.render.com/v1/services/{svc}/env-vars?limit=100" + (f"&cursor={cursor}" if cursor else "")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
    rows = json.load(urllib.request.urlopen(req, timeout=30))
    for r in rows:
        out[r["envVar"]["key"]] = r["envVar"]["value"]
    if len(rows) < 100:
        break
    cursor = rows[-1]["cursor"]
out.pop("PYTHON_VERSION", None)  # настройка Render, боту не нужна
for k, v in out.items():
    v = v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    print(f'{k}="{v}"')
print(f"  перенесено переменных: {len(out)} ({', '.join(sorted(out))})", file=sys.stderr)
PY
  unset RKEY
  mv "$APP/.env.tmp" "$APP/.env"
fi
chown bot:bot "$APP/.env"; chmod 600 "$APP/.env"

echo "== 4/6 Служебная страница логов"
mkdir -p /etc/htx-ops; chmod 700 /etc/htx-ops
[ -s /etc/htx-ops/token ] || (umask 077; openssl rand -hex 24 > /etc/htx-ops/token)
IP=$(curl -fsS https://api.ipify.org)
HOST="${1:-}"
# Имя для HTTPS-сертификата: обратный DNS IP (OVH: vps-….vps.ovh.net) → имя сервера от хостинга
# (Hostinger: srv….hstgr.cloud), если оно указывает на этот IP → иначе <ip>.sslip.io (всегда указывает на IP).
resolves() { [ "$(python3 -c "import socket,sys; print(socket.gethostbyname(sys.argv[1]))" "$1" 2>/dev/null)" = "$IP" ]; }
if [ -z "$HOST" ]; then
  c=$(python3 -c "import socket,sys; print(socket.gethostbyaddr(sys.argv[1])[0])" "$IP" 2>/dev/null || true)
  [ -n "$c" ] && resolves "$c" && HOST=$c
fi
for c in "$(hostname -f 2>/dev/null || true)" "$(hostname 2>/dev/null || true).hstgr.cloud"; do
  [ -z "$HOST" ] && [ -n "${c%.hstgr.cloud}" ] && resolves "$c" && HOST=$c
done
[ -n "$HOST" ] || HOST="${IP//./-}.sslip.io"
if [ -n "$HOST" ]; then
  cat > /etc/caddy/Caddyfile <<EOF
$HOST {
	handle /ops/* {
		reverse_proxy 127.0.0.1:8088
	}
	handle {
		respond 404
	}
}
EOF
else
  echo "  !! Не нашёл имя сервера по IP $IP — страница логов не настроена (напиши Claude)"
fi

echo "== 5/6 Службы"
install -m 644 "$APP/deploy/htx-bot.service" "$APP/deploy/htx-ops.service" "$APP/deploy/htx-update.service" \
  "$APP/deploy/htx-update.timer" /etc/systemd/system/
# Скрипты, которые работают от root, — копии с владельцем root (папку бота может менять пользователь bot).
install -D -o root -g root -m 755 "$APP/deploy/update.sh" /usr/local/lib/htx-mexc/update.sh
install -D -o root -g root -m 644 "$APP/deploy/ops_server.py" /usr/local/lib/htx-mexc/ops_server.py
systemctl daemon-reload
systemctl enable -q --now htx-ops htx-update.timer
systemctl restart htx-ops caddy  # повторный запуск: новый токен / новое имя сервера
ufw allow OpenSSH >/dev/null; ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null; ufw --force enable >/dev/null

echo "== 6/6 Доступ к биржам с этого сервера"
python3 -c "
import sys; sys.path.insert(0, '$APP/deploy'); import ops_server as o
for k, u in o.CHECKS.items():
    r = o.fetch(u); print(f'  {k:10s}', r.get('http', ''), r.get('error', ''), str(r.get('body', ''))[:60].replace(chr(10), ' '))
"

echo
echo "================ ГОТОВО ================"
echo "Пришли Claude (это не секреты):  IP: $IP   имя: ${HOST:-не найдено}  + строки проверки бирж выше."
echo "Токен страницы логов — введи его в защищённую форму, которую покажет Claude (в чат НЕ отправляй):"
echo "  $(cat /etc/htx-ops/token)"
echo "Бот пока НЕ запущен: Claude включит его здесь после остановки бота на Render."
