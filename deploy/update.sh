#!/bin/bash
# Раз в минуту (таймер htx-update): новый коммит в main на GitHub → обновить код и перезапустить бота.
# Файл deploy/vps_enabled в репозитории решает, работает ли бот на этом сервере: "on" — запущен,
# иначе остановлен (чтобы бот не работал одновременно здесь и на Render).
set -u
# Всё в функции: bash разбирает её целиком до запуска, и git reset, меняющий этот файл, не ломает проход.
main() {
  APP=${HTX_APP:-/opt/htx-mexc}
  cd "$APP" || return 1
  g() { sudo -u bot git -C "$APP" "$@"; }
  old=$(g rev-parse HEAD)
  g fetch -q origin main || { echo "git fetch не удался"; return 0; }
  new=$(g rev-parse origin/main)
  changed=""
  if [ "$old" != "$new" ]; then
    files=$(g diff --name-only "$old" "$new")
    g reset -q --hard origin/main
    if echo "$files" | grep -qx 'requirements.txt'; then
      sudo -u bot "$APP/venv/bin/pip" install -q -r "$APP/requirements.txt" || echo "pip install не удался"
    fi
    if echo "$files" | grep -q '^deploy/'; then
      install -m 644 "$APP/deploy/htx-bot.service" "$APP/deploy/htx-ops.service" "$APP/deploy/htx-update.service" \
        "$APP/deploy/htx-update.timer" /etc/systemd/system/
      root_copies
      systemctl daemon-reload
      echo "$files" | grep -Eq '^deploy/(ops_server.py|htx-ops.service)' && systemctl restart htx-ops
    fi
    echo "код обновлён: ${old:0:7} → ${new:0:7}"
    changed=1
  fi
  want=$(tr -d ' \r\n' < "$APP/deploy/vps_enabled" 2>/dev/null)
  if [ "$want" = "on" ]; then
    systemctl is-enabled -q htx-bot || systemctl enable -q htx-bot
    if ! systemctl is-active -q htx-bot; then
      systemctl start htx-bot && echo "бот запущен"
    elif [ -n "$changed" ]; then
      systemctl restart htx-bot && echo "бот перезапущен на ${new:0:7}"
    fi
  else
    if systemctl is-active -q htx-bot; then systemctl stop htx-bot && echo "бот остановлен (vps_enabled != on)"; fi
    systemctl is-enabled -q htx-bot && systemctl disable -q htx-bot
  fi
}
# Скрипты, которые systemd запускает от root, — копии в /usr/local/lib/htx-mexc (владелец root). Берём их из git
# сразу после git reset --hard (он возвращает файлы к версии из GitHub, правки пользователя bot стираются).
root_copies() {
  install -D -o root -g root -m 755 "$APP/deploy/update.sh" /usr/local/lib/htx-mexc/update.sh
  install -D -o root -g root -m 644 "$APP/deploy/ops_server.py" /usr/local/lib/htx-mexc/ops_server.py
}
# Временная диагностика сертификата больше не нужна: убираем её блок из Caddyfile и файл журнала.
undiag() {
  [ -f /etc/caddy/Caddyfile ] && grep -q "htx-diag" /etc/caddy/Caddyfile || { rm -rf /var/www/htx-diag; return 0; }
  python3 - <<'PY'
import re
p = "/etc/caddy/Caddyfile"
s = open(p).read()
s = re.sub(r"\n# htx-diag\nhttp://[^\n]*\{\n.*?\n\}\n", "\n", s, flags=re.S)
open(p, "w").write(s)
PY
  systemctl reload caddy || systemctl restart caddy
  rm -rf /var/www/htx-diag
  echo "диагностика Caddy убрана"
}

# Caddy из Ubuntu 24.04 (2.6.2) падает при получении сертификата у Let's Encrypt
# («interface {} is nil, not acme.Authorization») — ставим актуальный из официального репозитория Caddy.
caddy_upgrade() {
  caddy version 2>/dev/null | grep -Eq '^v?2\.[0-6]\.' || return 0
  echo "обновляю Caddy (старая версия падает при получении сертификата)"
  export DEBIAN_FRONTEND=noninteractive
  apt-get install -y -q debian-keyring debian-archive-keyring apt-transport-https gnupg < /dev/null >/dev/null || return 0
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' | gpg --batch --yes --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg || return 0
  curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' > /etc/apt/sources.list.d/caddy-stable.list || return 0
  apt-get update -q >/dev/null && apt-get install -y -q -o Dpkg::Options::=--force-confold caddy < /dev/null >/dev/null
  systemctl restart caddy
  echo "Caddy: $(caddy version | cut -d' ' -f1)"
}
# Подкачка 2 ГБ: на сервере несколько ботов, а swap нет — при пике памяти ядро убило бы одного из них.
swap_on() {
  swapon --show | grep -q . && return 0
  [ -f /swapfile ] || { fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap -q /swapfile; } || return 0
  swapon /swapfile && grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
  sysctl -q vm.swappiness=10; echo 'vm.swappiness=10' > /etc/sysctl.d/99-htx-swap.conf
  echo "подкачка 2 ГБ включена"
}
main "$@"
# Переход на копии от root: страница логов ещё работает из папки бота — копируем и перезапускаем её один раз.
if [ -z "${HTX_APP:-}" ] && [ ! -f /usr/local/lib/htx-mexc/ops_server.py ]; then
  APP=/opt/htx-mexc; root_copies && systemctl restart htx-ops && echo "страница логов — из копии root"
fi
swap_on
caddy_upgrade
undiag
exit 0
