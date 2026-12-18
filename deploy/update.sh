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
      systemctl daemon-reload
      echo "$files" | grep -q '^deploy/ops_server.py' && systemctl restart htx-ops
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
main "$@"
exit 0
