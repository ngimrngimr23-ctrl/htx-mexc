"""Запись чата с ботом: последние KEEP сообщений, нажатий и ответов — чтобы разбирать, что неудобно и что пошло не так.
Лежит только на сервере бота (папка службы, доступ — владельцу), читается через /ops/chat с токеном. Ключи сюда не попадают."""

import asyncio
import collections
import json
import os
import re
import time

KEEP = 300
DIR = os.environ.get("STATE_DIRECTORY")  # задаёт systemd (StateDirectory); нет — не пишем
PATH = os.path.join(DIR.split(":")[0], "chat.jsonl") if DIR else None
log = collections.deque(maxlen=KEEP)
_state = {"timer": None}

_ADDR = re.compile(r"0x[0-9a-fA-F]{40}\Z")
_SECRET_CMD = re.compile(r"^\s*/(arb_key|server)(@\w+)?\b", re.I)


def clean(text, mine=False):
    """Текст без секретов. mine — написал человек: команды с ключами прячем целиком, длинные строки и фразы-ключи — тоже."""
    t = str(text or "")
    if mine and _SECRET_CMD.match(t) and len(t.split()) > 1:
        return t.split()[0] + " …скрыто…"
    if mine and len(re.findall(r"\b[a-z]{3,8}\b", t)) >= 11 and not re.search(r"[а-яё]", t, re.I):
        return "…скрыто (похоже на фразу-ключ)…"

    def hide(m):
        s = m.group(0)
        return s if _ADDR.match(s) else f"{s[:6]}…{s[-4:]}" if not mine else "…скрыто…"
    return re.sub(r"[A-Za-z0-9+/=_-]{32,}" if mine else r"(?<![A-Za-z0-9])(?:0x)?[0-9a-fA-F]{64}(?![A-Za-z0-9])", hide, t)[:4000]


def _kb(markup):
    rows = getattr(markup, "inline_keyboard", None) or getattr(markup, "keyboard", None) or []
    return [[b.text for b in row] for row in rows] or None


def add(rec):
    last = log[-1] if log else None
    if last and rec["who"] == "bot" and {k: last.get(k) for k in ("who", "do", "text")} == {k: rec.get(k) for k in ("who", "do", "text")}:
        last["n"], last["t_last"] = last.get("n", 1) + 1, rec["t"]  # спам одним и тем же — одной строкой
    else:
        log.append({k: v for k, v in rec.items() if v is not None})
    if PATH and _state["timer"] is None:
        try:
            _state["timer"] = asyncio.get_running_loop().call_later(3, flush)
        except RuntimeError:
            pass


def flush():
    _state["timer"] = None
    if not PATH:
        return
    try:
        fd = os.open(PATH + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.writelines(json.dumps(x, ensure_ascii=False) + "\n" for x in log)
        os.replace(PATH + ".tmp", PATH)
    except Exception as e:
        print(f"[чат] не записал: {type(e).__name__} {e}", flush=True)


def load():
    try:
        with open(PATH) as f:
            log.extend(json.loads(line) for line in f)
    except Exception:
        pass


async def on_message(handler, event, data):
    add({"t": round(time.time(), 1), "who": "ты", "do": "написал", "id": event.message_id,
         "text": clean(event.text or event.caption or f"[{event.content_type}]", mine=True)})
    return await handler(event, data)


async def on_callback(handler, event, data):
    title = next((b.text for row in getattr(getattr(event.message, "reply_markup", None), "inline_keyboard", None) or []
                  for b in row if b.callback_data == event.data), None)
    add({"t": round(time.time(), 1), "who": "ты", "do": "нажал", "id": getattr(event.message, "message_id", None),
         "text": title, "data": event.data})
    return await handler(event, data)


_KINDS = {"SendMessage": "сообщение", "EditMessageText": "заменил", "EditMessageReplyMarkup": "сменил кнопки",
          "DeleteMessage": "удалил", "AnswerCallbackQuery": "всплыло", "SendDocument": "файл"}


async def on_request(make_request, bot, method):
    kind = _KINDS.get(type(method).__name__)
    chat = getattr(method, "chat_id", None)
    if not kind or (kind == "всплыло" and not method.text) or (chat is not None and not (isinstance(chat, int) and chat > 0)):
        return await make_request(bot, method)  # канал и служебные запросы не пишем
    rec = {"t": round(time.time(), 1), "who": "bot", "do": kind, "id": getattr(method, "message_id", None),
           "text": clean(re.sub(r"<[^>]+>", "", getattr(method, "text", None) or getattr(method, "caption", None) or "")),
           "kb": _kb(getattr(method, "reply_markup", None))}
    try:
        res = await make_request(bot, method)
    except Exception as e:
        if "not modified" not in str(e):
            add(dict(rec, err=str(e)[:200]))
        raise
    if rec["id"] is None:
        rec["id"] = getattr(res, "message_id", None)
    add(rec)
    return res


def setup(dp, bot):
    if PATH:
        load()
        add({"t": round(time.time(), 1), "who": "bot", "do": "запуск", "text": ""})
        flush()
        dp.message.outer_middleware(on_message)
        dp.callback_query.outer_middleware(on_callback)
        bot.session.middleware(on_request)
