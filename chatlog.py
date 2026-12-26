"""Запись чата с ботом: последние KEEP сообщений, нажатий и ответов, более старые — в архив по дням (ARCHIVE_DAYS дней), — чтобы разбирать, что неудобно и что пошло не так.
Лежит только на сервере бота (папка службы, доступ — владельцу), читается через /ops/chat с токеном. Ключи сюда не попадают."""

import asyncio
import collections
import json
import os
import re
import time

KEEP = 300
ARCHIVE_DAYS = 30
DIR = os.environ.get("STATE_DIRECTORY")  # задаёт systemd (StateDirectory); нет — не пишем
PATH = os.path.join(DIR.split(":")[0], "chat.jsonl") if DIR else None
log = collections.deque(maxlen=KEEP)
_state = {"timer": None, "chat": lambda: None}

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
    return re.sub(r"[A-Za-z0-9+/=_-]{20,}" if mine else r"(?<![A-Za-z0-9])(?:0x)?[0-9a-fA-F]{64}(?![A-Za-z0-9])", hide, t)[:4000]


def _kb(markup):
    rows = getattr(markup, "inline_keyboard", None) or getattr(markup, "keyboard", None) or []
    return [[b.text for b in row] for row in rows] or None


def add(rec):
    if rec.get("do") == "заменил" and str(rec.get("text") or "").startswith(("🔄 ", "⏳")):
        for old in list(log)[-40:]:  # карточка сделки и ход отчёта обновляются часто — держим одной записью
            if old.get("id") == rec.get("id") and old["who"] == "bot":
                old.update(text=rec.get("text"), kb=rec.get("kb"), t_last=rec["t"], n=old.get("n", 1) + 1)
                _flush_soon()
                return
    last = log[-1] if log else None
    if last and rec["who"] == "bot" and {k: last.get(k) for k in ("who", "do", "text")} == {k: rec.get(k) for k in ("who", "do", "text")}:
        last["n"], last["t_last"] = last.get("n", 1) + 1, rec["t"]  # спам одним и тем же — одной строкой
    else:
        if len(log) >= KEEP:
            _archive(log.popleft())
        log.append({k: v for k, v in rec.items() if v is not None})
    _flush_soon()


def _flush_soon():
    if PATH and _state["timer"] is None:
        try:
            _state["timer"] = asyncio.get_running_loop().call_later(3, flush)
        except RuntimeError:
            pass


_DAY_FILE = re.compile(r"chat-(\d{4}-\d\d-\d\d)\.jsonl\Z")


def _day(t):
    return time.strftime("%Y-%m-%d", time.gmtime(t + 3 * 3600))  # по Москве


def _archive(rec):
    """Запись, вытесненную из последних KEEP, дописать в файл её дня."""
    if not PATH:
        return
    try:
        fd = os.open(os.path.join(os.path.dirname(PATH), f"chat-{_day(rec['t'])}.jsonl"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        if _state.get("pruned") != _day(time.time()):
            _state["pruned"] = _day(time.time())
            _prune()
    except Exception as e:
        print(f"[чат] архив не записал: {type(e).__name__} {e}", flush=True)


def _prune():
    """Удалить дни архива старше ARCHIVE_DAYS (только свои файлы chat-ГГГГ-ММ-ДД.jsonl)."""
    folder, oldest = os.path.dirname(PATH), _day(time.time() - ARCHIVE_DAYS * 86400)
    for name in os.listdir(folder):
        m = _DAY_FILE.match(name)
        if m and m.group(1) < oldest:
            os.remove(os.path.join(folder, name))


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


OLD = os.path.join(DIR.split(":")[0], "history.jsonl") if DIR else None


async def backfill(ub, username, days=14, limit=5000):
    """Один раз: прошлая переписка с этим ботом (и только с ним) через юзербот — в history.jsonl, с той же очисткой от ключей.
    Видно последнее состояние сообщений: прежние экраны и нажатия Telegram не хранит."""
    if not OLD or (os.path.exists(OLD) and os.path.getsize(OLD)):
        return
    bot_id, main = None, _state["chat"]()  # чат, куда бот пишет: личка или группа с ним
    where = "группа" if isinstance(main, int) and main < 0 else "личка"
    for _ in range(60):
        if ub.ready:
            break
        await asyncio.sleep(10)
    else:
        return
    rows, offset, since = [], 0, time.time() - days * 86400
    try:
        if where == "группа":
            bot_id, username = (await ub.client.get_entity(username)).id, main
        while len(rows) < limit:
            msgs = await ub.client.get_messages(username, limit=100, offset_id=offset)
            for m in msgs:
                ts = m.date.timestamp() if m.date else 0
                if ts < since:
                    msgs = []
                    break
                if bot_id and not m.out and m.sender_id != bot_id:
                    continue  # в группе берём только твои сообщения и бота
                rows.append({"t": round(ts), "who": "ты" if m.out else "bot", "id": m.id, "text": clean(m.message or "[файл]", mine=bool(m.out)),
                             "kb": [[b.text for b in row] for row in m.buttons] if m.buttons else None,
                             "edited": round(m.edit_date.timestamp()) if getattr(m, "edit_date", None) else None})
            if not msgs:
                break
            offset = msgs[-1].id
            await asyncio.sleep(1)  # не злить Telegram
        fd = os.open(OLD + ".tmp", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.writelines(json.dumps({k: v for k, v in x.items() if v is not None}, ensure_ascii=False) + "\n" for x in reversed(rows))
        os.replace(OLD + ".tmp", OLD)
        print(f"[чат] прошлая переписка: {len(rows)} сообщений за {days} дн. ({where})", flush=True)
    except Exception as e:
        print(f"[чат] прошлую переписку не прочитал: {type(e).__name__} {str(e)[:150]}", flush=True)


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
    if not kind or (kind == "всплыло" and not method.text) or (chat is not None and not (isinstance(chat, int) and (chat > 0 or chat == _state["chat"]()))):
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


def setup(dp, bot, chat):
    _state["chat"] = chat
    if PATH:
        load()
        add({"t": round(time.time(), 1), "who": "bot", "do": "запуск", "text": ""})
        flush()
        dp.message.outer_middleware(on_message)
        dp.callback_query.outer_middleware(on_callback)
        bot.session.middleware(on_request)
