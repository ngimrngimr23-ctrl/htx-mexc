"""Сигналы платного бота: второй аккаунт Telegram читает один чат — с этим ботом (или каналом) — и ничего не отправляет.

Подключение — /arb_key signals API_ID API_HASH СЕССИЯ @бот, отключение — /arb_key signals off (ещё и выходит из аккаунта).
Сессия даёт полный доступ к аккаунту, поэтому лежит только в файле на сервере (папка службы, доступ — владельцу): ни в общую
базу, ни в журнал, ни в /ops не попадает. Обновлений Telegram не получаем (receive_updates=False): раз в EVERY сек. спрашиваем
новые сообщения одного этого чата. Сообщения — в signals.jsonl, пока только для разбора: сделок по ним бот не делает."""

import asyncio
import json
import os
import time

EVERY = 5
HISTORY = 20000
DIR = os.environ.get("STATE_DIRECTORY")
DIR = DIR.split(":")[0] if DIR else None
state = {"client": None, "me": "", "src": "", "n": 0, "last": 0, "err": "", "task": None}


def _path(name):
    if not DIR:
        raise RuntimeError("нет папки службы на сервере")
    return os.path.join(DIR, name)


def _write(path, text, mode=os.O_TRUNC):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | mode, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def _key():
    try:
        with open(_path("signals_key.json")) as f:
            return json.load(f)
    except (OSError, ValueError, RuntimeError):
        return None


def _last_id():
    """Сколько сообщений записано и номер последнего."""
    n = last = 0
    try:
        with open(_path("signals.jsonl")) as f:
            for line in f:
                try:
                    last, n = max(last, json.loads(line)["id"]), n + 1
                except (ValueError, KeyError):
                    pass  # строка, оборванная перезапуском
    except OSError:
        pass
    return n, last


def _row(m):
    links = [b.url for row in (m.buttons or []) for b in row if getattr(b, "url", None)]
    return json.dumps({k: v for k, v in {"id": m.id, "t": round(m.date.timestamp()), "text": m.raw_text or "", "links": links}.items() if v},
                      ensure_ascii=False) + "\n"


async def _open(k):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    client = TelegramClient(StringSession(k["session"]), int(k["api_id"]), k["api_hash"], receive_updates=False, flood_sleep_threshold=60)
    try:
        await asyncio.wait_for(client.connect(), 30)
        if not await client.is_user_authorized():
            raise PermissionError("сессия недействительна — получи новую")
        src = await client.get_entity(k["src"])
        if not (getattr(src, "bot", False) or hasattr(src, "title")):
            raise PermissionError("это не бот и не канал, а человек — его переписку не читаю")
        me = await client.get_me()
        return client, src, "@" + me.username if me.username else str(me.id)
    except BaseException:
        await client.disconnect()
        raise


async def _read(client, src):
    """Дочитать историю (сначала старые) и следить за новыми."""
    state["n"], state["last"] = _last_id()
    if not state["last"]:  # первый раз: не глубже последних HISTORY сообщений
        edge = await client.get_messages(src, limit=1, add_offset=HISTORY)
        state["last"] = edge[0].id if edge else 0
    while True:
        rows = []
        async for m in client.iter_messages(src, min_id=state["last"], reverse=True, limit=1000):
            state["last"] = max(state["last"], m.id)
            if not m.out and m.raw_text:
                rows.append(_row(m))
        if rows:
            _write(_path("signals.jsonl"), "".join(rows), os.O_APPEND)
            state["n"] += len(rows)
        state["err"] = ""
        if len(rows) < 500:
            await asyncio.sleep(EVERY)


async def run():
    """Читает, пока есть ключ. Обрыв — переподключение; битую сессию не перебираем."""
    while True:
        k, client, pause = _key(), None, 60
        if not k:
            return
        try:
            client, src, state["me"] = await _open(k)
            state.update(client=client, src=k["src"])
            print("[сигналы] подключено, читаю чат платного бота", flush=True)
            await _read(client, src)
        except PermissionError as e:
            state["err"] = str(e)
            print(f"[сигналы] {e}", flush=True)
            return
        except Exception as e:
            state["err"] = type(e).__name__
            pause = max(60, int(getattr(e, "seconds", 0) or 0))
            print(f"[сигналы] обрыв: {type(e).__name__}", flush=True)
        finally:
            state["client"] = None
            if client:
                await client.disconnect()
        await asyncio.sleep(pause)


async def _stop():
    t, state["task"] = state["task"], None
    if t:
        t.cancel()
        await asyncio.gather(t, return_exceptions=True)


def start():
    if DIR and _key() and (state["task"] is None or state["task"].done()):
        state["task"] = asyncio.create_task(run())


async def connect(api_id, api_hash, session, src):
    """Проверить и сохранить. Другой источник — прежние сообщения убираем в сторону. Возвращает имя аккаунта."""
    k = {"api_id": int(api_id), "api_hash": api_hash, "session": session, "src": src if src.startswith("@") else "@" + src}
    _path("")  # нет папки — скажем до входа
    old = _key()
    await _stop()
    try:
        client, _, me = await _open(k)
    except BaseException:
        start()  # прежнее подключение, если было
        raise
    await client.disconnect()
    if old and old["src"].lower() != k["src"].lower() and os.path.exists(_path("signals.jsonl")):
        os.replace(_path("signals.jsonl"), _path(f"signals-{int(time.time())}.jsonl"))
    _write(_path("signals_key.json"), json.dumps(k))
    start()
    return me


async def off():
    """Выйти из аккаунта и удалить ключ. True — вышел; False — ключ удалён, но вход надо закрыть в «Устройствах»."""
    k = _key()
    await _stop()
    done = False
    if k:
        try:
            client, _, _ = await _open(k)
            done = bool(await client.log_out())
        except Exception as e:
            print(f"[сигналы] выход: {type(e).__name__}", flush=True)
        os.remove(_path("signals_key.json"))
    return done


def describe():
    if not _key():
        return "не подключены"
    if state["client"]:
        return f"читаю {state['src']} с аккаунта {state['me']}, сообщений: {state['n']}"
    return f"не подключено: {state['err'] or 'подключаюсь'}"
