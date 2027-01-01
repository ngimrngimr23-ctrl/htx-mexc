"""Сигналы платного бота: второй аккаунт Telegram читает один чат — с этим ботом (или каналом) — и ничего не отправляет.

Подключение — /arb_key signals @бот (ссылка на страницу входа) или /arb_key signals API_ID API_HASH СЕССИЯ @бот, отключение — /arb_key signals off (ещё и выходит из аккаунта).
Сессия даёт полный доступ к аккаунту, поэтому лежит только в файле на сервере (папка службы, доступ — владельцу): ни в общую
базу, ни в журнал, ни в /ops не попадает. Обновлений Telegram не получаем (receive_updates=False): раз в EVERY сек. спрашиваем
новые сообщения одного этого чата. Сообщения — в signals.jsonl, пока только для разбора: сделок по ним бот не делает."""

import asyncio
import hashlib
import hmac
import json
import os
import secrets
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


# ---------- вход по одноразовой ссылке ----------
# Страницу отдаёт ops_server (HTTPS) из этого процесса через сокет в папке службы. Номер, код и пароль нигде не сохраняются и в
# журнал не пишутся; ссылка — одна, на LOGIN_SEC, число попыток ограничено.

LOGIN_SEC = 20 * 60
TRIES = 15
login = {"sha": "", "until": 0, "src": "", "client": None, "phone": "", "hash": "", "step": "", "tries": 0, "say": None, "web": None}
_login_lock = asyncio.Lock()
_ERR = {"PhoneNumberInvalidError": "Номер неверный. Введи с кодом страны: +7…", "PhoneCodeInvalidError": "Код неверный, проверь и введи ещё раз.",
        "PhoneCodeExpiredError": "Код устарел. Возьми в боте новую ссылку.", "PasswordHashInvalidError": "Пароль неверный, попробуй ещё раз.",
        "PhoneNumberBannedError": "Этот номер заблокирован в Telegram.", "PhoneNumberUnoccupiedError": "На этом номере нет аккаунта Telegram."}
PAGE = """<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Вход второго аккаунта</title><style>body{font:17px/1.5 system-ui,sans-serif;max-width:480px;margin:0 auto;padding:24px 16px;background:#fff;color:#111}
input,button{font:inherit;width:100%;box-sizing:border-box;margin:12px 0;padding:14px;border-radius:12px;border:1px solid #888}
button{background:#1769e0;color:#fff;border:0}button:disabled{opacity:.5}@media(prefers-color-scheme:dark){body{background:#111;color:#eee}}</style>
<h2>Второй аккаунт Telegram</h2><p id="h">Загружаю…</p><form id="f" hidden><input id="v" autocomplete="off"><button id="b">Дальше</button></form><p id="s"></p><script>
const $=i=>document.getElementById(i),T={phone:["Номер телефона аккаунта, где подписка, с кодом страны","tel","+7…"],
code:["Код, который Telegram прислал в этот аккаунт","text","Код"],password:["Облачный пароль этого аккаунта (двухэтапная проверка)","password","Пароль"]};
let step="";
function show(r){if(r.step&&r.step!==step){step=r.step;$("v").value=""}$("s").textContent=r.text||"";const t=T[step];$("f").hidden=!t;
if(t){$("h").textContent=t[0];$("v").type=t[1];$("v").placeholder=t[2];$("v").inputMode=step=="code"?"numeric":""}else $("h").textContent=r.done?"Готово":""}
async function go(d){$("b").disabled=true;try{const r=await fetch(location.pathname,{method:"POST",body:JSON.stringify(d)});show(await r.json())}
catch(e){$("s").textContent="Нет связи, попробуй ещё раз"}$("b").disabled=false}
$("f").onsubmit=e=>{e.preventDefault();$("s").textContent="Подожди…";go({step,value:$("v").value})};go({step:"state"})</script></html>"""


async def _drop_login(leave=False):
    c = login["client"]
    login.update(sha="", until=0, client=None, phone="", hash="", step="")
    if c:
        try:
            if leave:
                await c.log_out()
            await c.disconnect()
        except Exception as e:
            print(f"[сигналы] закрываю вход: {type(e).__name__}", flush=True)


async def new_login(src, say):
    """Код для ссылки входа. say(text) — написать в чат, когда подключится."""
    import userbot
    if not (userbot.API_ID and userbot.API_HASH):
        raise PermissionError("на сервере нет TG_API_ID / TG_API_HASH")
    async with _login_lock:
        await _drop_login()
        if not login["web"]:
            from aiohttp import web
            app = web.Application(client_max_size=4000)
            app.router.add_route("*", "/{code}", _web)
            runner = web.AppRunner(app, access_log=None)
            await runner.setup()
            path = _path("signin.sock")
            if os.path.exists(path):
                os.remove(path)
            await web.UnixSite(runner, path).start()
            login["web"] = runner
        code = secrets.token_urlsafe(32)
        login.update(sha=hashlib.sha256(code.encode()).hexdigest(), until=time.time() + LOGIN_SEC, src=src, step="phone", tries=0, say=say)
        return code


def _login_ok(code):
    return bool(login["sha"]) and time.time() < login["until"] and hmac.compare_digest(hashlib.sha256(code.encode()).hexdigest(), login["sha"])


async def _web(request):
    from aiohttp import web
    async with _login_lock:
        if not _login_ok(request.match_info["code"]):
            return web.json_response({"text": "Ссылка устарела или уже использована. Возьми в боте новую."}, status=404)
        if request.method != "POST":
            return web.Response(text=PAGE, content_type="text/html")
        try:
            d = json.loads(await request.text())
            step, value = str(d.get("step")), str(d.get("value") or "").strip()
        except (ValueError, AttributeError):
            return web.json_response({"text": "Не понял запрос."}, status=400)
        if step != login["step"] or not value:
            return web.json_response({"step": login["step"]})
        login["tries"] += 1
        if login["tries"] > TRIES:
            await _drop_login()
            return web.json_response({"text": "Слишком много попыток. Возьми в боте новую ссылку."})
        try:
            return web.json_response(await asyncio.wait_for(_login_step(value), 75))
        except Exception as e:
            name, secs = type(e).__name__, int(getattr(e, "seconds", 0) or 0)
            print(f"[сигналы] вход, шаг {step}: {name}", flush=True)
            text = f"Telegram просит подождать {secs // 60 + 1} мин." if secs else str(e) if isinstance(e, PermissionError) else \
                _ERR.get(name, f"Не вышло ({name}). Попробуй ещё раз.")
            return web.json_response({"step": login["step"], "text": text})


async def _login_step(value):
    import userbot
    from telethon import TelegramClient
    from telethon.errors import SessionPasswordNeededError
    from telethon.sessions import StringSession
    if login["step"] == "phone":
        if not login["client"]:
            login["client"] = TelegramClient(StringSession(), int(userbot.API_ID), userbot.API_HASH, receive_updates=False, flood_sleep_threshold=0)
        c = login["client"]
        if not c.is_connected():
            await c.connect()
        phone = "+" + "".join(x for x in value if x.isdigit())
        sent = await c.send_code_request(phone)
        login.update(phone=phone, hash=sent.phone_code_hash, step="code")
        return {"step": "code", "text": "Код придёт в Telegram на этот аккаунт, в чат «Telegram»."}
    c = login["client"]
    try:
        if login["step"] == "code":
            await c.sign_in(login["phone"], "".join(x for x in value if x.isdigit()), phone_code_hash=login["hash"])
        else:
            await c.sign_in(password=value)
    except SessionPasswordNeededError:
        login["step"] = "password"
        return {"step": "password"}
    # Вошли. Если дальше что-то не так — выходим из аккаунта, чтобы не оставлять лишний вход.
    src, say, session = login["src"], login["say"], c.session.save()
    try:
        await c.get_entity(src)
        await c.disconnect()
        me = await connect(userbot.API_ID, userbot.API_HASH, session, src)
    except Exception as e:
        try:
            await c.connect()
        except Exception:
            pass
        await _drop_login(leave=True)
        print(f"[сигналы] вошёл, но чат не открыл: {type(e).__name__}", flush=True)
        return {"step": "done", "text": f"Вошёл, но не смог открыть чат {src}: {e if isinstance(e, PermissionError) else type(e).__name__}. "
                                        "Из аккаунта вышел. Проверь имя бота и возьми новую ссылку."}
    await _drop_login()
    try:
        await say(me)
    except Exception as e:
        print(f"[сигналы] в чат не написал: {type(e).__name__}", flush=True)
    return {"step": "done", "done": True, "text": "Аккаунт подключён. Страницу можно закрыть."}
