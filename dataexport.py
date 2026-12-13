"""/arb_data — выгрузка данных для анализа арбитража.

  /arb_data            что собирается и сколько места занято
  /arb_data 7          архив собранного за 7 дней (по умолчанию 7, максимум — сколько хранится)
  /arb_data hist 90    история задним числом за 90 дней: наши исполнения HTX и Gate, депозиты
                       и выводы, свечи HTX и Gate по монетам, вся переписка с ботом (через юзербот)

Архив (.zip) приходит файлом в чат — его можно переслать на анализ.
"""

import asyncio
import datetime
import io
import json
import re
import time
import zipfile

from aiogram import Router, types
from aiogram.filters import Command, CommandObject
from aiogram.types import BufferedInputFile

import arbitrage as A
import datalog

router = Router()
_job = {"task": None, "what": ""}

README = """Данные арбитража HTX → Gate. Все времена — unix-секунды (UTC). Файлы — JSON Lines (строка = запись).

=== Собираемое ботом (/arb_data N) ===
bar.jsonl   минутные бары по монетам из списка автоарбитража (стаканы проверяются каждую секунду):
            c монета, t начало минуты, n снимков, mn/mx/last спред HTX ask → Gate bid, %;
            если спред был > −1% — ещё: pct заданный %, x сколько $ можно было купить на HTX и сразу
            продать на Gate с грязным спредом ≥ pct (по стаканам), xs средний спред на этот объём,
            deal "b" — шла наша покупка, ha/hb HTX ask/bid, gb/ga Gate bid/ask,
            hd глубина асков HTX в $ до +1/+2/+5% от лучшей, gd глубина бидов Gate в $ до −1/−2/−5%.
ep.jsonl    эпизоды возможностей: t начало, end конец, dur сек, spk пик спреда, xpk пик $ при pct,
            usdt0 свободно USDT на HTX в начале, deal0/deal — шла ли наша покупка в начале/в конце,
            ha0/gb0 цены в начале.
scan.jsonl  весь рынок HTX⇄Gate, окна по 5 мин: hg макс. спред купить HTX → продать Gate, gh обратно,
            h/g — сколько проходов спред был ≥ 0.5/1/2/3% (нет поля — ни разу), ha HTX ask, gb Gate bid,
            hv/gv объём 24ч $. Строка c="*" — сколько проходов и монет было в окне.
            Пишутся только монеты со спредом ≥ 0.5% хоть в одном направлении.
sig.jsonl   кандидаты сканера (дошли до стаканов): sp спред по лучшей цене, usd сколько $ прокрутить,
            avg средний грязный спред на объём, net чистый, fee комиссия вывода $, route/ca сеть/контракт,
            first когда монета впервые дала сигнал в серии, out чем кончилось:
            sent отправлен, net мало чистыми, mt/mp фильтры суммы/прибыли, halal / halal_later,
            auto ответ автоарбитража.
why.jsonl   почему автоарбитраж не покупал монету (каждая новая причина, повтор — раз в 10 мин).
msg.jsonl   все сообщения автоарбитража в чат.
fill.jsonl  шаги наших сделок: buy (q кол-во, usd, plan_usd сколько планировали, budget деньги,
            avail сколько было в стаканах при этом % без ограничения деньгами, pct, глубина),
            wd вывод с HTX, wd_ok проверка вывода (after сек.), fwd кошелёк → Gate (after сек. от вывода),
            credit зачисление на Gate (after сек. от начала сделки), sell (mode ioc/bid/ladder, be безубыток).
deal.jsonl  завершённые сделки целиком: cost/proceeds/pnl, партии с временами at/ok_at/fwd_at.
net.jsonl   смены статусов вывода (w) / депозита (d) по сетям HTX и Gate, w0/d0 было, sp спред в момент.
cap.jsonl   капитал раз в 10 мин: USDT на HTX (free/frozen), Gate; раз в час — всё (total, parts).
prof.jsonl  раз в сутки профиль каждой общей монеты: hv/gv объём, hsp/gsp спред стакана %, px цена,
            hch сети HTX [имя, вывод, депозит, комиссия], gch сети Gate, hs/gs данные пары HTX/Gate
            (даты листинга и т.п.), ex на каких доп. биржах есть, mk число спот-рынков (@SpreaderApp).

=== История задним числом (/arb_data hist N) ===
fills_htx.jsonl / fills_gate.jsonl   наши исполнения (как отдают биржи), поле asset добавлено.
transfers_htx.jsonl / transfers_gate.jsonl   депозиты и выводы (сырые записи бирж).
klines.jsonl   свечи: ex, asset, iv (5m/1h), t, o/h/l/c, v (объём в USDT, где есть).
chat.jsonl     переписка с ботом: id, t, out (true — твоё сообщение), text, btn (кнопки).
problems.txt   что не удалось загрузить.
"""


def _jl(rows):
    return "\n".join(json.dumps(r, ensure_ascii=False, default=str, separators=(",", ":")) for r in rows)


async def _send_zip(message, name, files, caption):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for fname, text in files.items():
            z.writestr(fname, text)
    data = buf.getvalue()
    if len(data) > 48 * 1024 * 1024:
        await message.answer(f"⚠️ Архив {len(data) // 1024 // 1024} МБ — больше лимита Telegram (50 МБ). "
                             f"Возьми меньше дней.")
        return
    await message.answer_document(BufferedInputFile(data, filename=name), caption=caption)


def _status_text():
    st = datalog.log.stats
    buf = sum(len(v) for v in datalog.log.buf.values())
    ago = f"{int(time.time() - st['last_flush'])} сек. назад" if st["last_flush"] else "ещё не было"
    lines = [
        "📊 <b>Сбор данных для анализа арбитража</b>",
        "",
        "Пишется: стаканы монет из списка (каждую секунду → минутные бары и эпизоды), спреды всего "
        "рынка HTX⇄Gate (окна по 5 мин), кандидаты сканера с итогом, причины отказов, шаги и итоги "
        "сделок, капитал, смены статусов сетей, профили монет раз в сутки.",
        "",
        f"Сброс в Upstash: {ago}; сегодня записано {st['bytes'] // 1024} КБ ({st['rows']} строк, "
        f"{st['cmds']} команд), лимит в сутки {datalog.DAILY_CAP // 1024 // 1024} МБ.",
        f"В памяти ждут записи: {buf} строк.",
    ]
    if st["last_err"]:
        lines.append(f"⚠️ Последняя ошибка записи: <code>{st['last_err']}</code>")
    if st["dropped"]:
        lines.append(f"Отброшено сверх лимита: {st['dropped']}")
    lines += ["",
              "<code>/arb_data 7</code> — архив собранного за 7 дней",
              "<code>/arb_data hist 90</code> — история задним числом за 90 дней (сделки, переводы, свечи, "
              "переписка с ботом); займёт несколько минут"]
    if _job["task"] and not _job["task"].done():
        lines.append(f"\n⏳ Сейчас идёт: {_job['what']}")
    return "\n".join(lines)


@router.message(Command("arb_data"))
async def cmd_data(message: types.Message, command: CommandObject):
    if not await A._guard(message):
        return
    args = (command.args or "").split()
    if not args:
        await message.answer(_status_text(), parse_mode="HTML")
        return
    if _job["task"] and not _job["task"].done():
        await message.answer(f"⏳ Уже идёт: {_job['what']}. Дождись архива.")
        return
    if not A.ctx.redis:
        await message.answer("Upstash не настроен — собранных данных нет.")
        return
    if args[0].lower() == "hist":
        days = int(args[1]) if len(args) > 1 and args[1].isdigit() else 90
        days = max(1, min(days, 180))
        _job["what"] = f"история за {days} дн."
        _job["task"] = A.spawn(_hist_job(message, days))
        return
    if not args[0].isdigit():
        await message.answer("Формат: <code>/arb_data</code>, <code>/arb_data 7</code> или "
                             "<code>/arb_data hist 90</code>", parse_mode="HTML")
        return
    days = max(1, min(int(args[0]), 730))
    _job["what"] = f"архив за {days} дн."
    _job["task"] = A.spawn(_export_job(message, days))


async def _export_job(message, days):
    wait = await message.answer(f"⏳ Собираю архив за {days} дн.…")
    try:
        await datalog.log.flush()
        since = time.time() - days * 86400
        files = {"README.txt": README}
        counts = []
        for kind in datalog.KEEP_DAYS:
            rows = await datalog.log.read(kind, since)
            if rows:
                files[f"{kind}.jsonl"] = _jl(rows)
            counts.append(f"{kind} {len(rows)}")
        stamp = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M")
        await _send_zip(message, f"arb_data_{days}d_{stamp}.zip", files,
                        f"📊 Данные за {days} дн.: " + ", ".join(counts))
    except Exception as e:
        await message.answer(f"⚠️ Архив не собрался: <code>{type(e).__name__}: {str(e)[:200]}</code>",
                             parse_mode="HTML")
    finally:
        try:
            await wait.delete()
        except Exception:
            pass


# ---------- история задним числом ----------

async def _htx_transfers_raw(since, currencies, problems):
    """Все депозиты и выводы HTX как есть (с сетью, хэшем, временем изменения)."""
    seen, out = set(), []

    async def query(kind, currency):
        frm = None
        while True:
            params = {"type": kind, "size": 500, "direct": "next"}
            if currency:
                params["currency"] = currency.lower()
            if frm:
                params["from"] = frm
            rows = await A._hist_req(A.htx_req, "GET", "/v1/query/deposit-withdraw", params) or []
            for r in rows:
                if (kind, r.get("id")) in seen or r.get("created-at", 0) / 1000 < since:
                    continue
                seen.add((kind, r.get("id")))
                out.append(dict(r, kind=kind))
            if len(rows) < 500 or min(r.get("created-at", 0) for r in rows) / 1000 < since:
                break
            frm = min(r["id"] for r in rows) - 1

    for kind in ("withdraw", "deposit"):
        for c in [None] + list(currencies):
            try:
                await query(kind, c)
            except Exception as e:
                if c is None:
                    problems.append(f"HTX {kind} (все монеты): {str(e)[:100]}")
    return out


async def _gate_transfers_raw(since, until, problems):
    out = []
    t = since
    while t < until:
        end = min(t + 29 * 86400, until)
        for kind, path in (("deposit", "/wallet/deposits"), ("withdraw", "/wallet/withdrawals")):
            offset = 0
            while True:
                try:
                    rows = await A._hist_req(A.gate_req, "GET", path, {"from": int(t), "to": int(end), "limit": 500,
                                                                       "offset": offset}) or []
                except Exception as e:
                    problems.append(f"Gate {kind}: {str(e)[:100]}")
                    break
                out += [dict(r, kind=kind) for r in rows]
                if len(rows) < 500:
                    break
                offset += 500
        t = end
    return out


async def _klines(asset, hsym, since, problems):
    """Свечи HTX (публичные: 5 мин ~7 дней, 1 ч ~83 дня) и Gate (1 ч за весь период, 5 мин 7 дней)."""
    out = []
    s = A.http()
    for iv, per in (("5m", "5min"), ("1h", "60min")):
        if not hsym:
            break
        try:
            async with s.get("https://api.huobi.pro/market/history/kline",
                             params={"symbol": hsym.lower(), "period": per, "size": 2000},
                             headers=A.HTX_HEADERS, timeout=A.TIMEOUT) as r:
                data = await r.json(content_type=None)
            for k in data.get("data") or []:
                if k["id"] >= since:
                    out.append({"ex": "HTX", "asset": asset, "iv": iv, "t": k["id"], "o": k["open"], "h": k["high"],
                                "l": k["low"], "c": k["close"], "v": k.get("vol")})
        except Exception as e:
            problems.append(f"{asset} свечи HTX {iv}: {str(e)[:80]}")
        await asyncio.sleep(0.2)
    now = int(time.time())
    for iv, sec, start in (("5m", 300, max(since, now - 7 * 86400)), ("1h", 3600, since)):
        t = int(start)
        while t < now:
            end = min(t + sec * 900, now)
            try:
                async with s.get("https://api.gateio.ws/api/v4/spot/candlesticks",
                                 params={"currency_pair": A.gsym(asset), "interval": iv, "from": t, "to": end},
                                 timeout=A.TIMEOUT) as r:
                    data = await r.json(content_type=None)
                if isinstance(data, dict):
                    problems.append(f"{asset} свечи Gate {iv}: {str(data)[:80]}")
                    break
                for k in data:
                    # [время, объём в USDT, закрытие, макс, мин, открытие, ...]
                    out.append({"ex": "Gate", "asset": asset, "iv": iv, "t": int(k[0]), "o": float(k[5]),
                                "h": float(k[3]), "l": float(k[4]), "c": float(k[2]), "v": float(k[1])})
            except Exception as e:
                problems.append(f"{asset} свечи Gate {iv}: {str(e)[:80]}")
                break
            t = end
            await asyncio.sleep(0.2)
    return out


async def _chat_history(since, problems, progress):
    """Переписка с ботом через юзербот (твой аккаунт): все сообщения начиная с since."""
    sp = getattr(A.ctx, "spreader", None)
    ub = sp.ub if sp else None
    if not ub or not ub.ready:
        problems.append("переписка: юзербот не подключён (TG_API_ID / TG_API_HASH / TG_SESSION)")
        return []
    try:
        from telethon.errors import FloodWaitError
    except Exception:
        FloodWaitError = None
    chat_id = A.ctx.chat_get() if A.ctx.chat_get else None
    if chat_id and int(chat_id) < 0:
        entity = int(chat_id)  # сигналы идут в группу — читаем её
    else:
        me = await A.ctx.bot.get_me()
        entity = me.username
    out, offset, tries = [], 0, 0
    while True:
        try:
            msgs = await ub.client.get_messages(entity, limit=100, offset_id=offset)
        except Exception as e:
            if FloodWaitError and isinstance(e, FloodWaitError) and e.seconds <= 300 and tries < 5:
                tries += 1
                await asyncio.sleep(e.seconds + 1)
                continue
            problems.append(f"переписка: {type(e).__name__} {str(e)[:100]}")
            break
        tries = 0
        if not msgs:
            break
        stop = False
        for m in msgs:
            ts = m.date.timestamp() if m.date else 0
            if ts < since:
                stop = True
                break
            btn = None
            if m.buttons:
                btn = []
                for row in m.buttons:
                    for b in row:
                        data = getattr(b, "data", None)
                        btn.append([b.text, data.decode(errors="replace") if isinstance(data, bytes) else None])
            out.append({"id": m.id, "t": round(ts), "out": bool(m.out), "text": m.message or "", "btn": btn})
        offset = msgs[-1].id
        if len(out) % 2000 < 100:
            await progress(f"переписка: {len(out)} сообщений…")
        if stop:
            break
        await asyncio.sleep(0.5)  # не злить Telegram
    out.sort(key=lambda r: r["t"])
    return out


async def _hist_job(message, days):
    wait = await message.answer(f"⏳ Собираю историю за {days} дн.: сделки, переводы, свечи, переписку. "
                                f"Это несколько минут — биржи ограничивают частоту запросов.")
    last_edit = {"t": 0.0}

    async def progress(text):
        if time.time() - last_edit["t"] < 15:
            return
        last_edit["t"] = time.time()
        try:
            await wait.edit_text(f"⏳ История за {days} дн.: {text}")
        except Exception:
            pass

    problems, files = [], {"README.txt": README}
    now = time.time()
    since = now - days * 86400
    try:
        await A._hist_cache_load()
        # Монеты: список автоарбитража, всё, что встречалось в статистике, и монеты из переводов.
        await progress("депозиты и выводы Gate…")
        gtr = await _gate_transfers_raw(since, now, problems)
        assets = {c.upper() for c in A.arb["coins"]} | {c.upper() for c in A.arb.get("stats_coins", {})}
        assets |= {str(r.get("currency", "")).upper().split("-")[0] for r in gtr}
        assets = sorted(a for a in assets if a and a not in A.STABLES)
        htx_of = {c.upper(): (cfg.get("htx_coin") or c).upper() for c, cfg in A.arb["coins"].items()}
        await progress("депозиты и выводы HTX…")
        htr = await _htx_transfers_raw(since, [htx_of.get(a, a) for a in assets], problems)
        files["transfers_gate.jsonl"] = _jl(gtr)
        files["transfers_htx.jsonl"] = _jl(htr)

        fh, fg, kl = [], [], []
        for i, asset in enumerate(assets):
            await progress(f"сделки и свечи: {asset} ({i + 1}/{len(assets)})…")
            hc = htx_of.get(asset, asset)
            hsym = (A.arb["coins"].get(asset) or {}).get("htx_symbol")
            if not hsym:
                try:
                    hsym = await A.htx_usdt_pair(hc)
                except Exception as e:
                    problems.append(f"{asset}: пара на HTX не найдена ({str(e)[:60]})")
            if hsym:
                try:
                    fh += [dict(r, asset=asset, symbol=hsym) for r in await A.htx_trades(hsym, since, now)]
                except Exception as e:
                    problems.append(f"{asset} сделки HTX: {str(e)[:100]}")
            try:
                fg += [dict(r, asset=asset) for r in await A.gate_trades(A.gsym(asset), since, now)]
            except Exception as e:
                if not re.search(r"INVALID_CURRENCY|INVALID_PARAM", str(e)):
                    problems.append(f"{asset} сделки Gate: {str(e)[:100]}")
            kl += await _klines(asset, hsym, since, problems)
        await A._hist_cache_save()
        files["fills_htx.jsonl"] = _jl(fh)
        files["fills_gate.jsonl"] = _jl(fg)
        files["klines.jsonl"] = _jl(kl)

        await progress("переписка с ботом…")
        chat = await _chat_history(since, problems, progress)
        files["chat.jsonl"] = _jl(chat)
        files["problems.txt"] = "\n".join(problems) or "всё загрузилось"
        stamp = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M")
        await _send_zip(message, f"arb_hist_{days}d_{stamp}.zip", files,
                        f"📚 История за {days} дн.: монет {len(assets)}, исполнений HTX {len(fh)} / Gate {len(fg)}, "
                        f"переводов {len(htr) + len(gtr)}, свечей {len(kl)}, сообщений {len(chat)}"
                        + (f"; проблем: {len(problems)} (problems.txt)" if problems else ""))
    except Exception as e:
        await message.answer(f"⚠️ История не собралась: <code>{type(e).__name__}: {str(e)[:200]}</code>",
                             parse_mode="HTML")
    finally:
        try:
            await wait.delete()
        except Exception:
            pass
