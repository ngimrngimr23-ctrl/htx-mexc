"""/arb_data — выгрузка данных для анализа арбитража.

  /arb_data            что собирается и сколько места занято
  /arb_data 7          архив собранного за 7 дней (по умолчанию 7, максимум — сколько хранится)
  /arb_data hist 90    история задним числом за 90 дней: наши исполнения HTX и Gate, депозиты
                       и выводы, свечи HTX и Gate по монетам, вся переписка с ботом (через юзербот)

Архив (.zip) приходит файлом в чат — его можно переслать на анализ.
"""

import asyncio
import datetime
import html
import json
import os
import re
import shutil
import tempfile
import time
import zipfile

from aiogram import Router, types
from aiogram.filters import Command, CommandObject
from aiogram.types import FSInputFile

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
            xl — то же «сколько $ можно прокрутить», если бы % был 1/2/3/4/5 (макс. за минуту),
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
            auto ответ автоарбитража. dir — откуда → куда: HTX>Gate / Gate>HTX (основной сканер) и связки
            с доп. биржами (HTX>BingX, DigiFinex>Gate, Bitunix>Gate…; там hv/gv — объём биржи покупки/продажи, ещё out:
            quiet без сообщения (рано по /ss или пауза /cd) — предложена только автоарбитражу, ответ в auto;
            top не вошла в число связок за проход (предел 60), book нет стакана, contract разный контракт, closed нет
            открытой общей сети (closed и contract — раз в 10 мин. на связку), median цена продажи выше медианы рынка).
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
klines.jsonl   свечи по монетам, где мы торговали: [биржа, монета, интервал 5m/1h, t, o, h, l, c, объём USDT].
chat.jsonl     переписка с ботом, от новых к старым: id, t, out (true — твоё сообщение), text, btn (кнопки).
problems.txt   что не удалось загрузить.
"""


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
        lines.append(f"⚠️ Последняя ошибка записи: <code>{html.escape(st['last_err'])}</code>")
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
    out = _Out()
    try:
        await datalog.log.flush()
        since = time.time() - days * 86400
        out.text("README.txt", README)
        counts = []
        for kind in datalog.KEEP_DAYS:
            n = 0
            async for r in datalog.log.each(kind, since):
                out.row(f"{kind}.jsonl", r)
                n += 1
            counts.append(f"{kind} {n}")
        path = out.zip_bytes()
        size = os.path.getsize(path)
        if size > 48 * 1024 * 1024:
            await message.answer(f"⚠️ Архив {size // 1024 // 1024} МБ — больше лимита Telegram (50 МБ). "
                                 f"Возьми меньше дней.")
            return
        stamp = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M")
        await message.answer_document(FSInputFile(path, filename=f"arb_data_{days}d_{stamp}.zip"),
                                      caption=f"📊 Данные за {days} дн.: " + ", ".join(counts))
    except Exception as e:
        await message.answer(f"⚠️ Архив не собрался: <code>{html.escape(type(e).__name__ + ': ' + str(e)[:200])}</code>",
                             parse_mode="HTML")
    finally:
        out.close()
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


async def _klines(out, asset, hsym, since, problems):
    """Свечи HTX (публичные: 5 мин ~7 дней, 1 ч ~83 дня) и Gate (1 ч за весь период, 5 мин 7 дней).
    Сразу в файл, компактно: [биржа, монета, интервал, t, o, h, l, c, v]. Возвращает число свечей."""
    n = 0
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
                    out.row("klines.jsonl", ["HTX", asset, iv, k["id"], k["open"], k["high"], k["low"], k["close"],
                                             k.get("vol")])
                    n += 1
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
                    out.row("klines.jsonl", ["Gate", asset, iv, int(k[0]), float(k[5]), float(k[3]), float(k[4]),
                                             float(k[2]), float(k[1])])
                    n += 1
            except Exception as e:
                problems.append(f"{asset} свечи Gate {iv}: {str(e)[:80]}")
                break
            t = end
            await asyncio.sleep(0.2)
    return n


class _Out:
    """Файлы архива на диске: строки пишутся сразу, в памяти ничего не копится
    (на Render ~512 МБ — история за 90 дней в памяти роняла бота)."""

    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="arbhist_")
        self.files, self.counts = {}, {}

    def row(self, name, r):
        f = self.files.get(name)
        if f is None:
            f = self.files[name] = open(os.path.join(self.dir, name), "w", encoding="utf-8")
        f.write(json.dumps(r, ensure_ascii=False, default=str, separators=(",", ":")) + "\n")
        self.counts[name] = self.counts.get(name, 0) + 1

    def text(self, name, t):
        with open(os.path.join(self.dir, name), "w", encoding="utf-8") as f:
            f.write(t)

    def zip_bytes(self):
        for f in self.files.values():
            f.close()
        path = os.path.join(self.dir, "out.zip")
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
            for name in sorted(os.listdir(self.dir)):
                if name != "out.zip":
                    z.write(os.path.join(self.dir, name), name)
        return path

    def close(self):
        for f in self.files.values():
            try:
                f.close()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)


async def _chat_history(out, since, problems, progress):
    """Переписка с ботом через юзербот (твой аккаунт): все сообщения начиная с since — сразу в файл.
    Сообщения идут от новых к старым. Возвращает их число."""
    sp = getattr(A.ctx, "spreader", None)
    ub = sp.ub if sp else None
    if not ub or not ub.ready:
        problems.append("переписка: юзербот не подключён (TG_API_ID / TG_API_HASH / TG_SESSION)")
        return 0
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
    n, offset, tries = 0, 0, 0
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
            out.row("chat.jsonl", {"id": m.id, "t": round(ts), "out": bool(m.out), "text": m.message or "",
                                   "btn": btn})
            n += 1
        offset = msgs[-1].id
        await progress(f"переписка: {n} сообщений…")
        if stop:
            break
        await asyncio.sleep(0.5)  # не злить Telegram
    return n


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

    problems = []
    out = _Out()
    now = time.time()
    since = now - days * 86400
    try:
        out.text("README.txt", README)
        await A._hist_cache_load()
        await progress("депозиты и выводы…")
        gtr = await _gate_transfers_raw(since, now, problems)
        htx_of = {c.upper(): (cfg.get("htx_coin") or c).upper() for c, cfg in A.arb["coins"].items()}
        asset_of = {v: k for k, v in htx_of.items()}
        htr = await _htx_transfers_raw(since, sorted(set(htx_of.values())), problems)
        for r in gtr:
            out.row("transfers_gate.jsonl", r)
        for r in htr:
            out.row("transfers_htx.jsonl", r)
        # Монеты: список автоарбитража и всё, что за период выводилось/заводилось на HTX и Gate, —
        # в каждой сделке монета уходит с HTX и приходит на Gate. Не все монеты, что когда-либо были.
        assets = {c.upper() for c in A.arb["coins"]}
        assets |= {str(r.get("currency", "")).upper().split("-")[0] for r in gtr}
        assets |= {asset_of.get(str(r.get("currency", "")).upper(), str(r.get("currency", "")).upper()) for r in htr}
        assets = sorted(a for a in assets if a and a not in A.STABLES)
        del gtr, htr

        nh = ng = nk = 0
        for i, asset in enumerate(assets):
            await progress(f"сделки и свечи: {asset} ({i + 1}/{len(assets)})…")
            hc = htx_of.get(asset, asset)
            hsym = (A.arb["coins"].get(asset) or {}).get("htx_symbol")
            if not hsym:
                try:
                    hsym = await A.htx_usdt_pair(hc)
                except Exception as e:
                    problems.append(f"{asset}: пара на HTX не найдена ({str(e)[:60]})")
            had = 0
            if hsym:
                try:
                    for r in await A.htx_trades(hsym, since, now):
                        out.row("fills_htx.jsonl", dict(r, asset=asset, symbol=hsym))
                        nh += 1
                        had += 1
                except Exception as e:
                    problems.append(f"{asset} сделки HTX: {str(e)[:100]}")
            try:
                for r in await A.gate_trades(A.gsym(asset), since, now):
                    out.row("fills_gate.jsonl", dict(r, asset=asset))
                    ng += 1
                    had += 1
            except Exception as e:
                if not re.search(r"INVALID_CURRENCY|INVALID_PARAM", str(e)):
                    problems.append(f"{asset} сделки Gate: {str(e)[:100]}")
            if had or asset in A.arb["coins"]:  # свечи — только по монетам, где мы торговали
                nk += await _klines(out, asset, hsym, since, problems)
            if i % 10 == 9:
                await A._hist_cache_save()  # если процесс перезапустят — скачанное не пропадёт
        await A._hist_cache_save()

        await progress("переписка с ботом…")
        nc = await _chat_history(out, since, problems, progress)
        out.text("problems.txt", "\n".join(problems) or "всё загрузилось")
        path = out.zip_bytes()
        size = os.path.getsize(path)
        if size > 48 * 1024 * 1024:
            await message.answer(f"⚠️ Архив {size // 1024 // 1024} МБ — больше лимита Telegram (50 МБ). "
                                 f"Возьми меньше дней.")
            return
        stamp = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M")
        ntr = out.counts.get("transfers_htx.jsonl", 0) + out.counts.get("transfers_gate.jsonl", 0)
        await message.answer_document(
            FSInputFile(path, filename=f"arb_hist_{days}d_{stamp}.zip"),
            caption=(f"📚 История за {days} дн.: монет {len(assets)}, исполнений HTX {nh} / Gate {ng}, "
                     f"переводов {ntr}, свечей {nk}, сообщений {nc}"
                     + (f"; проблем: {len(problems)} (problems.txt)" if problems else "")))
    except Exception as e:
        await message.answer(f"⚠️ История не собралась: <code>{html.escape(type(e).__name__ + ': ' + str(e)[:200])}</code>",
                             parse_mode="HTML")
    finally:
        out.close()
        try:
            await wait.delete()
        except Exception:
            pass
