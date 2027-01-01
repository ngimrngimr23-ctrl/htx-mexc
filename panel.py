"""Экраны с кнопками: /arb, /coin, /money, /signals, /stats, настройки. Сами ничего не решают: меняют те же настройки и
вызывают те же обработчики, что и прежние команды (они продолжают работать)."""

import asyncio
import html
import re
import time
from types import SimpleNamespace

from aiogram import F, Router, types
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.filters import Command, CommandObject
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

import arbitrage as A
import dataexport

router = Router()
S = None        # модуль сканера: его настройки, чёрный список, муты (ставит setup)
pending = {}    # chat_id → {"key", "arg", "ts"}: какое значение ждём от тебя числом или текстом
ASK_SEC = 600
D = A.D
fmt = A.fmt


def setup(scanner):
    global S
    S = scanner
    A.ctx.clear_ask = lambda chat_id: pending.pop(chat_id, None)


def _b(text, data):
    return InlineKeyboardButton(text=text, callback_data=data)


def _kb(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[r for r in rows if r])


def _pairs(buttons, n=2):
    return [buttons[i:i + n] for i in range(0, len(buttons), n)]


HOME = _b("🏠 Главная", "p:home")


class Via:
    """Нажатие кнопки как сообщение: прежним обработчикам команд нужен message от человека, а не от бота."""

    def __init__(self, callback):
        self._m, self.chat, self.from_user, self.text = callback.message, callback.message.chat, callback.from_user, ""

    def __getattr__(self, name):
        return getattr(self._m, name)


async def _run(handler, message, args=None):
    if args is None:
        await handler(message)
    else:
        await handler(message, SimpleNamespace(args=args))


# ---------- режим ----------

MODES = {"on": "💸 торгует на реальные деньги", "test": "🧪 тест: только пишет, что купил бы", "off": "⏸ выключен"}


def mode():
    return "off" if not A.arb["enabled"] else "test" if A.arb["dry_run"] else "on"


async def set_mode(m):
    A.arb["enabled"] = m != "off"
    was_halted = A.halted()
    if m != "off":
        A.arb["dry_run"] = m == "test"
        A.arb.pop("halt", None)
    elif was_halted:
        return "🛑 Уже остановлено всё, и текущие сделки тоже. Продолжить: /arb_on"
    again = A.carry_sell_again() if m == "on" else []
    await A.save()
    running = (f" Продолжаю остановленные сделки: {', '.join(A.deals)}." if was_halted and A.deals else
               f" Идущие сделки ({', '.join(A.deals)}) доведу до конца." if A.deals and m != "on" else "")
    return {"on": "💸 Автоарбитраж включён: покупаю и продаю на реальные деньги.",
            "test": "🧪 Тест: ничего не покупаю, только пишу, что купил бы.",
            "off": "⏸ Автоарбитраж выключен: ничего не покупаю. Накопленные монеты продаю дальше."}[m] + running + (
                f"\n🏷 Ставлю на продажу то, что копится на HTX: {', '.join(again)}." if again else "")


# ---------- настройки ----------
# ключ → (где лежит, раздел, название, единица, мин, макс, целое ли, пояснение). Без мин/макс — переключатель.

P = {
    "sp": ("s", "spread_percent", "Порог сигнала", "%", 0.01, 100, False, "сигнал от такого чистого спреда"),
    "v": ("s", "min_volume", "Объём за сутки", "$", 0, 1e9, True, "не меньше на обеих биржах"),
    "cd": ("s", "cooldown_min", "Пауза", " мин", 0, 1440, True, "не повторять сигнал по монете чаще"),
    "mt": ("s", "min_turnover_usd", "Сумма по стакану", "$", 0, 1e6, False, "сколько можно прокрутить, 0 — любая"),
    "mp": ("s", "min_profit_usd", "Прибыль от", "$", 0, 1e5, False, "меньше — не слать, 0 — любая"),
    "ss": ("s", "spread_stable_sec", "Спред держится", " сек", 0, 3600, True, "только для сообщений: столько подряд, 0 — слать сразу. Покупает бот без этого ожидания"),
    "dir": ("s", "scan_gate_to_htx", "Сигналы Gate→HTX", None, None, None, None, "обратное направление"),
    "tr": ("s", "require_transferable", "Только с переводом", None, None, None, None, "вывод и депозит открыты"),
    "spmax": ("s", "max_spread_percent", "Отсечка сверху", "%", 0, 10000, False, "выше — разные монеты под одним именем, 0 — выкл"),
    "gap": ("s", "max_book_gap_pct", "Разрыв стакана", "%", 0, 1000, False, "биржу с большим разрывом бид/аск не брать, 0 — выкл"),
    "spm": ("s", "spread_percent_gate_to_htx", "Порог Gate→HTX", "%", 0, 100, False, "0 — как общий"),
    "feeh": ("s", "fee_htx_pct", "Комиссия HTX", "%", 0, 5, False, "торговая"),
    "feeg": ("s", "fee_gate_pct", "Комиссия Gate", "%", 0, 5, False, "торговая"),
    "ca": ("s", "check_contracts", "Сверка контрактов", None, None, None, None, "отсекать разные монеты с одним именем"),
    "int": ("s", "check_interval", "Проверка рынка", " сек", 2, 600, True, "как часто сканер смотрит цены"),

    "depth": ("a", "book_depth", "Смотреть стакан Gate", None, None, None, None, "покупать не больше, чем там сейчас купят"),
    "forcemin": ("a", "force_note_min_pct", "Предложить ⚡ от", "%", 0, 100, False, "если бот сам не купил, но спред есть"),
    "poll": ("a", "poll_sec", "Проверка монет", " сек", 0.5, 60, False, "как часто смотреть спред своих монет"),
    "bingx": ("a", "bx_on", "Покупка на BingX", None, None, None, None, "брать сигналы BingX → Gate и Bybit вместе со всем рынком"),

    "batch": ("a", "batch_usd", "Партия от", "$", 1, 1e5, False, "во время покупки выводить с такой суммы"),
    "fastwd": ("a", "amb_wd_share", "Комиссия до", "%", 0.1, 100, False, "какую часть прибыли может съесть вывод; больше — коплю"),
    "fastwdtrx": ("a", "wd_share_trx", "Комиссия Tron до", "%", 0.1, 100, False, "то же для сети Tron"),
    "check": ("a", "check_sec", "Проверка вывода", " сек", 10, 3600, True, "через сколько смотреть, ушли ли монеты"),

    "accum": ("a", "accum_from", "Копить от", "%", 0, 100, False, "где вывод дорогой: покупать, если сразу набирается столько от суммы, выгодной для вывода; 0 — любую"),
    "htxsell": ("a", "carry_htx_sell", "Продавать на HTX", None, None, None, None, "монеты, которые рано выводить, — по цене Gate"),
    "step": ("a", "step_pct", "Шаг снижения", "%", 0.01, 50, False, "на столько опускать цену, если не покупают"),
    "interval": ("a", "step_sec", "Раз в", " сек", 1, 86400, True, "как часто опускать цену"),
    "floor": ("a", "floor_pct", "Убыток не больше", "%", 0, 50, False, "ниже безубытка минус столько не продавать"),

    "spike": ("a", "spike_pct", "Рывок от", "%", 0, 100, False, "рост на Gate за минуту; после него 30 мин. нужен спред больше, 0 — выкл"),
    "rise": ("a", "rise_share", "Рост за час", "%", 0, 100, False, "быстрые сети, рост от 5%: чистый спред нужен от этой доли роста — при 30% и росте 20% это 6%; 0 — выкл"),
    "rise4": ("a", "rise4_share", "Рост за 4 часа", "%", 0, 100, False, "быстрые сети, рост от 10%: при 25% и росте 20% нужно 5%; 0 — выкл"),
    "riseslow": ("a", "riseslow_share", "Рост за час, медленные", "%", 0, 100, False, "Waves, Tron, Mina: монеты едут 1–2 часа; при 50% и росте 20% нужно 10%; 0 — выкл"),
    "rise4slow": ("a", "rise4slow_share", "Рост за 4 часа, медленные", "%", 0, 100, False, "Waves, Tron, Mina: при 30% и росте 20% нужно 6%; 0 — выкл"),
    "rise8": ("a", "rise8_share", "Рост за 8 часов", "%", 0, 100, False, "быстрые сети, рост от 15%: при 15% и росте 20% нужно 3%; 0 — выкл"),
    "rise24": ("a", "rise24_share", "Рост за сутки", "%", 0, 100, False, "быстрые сети, рост от 20%: при 5% и росте 40% нужно 2%; 0 — выкл"),
    "rise8slow": ("a", "rise8slow_share", "Рост за 8 часов, медленные", "%", 0, 100, False, "Waves, Tron, Mina: при 20% и росте 20% нужно 4%; 0 — выкл"),
    "rise24slow": ("a", "rise24slow_share", "Рост за сутки, медленные", "%", 0, 100, False, "Waves, Tron, Mina: при 10% и росте 40% нужно 4%; 0 — выкл"),
    "rise48": ("a", "rise48_share", "Рост за 2 дня", "%", 0, 100, False, "быстрые сети, рост от 30%; требует не больше 3%; 0 — выкл"),
    "rise72": ("a", "rise72_share", "Рост за 3 дня", "%", 0, 100, False, "быстрые сети, рост от 30%; требует не больше 3%; 0 — выкл"),
    "rise96": ("a", "rise96_share", "Рост за 4 дня", "%", 0, 100, False, "быстрые сети, рост от 30%; требует не больше 3%; 0 — выкл"),
    "rise120": ("a", "rise120_share", "Рост за 5 дней", "%", 0, 100, False, "быстрые сети, рост от 50%; требует не больше 3%; 0 — выкл"),
    "rise144": ("a", "rise144_share", "Рост за 6 дней", "%", 0, 100, False, "быстрые сети, рост от 50%; требует не больше 3%; 0 — выкл"),
    "rise168": ("a", "rise168_share", "Рост за неделю", "%", 0, 100, False, "быстрые сети, рост от 50%; требует не больше 3%; 0 — выкл"),
    "rise48slow": ("a", "rise48slow_share", "Рост за 2 дня, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 30%; требует не больше 5%; 0 — выкл"),
    "rise72slow": ("a", "rise72slow_share", "Рост за 3 дня, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 30%; требует не больше 5%; 0 — выкл"),
    "rise96slow": ("a", "rise96slow_share", "Рост за 4 дня, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 30%; требует не больше 5%; 0 — выкл"),
    "rise120slow": ("a", "rise120slow_share", "Рост за 5 дней, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 50%; требует не больше 5%; 0 — выкл"),
    "rise144slow": ("a", "rise144slow_share", "Рост за 6 дней, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 50%; требует не больше 5%; 0 — выкл"),
    "rise168slow": ("a", "rise168slow_share", "Рост за неделю, медленные", "%", 0, 100, False, "Waves, Tron, Mina, рост от 50%; требует не больше 5%; 0 — выкл"),
    "range": ("a", "range_share", "Доля размаха за час", "%", 0, 100, False, "чем сильнее цена скакала за час, тем больше нужен спред: при 20% и размахе 20% — от 3.5% чистыми; 0 — выкл"),
    "median": ("a", "auto_median_share", "Рынок дешевле Gate до", "%", 0, 100, False, "часть спреда; больше — дорого только на Gate, не беру"),
    "mexc": ("a", "mexc_check", "Сверка с MEXC", None, None, None, None, "спред должен быть и до MEXC"),

    "ambush": ("a", "ambush_on", "Заявки 🎣", None, None, None, None, "стоять первым покупателем на HTX, где сразу не купить"),
    "small": ("a", "amb_small_usd", "Маленькая заявка", "$", 1, 1e5, False, "по монетам с пустым стаканом"),
    "smallmax": ("a", "amb_small_max", "Маленьких не больше", " шт.", 0, 100, True, "одновременно"),
    "liveusd": ("a", "amb_live_usd", "Большая заявка до", "$", 1, 1e5, False, "по монетам с живым стаканом"),
    "livemax": ("a", "amb_live_max", "Больших не больше", " шт.", 0, 100, True, "одновременно"),
    "livegap": ("a", "live_gap_pct", "Живой стакан до", "%", 0.1, 1000, False, "разрыв бид/аск; больше — считается пустым"),

    "autopct": ("a", "auto_net_pct", "Чистый спред от", "%", 0.01, 100, False, "для монет всего рынка"),
    "auto": ("a", "auto_on", "Весь рынок", None, None, None, None, "сам брать халяль-монеты из сигналов"),
    "spam": ("a", "spam_sec", "Спам при аварии", " сек", 0.5, 600, False, "как часто повторять тревогу"),
}

GROUPS = {
    "buy": ("🟢 Покупка", ("depth", "accum", "forcemin", "poll", "bingx")),
    "out": ("📤 Вывод с HTX", ("batch", "fastwd", "fastwdtrx", "check")),
    "sell": ("💰 Продажа", ("htxsell", "step", "interval", "floor")),
    "guard": ("🛡 Защита от пампов", ("spike", "rise", "rise4", "rise8", "rise24", "riseslow", "rise4slow", "rise8slow", "rise24slow", "range", "median", "mexc")),
    "days": ("📅 Пампы за 2–7 дней", ("rise48", "rise72", "rise96", "rise120", "rise144", "rise168",
                                "rise48slow", "rise72slow", "rise96slow", "rise120slow", "rise144slow", "rise168slow")),
    "amb": ("🎣 Заявки на HTX", ("ambush", "small", "smallmax", "liveusd", "livemax", "livegap")),
}
SIG = ("sp", "v", "cd", "mt", "mp", "ss", "dir", "tr")
SIG_MORE = ("spmax", "gap", "spm", "feeh", "feeg", "ca", "int")


def _store(k):
    return S.settings if P[k][0] == "s" else A.arb


def _value(k):
    v = _store(k).get(P[k][1])
    return P[k][1] in ("bx_on", "carry_htx_sell", "book_depth") if v is None else v  # эти три включены, пока не выключишь


def _shown(k):
    unit, v = P[k][3], _value(k)
    if unit is None:
        return "✅" if v else "⏸"
    n = f"{float(v or 0):,.10g}"
    return f"{n}{unit}"


async def _put(k, v):
    _store(k)[P[k][1]] = v
    if k in ("spike", "range") or k.startswith("rise"):
        A._spike.clear()
    if P[k][0] == "s":
        S.schedule_save()
    else:
        await A.save()


def _group_of(k):
    """Экран, где живёт настройка."""
    return ("sig" if k in SIG else "sigmore" if k in SIG_MORE else "auto" if k in ("auto", "autopct") else
            "extra" if k == "spam" else next((f"set:{g}" for g, (_, ks) in GROUPS.items() if k in ks), "set"))


def _lines(keys):
    return "\n".join(f"• <b>{P[k][2]}: {_shown(k)}</b> — {P[k][7]}" for k in keys)


def _buttons(keys):
    return _pairs([_b(f"{P[k][2]}: {_shown(k)}", f"p:tog:{k}" if P[k][3] is None else f"p:ask:{k}") for k in keys])


# ---------- экраны: каждый возвращает (текст, кнопки) ----------

def _spreads():
    """Последние спреды монет списка из проверок движка (без запросов к биржам)."""
    out = []
    for c, b in A._books.items():
        if c in A.arb["coins"] and b["hasks"] and b["gbids"] and time.time() - b["t"] < 120:
            out.append(((b["gbids"][0][0] / b["hasks"][0][0] - 1) * 100, c))
    return sorted(out, reverse=True)


async def scr_home(arg=""):
    m = mode()
    lines = [f"🤖 <b>Автоарбитраж</b>: {'🛑 остановлено всё, и текущие сделки. Продолжить: /arb_on' if A.halted() else MODES[m]}"]
    if A._store_warning():
        lines.append(A._store_warning())

    async def usdt(name, coro):
        try:
            return f"{name} {fmt(await asyncio.wait_for(coro, 6))}$"
        except Exception:
            return f"{name} — нет ответа"

    async def htx():
        free, frozen = await A.htx_balance("usdt")
        return free + frozen
    money = await asyncio.gather(usdt("HTX", htx()), usdt("Gate", A.gate_free("USDT")))
    lines.append("💸 USDT: " + " · ".join(money))
    if A.deals:
        lines.append("\n<b>Сделки сейчас</b>")
        lines += [f"• <b>{c}</b>: {A.deal_stage(d)}, куплено на {float(A._dd(d, 'bought_cost') or A._dd(d, 'cost')):.2f}$" for c, d in A.deals.items()]
    carry = {c: v for c, v in A.arb.get("carry", {}).items() if D(v["cost"]) >= 1}
    if carry:
        lines.append("\n<b>Копится на HTX</b>")
        lines += [f"• <b>{c}</b>: на {float(D(v['cost'])):.2f}$" + (f", продаю там по {fmt(D(A._csell()[c]['price']))}" if c in A._csell() else "")
                  for c, v in carry.items()]
    amb = A._amb_orders()
    if amb:
        lines.append(f"\n🎣 Заявок на HTX: {len(amb)} (~{float(A.amb_locked_total()):.0f}$)")
    top = _spreads()[:5]
    if top:
        lines.append("\n<b>Ближе всего к покупке</b>")
        lines += [f"• <b>{c}</b>: спред {float(sp):+.2f}%, покупаю от {A.arb['coins'][c]['pct']:g}%" for sp, c in top]
    off = sorted({*(A.arb.get("stopped") or {}), *(c for c, u in A.arb.get("paused", {}).items() if u > time.time())})
    if off:
        lines.append(f"\n🛑 Не покупаю: {', '.join(off)}")
    if A.rescues:
        lines.append(f"\n⚠️ Аварийно продаю на HTX: {', '.join(r.get('sell_coin') or r['coin'] for r in A.rescues)}")
    spam = [a for a in A.alarms.values() if not a["acked"]]
    return "\n".join(lines), _kb(
        [_b("🔕 Остановить спам", "arb_stop_spam")] if spam else [],
        [_b("▶️ Продолжить всё", "p:mode:on") if A.halted() else _b("🛑 Остановить всё", "p:halt")],
        [_b(("✅ " if m == k else "") + t, f"p:mode:{k}") for k, t in (("on", "💸 Торговать"), ("test", "🧪 Тест"), ("off", "⏸ Выкл"))],
        [_b("🪙 Монеты", "p:coins"), _b("🌐 Сети", "p:nets")],
        [_b("💸 Деньги", "p:money"), _b("📡 Сигналы", "p:sig")],
        [_b("📈 Прибыль", "p:stats"), _b("⚙️ Настройки", "p:set"), _b("📖 Справка", "help:menu")],
        [_b("🔄 Обновить", "p:home"), _b("📋 Подробно", "p:full")])


PAGE = 30


@A.by_deal
async def _deal_bid(d):
    return (await A.gate_depth(A.gsym(d["coin"])))[0][0][0]


async def _held():
    """Купленное и ещё не проданное: [(монета, где, шт., закупка $, уже выручено $, цена закупки, цена покупателя сейчас или None)]."""
    rows = []
    for c, d in A.deals.items():
        q = A._dd(d, "unw_qty") + sum((D(b["amount"]) for b in d["batches"]), D(0)) - A._dd(d, "sold_qty")
        cost = A._dd(d, "unw_cost") + sum((D(b["cost"]) for b in d["batches"]), D(0))
        if q > 0 and cost >= 1:
            rows.append((c, A.deal_stage(d), q, cost, A._dd(d, "proceeds"), cost / (q + A._dd(d, "sold_qty")), _deal_bid(d)))
    for c, v in A.arb.get("carry", {}).items():
        if D(v["cost"]) >= 1:
            rows.append((c, "копится на HTX" + (", продаю там" if c in A._csell() else ""), D(v["qty"]), D(v["cost"]), D(0), D(v["cost"]) / D(v["qty"]), A._venue_bid(c)))
    for r in A.rescues:
        q = D(r.get("qty") or 0) - D(r.get("sold") or 0)
        if q > 0:
            c = r.get("sell_coin") or r["coin"]
            rows.append((c, "⚠️ аварийно продаю на HTX", q, q * D(r.get("breakeven") or 0), D(0), D(r.get("breakeven") or 0), A._venue_bid(c)))

    async def price(coro):
        try:
            return await asyncio.wait_for(coro, 6)
        except Exception:
            return None
    bids = await asyncio.gather(*[price(r[6]) for r in rows])
    return [r[:6] + (b,) for r, b in zip(rows, bids)]


async def held_text():
    """«Висят сейчас»: по каждой монете — закупка, цена сейчас и сколько выйдет, если продать по ней."""
    rows, lines, total, whole = await _held(), [], D(0), True
    for c, where, q, cost, got, buy, bid in rows:
        if bid is None:
            whole = False
            lines.append(f"• <b>{c}</b> на {float(cost):.2f}$: цену сейчас не узнал · {where}")
            continue
        pnl = q * bid * (1 - A.HTX_TRADE_FEE) + got - cost
        total += pnl
        lines.append(f"{'🟢' if pnl >= 0 else '🔴'} <b>{c}</b>: <b>{A._signed(pnl)}</b> ({float(pnl / cost * 100) if cost else 0:+.1f}%) · куплено на {float(cost):.2f}$\n"
                     f"    {A.fmt(buy)} → сейчас {A.fmt(bid)} · {where}")
    if not rows:
        return "📌 <b>Висят сейчас</b>: ничего, всё продано"
    return "📌 <b>Висят сейчас</b>\n" + "\n".join(lines) + (
        f"\nВсего: <b>{A._signed(total)}</b>" + ("" if whole else " (без тех, где не узнал цену)") if len(rows) > 1 else "")


async def scr_coins(arg=""):
    coins = sorted(A.arb["coins"])
    page = min(int(arg) if arg.isdigit() else 0, max(0, (len(coins) - 1) // PAGE))
    sp = {c: x for x, c in _spreads()}
    show = coins[page * PAGE:(page + 1) * PAGE]

    def mark(c):
        return "🔄" if c in A.deals else "🛑" if A.coin_paused(c) else "📦" if c in A.arb.get("carry", {}) else "🌍" if A.arb["coins"][c].get("auto") else ""
    nav = [_b("◀️", f"p:coins:{page - 1}")] if page else []
    if (page + 1) * PAGE < len(coins):
        nav.append(_b("▶️", f"p:coins:{page + 1}"))
    text = (f"🪙 <b>Монеты: {len(coins)}</b>\nНажми на монету или просто напиши её название. Число — от какого спреда покупаю.\n"
            "🔄 идёт сделка · 🛑 не покупаю · 📦 копится на HTX · 🌍 взята с рынка")
    text += "\n\n" + await held_text()
    if sp:
        text += "\n\nСпред сейчас: " + ", ".join(f"{c} {float(x):+.1f}%" for x, c in _spreads()[:8])
    return text, _kb(*_pairs([_b(f"{mark(c)}{c} {A.arb['coins'][c]['pct']:g}%", f"p:coin:{c}") for c in show], 3), nav,
                     [_b("➕ Добавить монету", "p:ask:newcoin"), _b("✏️ Процент всем", "p:ask:allpct")],
                     [_b(f"🌍 Весь рынок: {_shown('auto')}", "p:auto"), HOME])


def _coin(raw):
    c = re.sub(r"[^A-Z0-9]", "", str(raw).upper())
    return c[:-4] if c.endswith("USDT") and len(c) > 4 else c


def _muted(coin):
    return S.muted_until.get(f"{coin}USDT", 0) > time.time()


@A.by_coin
async def _coin_books(coin, cfg):
    return await asyncio.wait_for(asyncio.gather(A.gate_depth(A.gsym(coin)), A.htx_depth(A.hsym(coin, cfg))), 6)


async def scr_coin(arg=""):
    coin = _coin(arg)
    cfg, d = A.arb["coins"].get(coin), A.deals.get(coin)
    auto = A.venue_auto(coin)
    pair, venue = f"{coin}USDT", A.venue_title(A.venue_set(coin))
    c = A.arb.get("carry", {}).get(coin)
    rows, lines, htx_bids = [], [], None
    if cfg:
        lines.append(f"🪙 <b>{coin}</b> · " + (f"🛑 <b>не покупаю</b> (было от {cfg['pct']:g}%)" if A.coin_paused(coin) else f"покупаю от <b>{cfg['pct']:g}%</b>")
                     + f" · сеть {A.NET_TITLES.get(cfg['net'], cfg['net'])} · продаю на {' / '.join(['Gate'] + [A.venue_title(v) for v in A.AUTO_VENUES if A.venue_key(v)]) + ', где выгоднее' if auto else venue}")
        others = [v for v in A.AUTO_VENUES if A.venue_key(v)]
        if others and cfg.get("net"):
            async def secs(v):
                try:
                    return await asyncio.wait_for(A.dep_secs(v, coin, cfg["net"]), 5)
                except Exception:
                    return None
            ts = await asyncio.gather(*[secs(v) for v in ["gate"] + others])
            if any(ts):
                lines.append("⏱ Депозит: " + " · ".join(f"{A.venue_title(v)} {A._dur(t) if t else '— не знаю' if v == 'gate' else '— нет или не знаю'}"
                                                        for v, t in zip(["gate"] + others, ts)))
        if cfg.get("auto"):
            lines.append("🌍 Взята с рынка: без сигналов уберётся сама.")
        if cfg.get("htx_symbol"):
            try:
                (gb, _), (hb, ha) = await _coin_books(coin, cfg)
                htx_bids = hb
                sp = (gb[0][0] / ha[0][0] - 1) * 100
                lines.append(f"Спред сейчас: <b>{float(sp):+.2f}%</b> (HTX {fmt(ha[0][0])} → {venue} {fmt(gb[0][0])})")
            except Exception as e:
                lines.append(f"Спред сейчас: не узнал ({html.escape((str(e) or type(e).__name__)[:80])})")
        if cfg.get("force_until", 0) > time.time() and not A.coin_paused(coin):
            lines.append(f"⚡ Ещё {int((cfg['force_until'] - time.time()) // 60) + 1} мин. покупаю от {cfg['force_pct']:g}%")
    else:
        lines.append(f"🪙 <b>{coin}</b> — в автоарбитраже её нет.")
    if d:
        lines.append(f"🔄 Сделка: {A.deal_stage(d)}, куплено на {float(A._dd(d, 'bought_cost') or A._dd(d, 'cost')):.2f}$")
    if c and D(c["cost"]) >= 1:
        lines.append(f"📦 Копится на HTX: {fmt(D(c['qty']))} шт., куплено на {float(D(c['cost'])):.2f}$"
                     + (f"; продаю там {'в ноль ' if A._csell_zero(coin) else ''}по {fmt(D(A._csell()[coin]['price']))}" if coin in A._csell() else ""))
    stray = None
    if cfg and not d and not c:
        try:
            stray = await asyncio.wait_for(A.stray_coins(coin), 5)
            price = stray and (stray[1] or (A._books.get(coin) or {}).get("gbids", [[0]])[0][0] or D(0))
            if not stray or stray[0] * price < 1:
                stray = None
        except Exception:
            stray = None
    if stray:
        lines.append(f"⚠️ На HTX лежит {fmt(stray[0])} шт. (~{float(stray[0] * price):.2f}$), бот их сейчас не ведёт")
    o = A._amb_orders().get(coin)
    if o:
        lines.append(f"🎣 Заявка на HTX: {fmt(D(o['qty']))} шт. по {fmt(D(o['price']))}")
    stopped = A.coin_paused(coin)
    if stopped:
        lines.append("🛑 Не покупаю. Включить обратно — «▶️ Снова покупать» или ⚡.")
    elif cfg and not d:
        w = A.why_not.get(coin)
        if w and time.time() - w[0] < 1800:
            lines.append(f"Почему не купил ({A._ago(w[0])} назад): {html.escape(w[1][:250])}")
    if pair in S.blacklist:
        lines.append("🚫 В чёрном списке: сигналов по ней нет.")
    if _muted(coin):
        lines.append(f"🔕 Сигналы заглушены ещё {int((S.muted_until[pair] - time.time()) // 60) + 1} мин.")
    if cfg:
        fees = S.settings["fee_htx_pct"] + S.settings["fee_gate_pct"]
        rows += [[_b("⚡ Купить сейчас", f"arbgox:{coin}:{cfg['net']}:{fees:g}"), _b("✏️ Процент", f"p:ask:pct:{coin}")]]
    else:
        rows += [[_b("➕ В автоарбитраж", f"p:ask:addpct:{coin}")]]
    if cfg or d or c or stopped:
        rows += [[_b("▶️ Снова покупать", f"p:do:resume:{coin}") if stopped else _b("🛑 Не покупать", f"p:do:stop:{coin}")]
                 + ([_b(f"🏦 Продажа: {'Авто' if auto else venue}", f"p:do:venue:{coin}")] if cfg else [])]
    if stray:
        rows += [[_b("🚚 Вывести их с HTX и продать", f"arbfix:{coin}")]]
    if c and not d and cfg:
        rows += [[_b("🚚 Вывести накопленное и продать", f"p:sure:carry:{coin}")]]
        if D(c["cost"]) >= 1:
            now = A.carry_now(coin, htx_bids) if htx_bids else None
            rows += [[_b("🏷 По цене Gate", f"p:do:gateprice:{coin}") if A._csell_zero(coin) else _b("0️⃣ Продать в ноль", f"p:do:zero:{coin}"),
                      _b("💵 По текущей" + (": купят часть" if now and now[3] > D(c["qty"]) * D("0.05") else f": {A._signed(now[1])}" if now else ""), f"p:now:{coin}")]]
    rows += [[_b("🔊 Вернуть сигналы", f"p:do:unmute:{coin}") if _muted(coin) else _b("🔕 Заглушить на час", f"p:do:mute:{coin}"),
              _b("✅ Убрать из ЧС", f"p:do:bl:{coin}") if pair in S.blacklist else _b("🚫 В чёрный список", f"p:do:bl:{coin}")],
             [_b("🔎 Сети", f"p:do:nets:{coin}"), _b("🕌 Халяль", f"p:do:halal:{coin}")]
             + ([_b("🔏 Контракт", f"p:sure:confirm:{coin}")] if cfg else [])]
    if d:
        rows += [[_b("🧹 Забыть сделку", f"p:sure:reset:{coin}")]]
    rows += [([_b("🗑 Убрать", f"p:sure:del:{coin}")] if cfg else []) + [_b("🔄", f"p:coin:{coin}"), _b("⬅️ Монеты", "p:coins")]]
    return "\n".join(lines), _kb(*rows)


async def scr_auto(arg=""):
    autos = sorted(c for c, cfg in A.arb["coins"].items() if cfg.get("auto"))
    ready = bool(A.ctx.halal and A.ctx.halal.ready)
    return ("🌍 <b>Весь рынок</b>\nБот сам берёт монету из сигнала HTX→Gate, если она халяль, контракты совпали и рынок "
            f"подтверждает цену. Нет сигналов {A.AUTO_TTL // 60} мин. — убирает её.\n\n" + _lines(("auto", "autopct"))
            + f"\n\nСейчас в работе: {', '.join(autos) or 'нет'}"
            + ("" if ready else "\n⚠️ Юзербот не подключён — монеты брать не будет")
            + ("" if float(S.settings["spread_percent"]) <= float(_value("autopct")) else
               f"\n⚠️ Порог сигнала ({_shown('sp')}) выше — нужные монеты сюда не дойдут")), _kb(
        *_buttons(("auto", "autopct")), [_b("⬅️ Монеты", "p:coins"), HOME])


async def scr_money(arg=""):
    text = A._money_text().split("\n\nИзменить:")[0]
    if A.exchanges.BYBIT["key"]:
        text += f"\n\nВ адресной книге Bybit должен быть адрес промежуточного кошелька для Arbitrum One:\n{A._relay_addr_text()}"
        text += f"\nи для Aptos (на нём нужно 0.1 APT на газ):\n{A._relay_apt_text()}"
    gate, by = bool(A.arb.get("gate_sweep")), bool(A.arb.get("by_sweep", True))
    return text, _kb(
        [_b(f"Gate: от {A.arb.get('gate_sweep_min', 700):g}$", "p:ask:m_gate"), _b("Gate: " + ("✅" if gate else "⏸"), "p:do:mgate")],
        [_b(f"Bybit: от {A.arb.get('by_sweep_min', 10):g}$", "p:ask:m_bybit"), _b("Bybit: " + ("✅" if by else "⏸"), "p:do:mbybit")],
        [_b(f"BingX: от {A.arb.get('bx_sweep_min', 600):g}$", "p:ask:m_bingx"), _b("BingX: " + ("✅" if A.arb.get("bx_sweep", True) else "⏸"), "p:do:mbingx")],
        [_b(f"Bybit через Arbitrum: от {float(A.arb.get('by_arb_min', 300) or 0):g}$", "p:ask:m_byarb")],
        [_b(f"Держать на HTX: {float(A.arb.get('topup_usd') or 0):g}$", "p:ask:m_htx")],
        [_b(f"Держать на BingX: {float(A.arb.get('bx_keep') or 0):g}$", "p:ask:m_bxkeep")],
        [_b("🔑 Ключи бирж", "p:do:keys"), _b("👛 Кошельки", "p:do:wallet")],
        [_b("🖥 Сервер", "p:do:server"), _b("🔄", "p:money"), HOME])


async def scr_sig(arg=""):
    return (f"📡 <b>Сигналы</b>\n{_lines(SIG)}\n\n🕌 Халяль: <b>{S.halal_mode()}</b> · 🚫 в чёрном списке: <b>{len(S.blacklist)}</b>"), _kb(
        *_buttons(SIG), [_b("🏦 Биржи", "p:do:ex"), _b(f"🚫 Чёрный список ({len(S.blacklist)})", "p:bl")],
        [_b("🕌 Халяль", "p:halal"), _b("⚙️ Ещё", "p:sigmore")], [HOME])


async def scr_sigmore(arg=""):
    ch = S.settings.get("channel_id")
    return (f"📡 <b>Сигналы: дополнительно</b>\n{_lines(SIG_MORE)}\n• <b>Канал: {html.escape(str(ch or 'нет'))}</b> — куда дублировать сигналы"), _kb(
        *_buttons(SIG_MORE), [_b("📢 Канал", "p:ask:channel")] + ([_b("📢 Отключить канал", "p:do:nochannel")] if ch else []),
        [_b("🔧 Почему нет сигналов", "p:do:debug"), _b("📊 Состояние", "p:do:status")], [_b("⬅️ Сигналы", "p:sig"), HOME])


async def scr_bl(arg=""):
    coins = sorted(p[:-4] for p in S.blacklist)
    page = min(int(arg) if arg.isdigit() else 0, max(0, (len(coins) - 1) // 60))
    show = coins[page * 60:(page + 1) * 60]
    nav = ([_b("◀️", f"p:bl:{page - 1}")] if page else []) + ([_b("▶️", f"p:bl:{page + 1}")] if (page + 1) * 60 < len(coins) else [])
    return (f"🚫 <b>Чёрный список: {len(coins)}</b>\n" + ("Нажми на монету, чтобы открыть её и убрать отсюда. Добавить — напиши название монеты."
                                                       if coins else "Пусто. Добавить — напиши название монеты.")), _kb(
        *_pairs([_b(c, f"p:coin:{c}") for c in show], 5), nav, [_b("⬅️ Сигналы", "p:sig"), HOME])


async def scr_halal(arg=""):
    on, only = S.settings["halal_check"], S.settings["halal_only"]
    cur = "off" if not on else "only" if only else "all"
    names = (("only", "Только подтверждённый халяль"), ("all", "Харам — в ЧС, остальное с пометкой"), ("off", "Не проверять"))
    return (f"🕌 <b>Халяль-проверка</b>: {S.halal_mode()}\nПеред сигналом бот спрашивает @CryptoGulfHalal_Bot.\n"
            f"Юзербот: {html.escape(S.ub.describe())}\nПроверить монету — напиши её название и нажми «🕌 Халяль»."), _kb(
        *[[_b(("✅ " if k == cur else "") + t, f"p:hal:{k}")] for k, t in names], [_b("⬅️ Сигналы", "p:sig"), HOME])


async def scr_set(arg=""):
    if arg in GROUPS:
        title, keys = GROUPS[arg]
        text = f"<b>{title}</b>\n{_lines(keys)}"
        if arg == "amb":
            text += f"\n\nСейчас стоит: {', '.join(A._amb_orders()) or 'ничего'}"
        return text, _kb(*_buttons(keys), [_b("⬅️ Настройки", "p:set"), HOME])
    return "⚙️ <b>Настройки автоарбитража</b>\nВыбери, что поменять.", _kb(
        *_pairs([_b(t, f"p:set:{g}") for g, (t, _) in GROUPS.items()] + [_b("🔧 Дополнительно", "p:extra")]),
        [_b("📡 Сигналы", "p:sig"), _b("💸 Деньги", "p:money")], [HOME])


async def scr_extra(arg=""):
    return "🔧 <b>Дополнительно</b>\n" + _lines(("spam",)), _kb(
        *_buttons(("spam",)), [_b("🌐 Сети", "p:nets"), _b("🔑 Ключи бирж", "p:do:keys")],
        [_b("🔧 Воронка сканера", "p:do:debug"), _b("📊 Состояние", "p:do:status")], [_b("⬅️ Настройки", "p:set"), HOME])


async def scr_stats(arg=""):
    now, hist = time.time(), A.arb.get("history") or []
    lines = ["📈 <b>Прибыль</b> (итоги сделок бота)"]
    for name, sec in (("Сутки", 86400), ("Неделя", 7 * 86400), ("Месяц", 30 * 86400)):
        x = [h for h in hist if now - h["t"] <= sec]
        pnl = sum((D(h["proceeds"]) - D(h["cost"]) - D(h.get("gas") or 0) for h in x), D(0))
        lines.append(f"• {name}: <b>{float(pnl):+.2f}$</b>, сделок {len(x)}")
    by = {}
    for h in hist:
        if now - h["t"] <= 7 * 86400:
            by[h["coin"]] = by.get(h["coin"], D(0)) + D(h["proceeds"]) - D(h["cost"]) - D(h.get("gas") or 0)
    if by:
        lines.append("За неделю: " + ", ".join(f"{c} {float(p):+.1f}$" for c, p in sorted(by.items(), key=lambda i: -abs(i[1]))[:8]))
    lines.append("\nПолный отчёт — по истории бирж вместе с твоими ручными сделками. Обновляется сам раз в час.")
    return "\n".join(lines), _kb([_b("📅 По дням", "p:days"), _b("🧾 Полный отчёт", "p:do:fullstats")],
                                 [_b("📦 Данные за 7 дней", "p:do:data7"), _b("📦 За 20 дней", "p:do:data20")], [HOME])


# ---------- сети ----------

# Здесь ходит только своя монета сети, и комиссия берётся из неё самой: отдельный газ не нужен.
SELF_PAID = {"waves", "egld", "xec", "ultima", "atom", "band", "verona", "iost", "akt", "telos", "mina"}
GAS_MIN = {"sol": 2_100_000, "sui": 10_000_000}
DECIMALS = {"sui": 9, "sol": 9, "trx": 6}
_gas_seen = {}  # сеть → (когда, хватает ли (None — не узнали), сколько)


async def _gas(net):
    """(хватает ли газа на пересылку, сколько его) — None, если нода не ответила. Кэш 60 сек."""
    hit = _gas_seen.get(net)
    if hit and time.time() - hit[0] < 60:
        return hit[1], hit[2]

    async def ask_node():
        bal = await A.wallet_balance(net, None)
        if net == "trx":
            need = A.TRON_MIN_TRX
        elif net in GAS_MIN:
            need = GAS_MIN[net]
        else:
            need = int(await A.rpc(net, "eth_gasPrice", []), 16) * A.EVM_TOKEN_GAS
        return bal >= max(need, 1), D(bal) / D(10) ** DECIMALS.get(net, 18)
    try:
        ok, have = await asyncio.wait_for(ask_node(), 7)
    except Exception:
        return None, None
    _gas_seen[net] = (time.time(), ok, have)
    return ok, have


def _net_coins(net):
    return sorted(c for c, cfg in A.arb["coins"].items() if cfg.get("net") == net)


async def _net_line(net):
    """(значок, строка о газе)"""
    if net == "telos" and not (A.arb.get("telos") or {}).get("acct"):
        return "⛔", "нужен аккаунт Telos: /arb_telos ИМЯ"
    if net == "iost" and not A.IOST["name"]:
        return "⛔", "нужен аккаунт IOST: /arb_key iost ИМЯ КЛЮЧ"
    if net in SELF_PAID:
        return "✅", "газ не нужен, комиссия берётся из самой монеты"
    ok, have = await _gas(net)
    coin = A.NATIVE_COIN[net]
    if ok is None:
        return "❔", "нода не ответила, сколько газа — не знаю"
    if not ok and net not in A.BUILTIN_NETS and coin in A.NET_ALIASES[net] and all(c == coin for c in _net_coins(net)):
        return "✅", f"для {coin} газ не нужен, для других монет этой сети понадобится {coin}"
    return ("✅", f"газ есть: {fmt(have)} {coin}") if ok else ("⛔", f"нет {coin} на газ")


async def scr_nets(arg=""):
    nets = sorted(A.NET_TITLES, key=lambda n: (not _net_coins(n), n in A.BUILTIN_NETS, A.NET_TITLES[n]))
    info = await asyncio.gather(*[_net_line(n) for n in nets])
    lines = ["🌐 <b>Сети</b>", "Через них бот пересылает монеты с HTX на Gate. Нажми на сеть: там адрес для пополнения и её монеты.", ""]
    for n, (mark, text) in zip(nets, info):
        coins = _net_coins(n)
        if coins or (mark != "✅" and n not in A.BUILTIN_NETS):
            lines.append(f"{mark} <b>{html.escape(A.NET_TITLES[n])}</b>: {html.escape(text)}" + (f" · {', '.join(coins[:8])}" if coins else " · монет нет"))
    return "\n".join(lines), _kb([_b("➕ Добавить сеть", "p:newnet")],
                                 *_pairs([_b(f"{m} {A.NET_TITLES[n]}", f"p:net:{n}") for n, (m, _) in zip(nets, info)]),
                                 [_b("🔄 Обновить", "p:nets"), HOME])


async def scr_net(arg=""):
    if arg not in A.NET_TITLES:
        return await scr_nets()
    title, own, coins = html.escape(A.NET_TITLES[arg]), arg in A.arb.get("networks", {}), _net_coins(arg)
    mark, text = await _net_line(arg)
    lines = [f"🌐 <b>{title}</b>", f"{mark} {html.escape(text)}"]
    try:
        addr = A.wallet_address(arg)
        if arg not in SELF_PAID:
            lines.append(f"\nПополнить газ: отправь {A.NATIVE_COIN[arg]} в сети <b>{title}</b> на адрес\n<code>{addr}</code>")
        else:
            lines.append(f"\nКошелёк бота: <code>{addr}</code>")
    except Exception as e:
        lines.append(f"\n⚠️ Кошелёк: {html.escape(str(e)[:150])}")
    lines.append(f"\nТвои монеты в ней: {', '.join(coins) or 'пока нет'}")
    drop = [_b("🗑 Убрать сеть", f"p:sure:netdel:{arg}")] if own and not coins and arg not in A.PRESET_NETS else []
    return "\n".join(lines), _kb([_b("➕ Монету в этой сети", f"p:netcoin:{arg}")], *_pairs([_b(c, f"p:coin:{c}") for c in coins[:30]], 4),
                                 drop, [_b("🔄 Обновить", f"p:net:{arg}"), _b("⬅️ Сети", "p:nets")])


async def ask_net(message, key, arg=""):
    """Вопрос прямо на этом же экране, с кнопкой «Отмена»."""
    for other in (A.pending_add, A.pending_go, S.menu_pending):
        other.pop(message.chat.id, None)
    pending[message.chat.id] = {"key": key, "arg": arg, "ts": time.time()}
    text = ("➕ <b>Новая сеть</b>\nНапиши её название, например <code>Manta</code> или <code>Linea</code>. Остальное найду сам: ноды, номер сети и "
            "монету для газа.\nПодходят сети, похожие на Ethereum." if key == "newnet" else
            f"➕ <b>Монета в сети {html.escape(A.NET_TITLES[arg])}</b>\nНапиши монету и процент, например <code>PEPE 1.5</code>")
    kb = _kb([_b("⬅️ Отмена", "p:nets" if key == "newnet" else f"p:net:{arg}")])
    try:
        await message.edit_text(text, parse_mode="HTML", reply_markup=kb)
    except Exception:
        await message.answer(text, parse_mode="HTML", reply_markup=kb)


def _have_net(chain):
    cid = chain.get("chainId")
    return next((n for n, x in A.arb.get("networks", {}).items() if x.get("chain_id") == cid and n in A.NET_TITLES),
                next((n for n, i in A.EVM_CHAIN_IDS.items() if i == cid and n in A.NET_TITLES), None))


async def add_net(message, query, chain_id=None):
    """Найти сеть по названию и добавить; подходит несколько — выбор кнопками."""
    name = A.parse_net(re.sub(r"[^A-Za-z0-9_]", "", query))
    if name:
        await show(message, "net", name, note="ℹ️ Эта сеть уже есть.\n\n")
        return
    try:
        chain, similar = await A.find_evm_chain(query if chain_id is None else None, chain_id)
    except Exception:
        await message.answer("❌ Список сетей сейчас не отвечает. Попробуй ещё раз через минуту.", reply_markup=_kb([_b("➕ Ещё раз", "p:newnet"), _b("⬅️ Сети", "p:nets")]))
        return
    if chain is None and similar:
        await message.answer(f"Под «{html.escape(query)}» подходит несколько сетей. Какая нужна?", reply_markup=_kb(
            *[[_b(f"{c.get('name')} · газ {(c.get('nativeCurrency') or {}).get('symbol')}"[:60], f"p:addnet:{c['chainId']}")] for c in similar[:8]],
            [_b("⬅️ Отмена", "p:nets")]))
        return
    if chain is None:
        await message.answer(f"❌ Не нашёл сеть «{html.escape(query)}» среди похожих на Ethereum. Проверь название: оно видно на бирже при выводе монеты.",
                             reply_markup=_kb([_b("➕ Другое название", "p:newnet"), _b("⬅️ Сети", "p:nets")]))
        return
    if _have_net(chain):
        await show(message, "net", _have_net(chain), note="ℹ️ Эта сеть уже есть.\n\n")
        return
    wait = await message.answer(f"⏳ Проверяю ноды сети {chain.get('name')}…")
    try:
        name, _, _ = await A.discover_network(query if chain_id is None else str(chain.get("name")))
    except A.ExchangeError as e:
        await message.answer(f"❌ {html.escape(str(e)[:400])}", reply_markup=_kb([_b("⬅️ Сети", "p:nets")]))
        return
    await show(wait, "net", name, edit=True, note="✅ Сеть добавлена.\n\n")


SCREENS = {"nets": scr_nets, "net": scr_net, "home": scr_home, "coins": scr_coins, "coin": scr_coin, "auto": scr_auto, "money": scr_money, "sig": scr_sig,
           "sigmore": scr_sigmore, "bl": scr_bl, "halal": scr_halal, "set": scr_set, "extra": scr_extra, "stats": scr_stats, "days": A.days_screen}


async def show(message, name, arg="", edit=False, note=""):
    text, kb = await SCREENS[name](arg)
    text = note + text
    if len(text) > 4000:
        text = A._chunks(text.split("\n"), 3900)[0] + "\n…"
    if edit:
        try:
            await message.edit_text(text, parse_mode="HTML", reply_markup=kb, disable_web_page_preview=True)
            return
        except Exception as e:
            if "not modified" in str(e):
                return
    await message.answer(text, parse_mode="HTML", reply_markup=kb, disable_web_page_preview=True)


# ---------- ввод значений ----------

ASKS = {
    "pct": "✏️ <b>{arg}</b>: от какого спреда покупать? Напиши число, например <code>1.5</code>",
    "addpct": "➕ <b>{arg}</b>: от какого спреда покупать? Напиши число, например <code>1.5</code>",
    "allpct": "✏️ От какого спреда покупать <b>все</b> монеты списка (кроме взятых с рынка)? Например <code>1.5</code>",
    "newcoin": "➕ Напиши монету и процент, например <code>PEPE 1.5</code>",
    "channel": "📢 Напиши канал, например <code>@mychannel</code> (бот должен быть там админом)",
    "m_gate": "💸 С какой суммы выводить USDT с Gate? Сейчас от {cur}$. Напиши число от 10",
    "m_bybit": "💸 С какой суммы выводить USDT с Bybit? Сейчас от {cur}$. Напиши число от 10",
    "m_bingx": "💸 С какой суммы выводить USDT с BingX? Сейчас от {cur}$. Напиши число от 10",
    "m_byarb": "💸 Если Aptos на Bybit закрыт, с какой суммы выводить через Arbitrum? Сейчас от {cur}$. Напиши число от 10, 0 — не выводить",
    "m_htx": "💸 Сколько USDT держать на HTX? Сейчас {cur}$. Напиши число, 0 — не пополнять",
    "m_bxkeep": "💸 Сколько USDT держать на BingX для покупок там? Сейчас {cur}$. Напиши число от 20, 0 — не держать",
}
_MONEY = {"m_gate": "gate_sweep_min", "m_bybit": "by_sweep_min", "m_bingx": "bx_sweep_min", "m_byarb": "by_arb_min", "m_htx": "topup_usd", "m_bxkeep": "bx_keep"}


async def ask(message, key, arg=""):
    chat = message.chat.id
    if key in P:
        _, _, title, unit, lo, hi, _, why = P[key]
        text = f"✏️ <b>{title}</b> ({why}). Сейчас <b>{_shown(key)}</b>. Напиши число от {lo:g} до {hi:g}"
    else:
        text = ASKS[key].format(arg=html.escape(arg), cur=f"{float(A.arb.get(_MONEY.get(key)) or 0):g}")
    for other in (A.pending_add, A.pending_go, S.menu_pending):
        other.pop(chat, None)  # ждём одно значение — последнее, о чём спросили
    pending[chat] = {"key": key, "arg": arg, "ts": time.time()}
    await message.answer(text, parse_mode="HTML", reply_markup=types.ForceReply(input_field_placeholder="напиши здесь"))


def _waiting(message):
    p = pending.get(message.chat.id)
    if not p:
        return None
    other = max([x["ts"] for x in (A.pending_add.get(message.chat.id), A.pending_go.get(message.chat.id)) if x], default=0)
    if time.time() - p["ts"] > ASK_SEC or other > p["ts"]:
        pending.pop(message.chat.id, None)
        return None
    return p


NUM = r"^\s*\d[\d\s]*(?:[.,]\d+)?\s*[%$]?\s*$"


def _num(text):
    return float(re.sub(r"[\s%$]", "", text).replace(",", "."))


@router.message(F.text, lambda m: (pending.get(m.chat.id) or {}).get("key") in ("newnet", "netcoin") and not m.text.startswith("/")
                and m.text not in S.MENU_KEYS)
async def on_net_text(message: types.Message):
    """Ответ на «Новая сеть» и «Монета в этой сети»."""
    p = _waiting(message)
    m = re.match(COIN_TEXT, message.text)
    if not p or (p["key"] == "newnet" and m and m.group(2)):  # «MANTA 1.4 manta» — это монета, а не сеть
        raise SkipHandler
    if not await A._guard(message):
        return
    if p["key"] == "newnet":
        q = message.text.strip()
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ._()-]{1,40}", q):
            await message.answer("❌ Напиши название сети латиницей, например Linea", reply_markup=_kb([_b("⬅️ Отмена", "p:nets")]))
            return
        pending.pop(message.chat.id, None)
        await add_net(message, q)
        return
    if not m or not m.group(2) or not 0 < float(m.group(2).replace(",", ".")) <= 100:
        await message.answer("❌ Напиши монету и процент, например PEPE 1.5", reply_markup=_kb([_b("⬅️ Отмена", f"p:net:{p['arg']}")]))
        return
    pending.pop(message.chat.id, None)
    await _run(A.cmd_add, message, f"{_coin(m.group(1))} {m.group(2).replace(',', '.')} {p['arg']}")


@router.message(Command("arb_net"))
async def cmd_nets(message: types.Message, command: CommandObject):
    a = (command.args or "").split()
    if not a:
        if await A._guard(message):
            await show(message, "nets")
        return
    # «/arb_net add manta 1.4 manta» — хотели добавить монету.
    if a[0].lower() == "add" and len(a) in (3, 4) and re.fullmatch(r"\d+(?:[.,]\d+)?%?", a[2]):
        await _run(A.cmd_add, message, " ".join([a[1], a[2].rstrip("%")] + a[3:]))
        return
    if a[0].lower() == "add" and len(a) >= 2 and not any(x.startswith("http") for x in a):
        if await A._guard(message):
            await add_net(message, " ".join(a[1:]))
        return
    raise SkipHandler


@router.message(F.text.regexp(NUM))
async def on_number(message: types.Message):
    p = _waiting(message)
    if not p or p["key"] in ("newcoin", "channel"):
        raise SkipHandler
    if not await A._guard(message):
        return
    key, arg, v = p["key"], p["arg"], _num(message.text)
    if key in P:
        _, _, title, _, lo, hi, whole, _ = P[key]
        if not lo <= v <= hi:
            await message.answer(f"❌ {title}: нужно число от {lo:g} до {hi:g}. Напиши ещё раз")
            return
        pending.pop(message.chat.id, None)
        await _put(key, int(v) if whole else v)
        name, _, a = _group_of(key).partition(":")
        await show(message, name, a, note=f"✅ {title}: {_shown(key)}\n\n")
        return
    if key in _MONEY:
        pending.pop(message.chat.id, None)
        if key == "m_htx":
            A.arb["topup_usd"] = min(v, 1e6)
        elif key == "m_bxkeep":
            A.arb["bx_keep"] = max(min(v, 1e6), 20.0) if v > 0 else 0.0
            if v <= 0:
                A.arb.pop("bx_topup_wait", None)
        elif key == "m_byarb":
            A.arb["by_arb_min"] = max(min(v, 1e6), float(A.GATE_SWEEP_FLOOR)) if v > 0 else 0.0
        elif v <= 0:
            A.arb[_MONEY[key][:-4]] = False
        else:
            A.arb[_MONEY[key]] = max(min(v, 1e6), float(A.GATE_SWEEP_FLOOR))
            A.arb[_MONEY[key][:-4]] = True
        await A.save()
        await show(message, "money", note="✅ Готово\n\n")
        return
    if not 0 < v <= 100:
        await message.answer("❌ Процент — от 0 до 100. Напиши ещё раз")
        return
    pending.pop(message.chat.id, None)
    if key == "allpct":
        await _run(A.cmd_pct, message, f"all {v:g}")
    elif key == "pct" and arg in A.arb["coins"]:
        await _run(A.cmd_pct, message, f"{arg} {v:g}")
        await show(message, "coin", arg)
    else:
        await add(message, arg, v)


@router.message(F.text.regexp(r"^\s*@[A-Za-z0-9_]{4,}\s*$"))
async def on_channel(message: types.Message):
    p = _waiting(message)
    if not p or p["key"] != "channel":
        raise SkipHandler
    if not await A._guard(message):
        return
    pending.pop(message.chat.id, None)
    await _run(S.set_channel, message, message.text.strip())


COIN_TEXT = r"(?i)^\s*\$?(?=[A-Z0-9]*[A-Z])([A-Z0-9]{2,20})(?:[/_-]?USDT)?(?:\s+(\d+(?:[.,]\d+)?)\s*%?)?(?:\s+([A-Z][A-Z0-9_]*))?\s*$"


@router.message(F.text.regexp(COIN_TEXT))
async def on_coin(message: types.Message):
    """«DKA» — экран монеты; «DKA 1.5» — новый процент; монеты нет в списке — добавить (сеть бот подскажет)."""
    if not await A._guard(message):
        return
    m = re.match(COIN_TEXT, message.text)
    coin, pct, net = _coin(m.group(1)), m.group(2), m.group(3)
    pending.pop(message.chat.id, None)
    if not pct:
        if net or not await _known(coin):
            await message.answer(f"❔ Не нашёл монету <b>{html.escape(coin)}</b> на HTX и Gate. Напиши тикер как на Gate, например <code>DKA</code>.",
                                 parse_mode="HTML")
            return
        await show(message, "coin", coin)
        return
    v = float(pct.replace(",", "."))
    if not 0 < v <= 100:
        await message.answer("❌ Процент — от 0 до 100")
        return
    if coin in A.arb["coins"] and not net:
        await _run(A.cmd_pct, message, f"{coin} {v:g}")
        await show(message, "coin", coin)
    elif net:
        await _run(A.cmd_add, message, f"{coin} {v:g} {net}")
    else:
        await add(message, coin, v)


async def _known(coin):
    if coin in A.arb["coins"] or coin in A.deals or coin in A.arb.get("carry", {}) or f"{coin}USDT" in S.blacklist:
        return True
    try:
        await A.gate_symbol(A.gsym(coin))
        return True
    except A.CoinNotOnGate:
        return False
    except Exception:
        return True  # биржа не ответила — экран всё равно полезен


async def _nets_for(coin):
    """Наши сети, в которых монету можно вывести с HTX и завести на Gate: [(сеть, открыто ли)], открытые — первыми."""
    gate, htx = await asyncio.gather(A.gate_networks(coin), A.htx_chains(coin.lower()))
    out = []
    for net in A.NET_TITLES:
        g = [n for n in gate if A.matches_net(net, *A.gate_net_names(n))]
        h = [c for c in htx if A.matches_net(net, c.get("chain"), c.get("displayName"), c.get("baseChain"), c.get("baseChainProtocol"))]
        if g and h:
            out.append((net, any(n["deposit_ok"] for n in g) and any(c.get("withdrawStatus") == "allowed" for c in h)))
    return sorted(out, key=lambda x: not x[1])


async def add(message, coin, pct):
    """Добавить монету: одна подходящая сеть — сразу, несколько — выбрать кнопкой."""
    try:
        nets = await _nets_for(coin)
    except Exception:
        nets = []
    if len(nets) > 1:
        await message.answer(f"➕ <b>{coin}</b> от {pct:g}%: в какой сети выводить?", parse_mode="HTML", reply_markup=_kb(
            *_pairs([_b(A.NET_TITLES[n] + ("" if ok else " (закрыта)"), f"p:add:{coin}:{pct:g}:{n}") for n, ok in nets[:20]])))
        return
    await _run(A.cmd_add, message, f"{coin} {pct:g}" + (f" {nets[0][0]}" if nets else ""))


# ---------- команды ----------

@router.message(Command("arb"))
async def cmd_home(message: types.Message, command: CommandObject):
    a = (command.args or "").strip().lower()
    if a in ("all", "все", "всё"):
        await A.cmd_arb(message)
        return
    if not await A._guard(message):
        return
    m = {"on": "on", "вкл": "on", "off": "off", "выкл": "off", "test": "test", "тест": "test"}.get(a)
    if a and not m:
        await message.answer("<code>/arb on</code> — торговать · <code>/arb test</code> — тест · <code>/arb off</code> — выключить", parse_mode="HTML")
        return
    if not A.arb.get("panel_kb"):  # новые кнопки внизу чата — один раз, вместо прежних
        A.arb["panel_kb"] = 1
        await message.answer("Кнопки внизу чата обновил 👇 (убрать — /menu off)", reply_markup=S.main_menu())
    await show(message, "home", note=(await set_mode(m) + "\n\n") if m else "")


async def _mode_cmd(message, m):
    if await A._guard(message):
        await show(message, "home", note=await set_mode(m) + "\n\n")


@router.message(Command("arb_on"))
async def cmd_on(message: types.Message):
    await _mode_cmd(message, "on")


@router.message(Command("arb_off"))
async def cmd_off(message: types.Message):
    await _mode_cmd(message, "off")


@router.message(Command("arb_test"))
async def cmd_test(message: types.Message):
    await _mode_cmd(message, "test")


@router.message(Command("coin"))
async def cmd_coin(message: types.Message, command: CommandObject):
    if not await A._guard(message):
        return
    a = (command.args or "").strip()
    await show(message, "coin" if _coin(a) else "coins", _coin(a.split()[0]) if _coin(a) else "")


@router.message(Command("money", "signals", "stats", "settings"))
async def cmd_screen(message: types.Message, command: CommandObject):
    if command.command == "stats":
        await A.cmd_stats(message)  # готовый полный отчёт сразу, без лишнего нажатия
    elif await A._guard(message):
        await show(message, {"money": "money", "signals": "sig", "settings": "set"}[command.command])


# ---------- кнопки ----------

SURE = {
    "netdel": ("🗑 Убрать сеть <b>{c}</b>? Кошелёк и деньги в ней останутся, добавить снова можно в любой момент.", "🗑 Да, убрать"),
    "del": ("🗑 Убрать <b>{c}</b> из автоарбитража?", "🗑 Да, убрать"),
    "reset": ("🧹 Забыть сделку по <b>{c}</b>? Бот перестанет её вести, а монеты и ордера останутся как есть — дальше сам.", "🧹 Да, забыть"),
    "confirm": ("🔏 Подтвердить контракт <b>{c}</b> вручную? Делай это, только если сам сверил, что на HTX и Gate это одна монета.",
                "🔏 Да, подтверждаю"),
    "carry": ("🚚 Вывести накопленное <b>{c}</b> с HTX и продать, даже если комиссия съест выгоду?{x}", "🚚 Да, вывести"),
}


async def _carry_hint(coin):
    """Сколько принесёт вывод накопленного прямо сейчас."""
    try:
        cfg, c = A.arb["coins"][coin], A.arb["carry"][coin]
        res, bids = await asyncio.wait_for(asyncio.gather(A.resolve_coin(coin, cfg), A._venue_bids(coin)), 8)
        p = A._carry_out_profit(D(c["qty"]), D(c["cost"]), bids, res["htx_fee"], res.get("gas_usd"))
        return f"\nСейчас выйдет ~{A._signed(p)} после всех комиссий."
    except Exception:
        return ""


async def ask_now(message, coin):
    """«Продать по текущей»: сколько выйдет прямо сейчас — и только потом кнопка продажи."""
    c, back = A.arb.get("carry", {}).get(coin), [_b("⬅️ Нет", f"p:coin:{coin}")]
    try:
        if not c or coin in A.deals:
            raise A.ExchangeError("этой партии на HTX уже нет" if not c else "по монете идёт сделка, она заберёт накопленное")
        hb, _ = await asyncio.wait_for(A.htx_depth(A.hsym(coin, A.arb["coins"].get(coin) or {})), 6)
        got, pnl, last, rest = A.carry_now(coin, hb)
        if not last:
            raise A.ExchangeError("на HTX сейчас нет покупателей")
    except Exception as e:
        await message.edit_text(f"⚠️ <b>{coin}</b>: {html.escape(str(e)[:200] or 'HTX не ответила')}.", parse_mode="HTML", reply_markup=_kb(back))
        return
    text = (f"💵 Продать <b>{coin}</b> на HTX прямо сейчас?\nКуплено на {float(D(c['cost'])):.2f}$, получишь ~{float(got):.2f}$\n"
            f"Итог: <b>{A._signed(pnl)}</b> ({float(pnl / D(c['cost']) * 100):+.1f}%)")
    if rest > D(c["qty"]) * D("0.01"):
        text += f"\nПокупателей не хватает: {fmt(rest)} шт. останутся копиться."
    text += f"\nДешевле {fmt(last)} не продам."
    await message.edit_text(text, parse_mode="HTML", reply_markup=_kb([_b(f"💵 Да, продать ({A._signed(pnl)})", f"p:do:now:{coin}:{last.normalize():f}")], back))


async def do(callback, what, coin):
    """Действие кнопки. Возвращает экран, который показать после него (или None)."""
    v = Via(callback)
    if what == "netdel":
        await _run(A.cmd_net, v, f"del {coin}")
        return "nets", ""
    if what == "stop":
        await _run(A.cmd_arb_stop, v, coin)
    elif what == "resume":
        await _run(A.cmd_resume, v, coin)
    elif what == "venue":
        now = "auto" if A.venue_auto(coin) else A.venue_set(coin) or "gate"
        ring = [x for x in ("auto", "bybit", "bingx", "gate") if (x != "auto" or any(A.venue_key(v) for v in A.AUTO_VENUES)) and A.venue_key(x)]
        nxt = ring[(ring.index(now) + 1) % len(ring)] if now in ring else "gate"
        await _run(A.cmd_arb_sell, v, f"{coin} {nxt if len(ring) > 1 else 'bybit'}")
    elif what == "mute":
        S.muted_until[f"{coin}USDT"] = time.time() + 3600
        S.schedule_save()
    elif what == "unmute":
        S.muted_until.pop(f"{coin}USDT", None)
        S.schedule_save()
    elif what == "bl":
        await _run(S.add_blacklist, v, coin)
    elif what == "nets":
        await _run(A.cmd_chains, v, coin)
        return None
    elif what == "halal":
        await _run(S.halal_cmd, v, coin)
        return None
    elif what == "confirm":
        await _run(A.cmd_confirm, v, coin)
    elif what == "reset":
        if coin in A.deals:
            await _run(A.cmd_reset, v, f"да {coin}")
    elif what == "del":
        await _run(A.cmd_del, v, coin)
        return "coins", ""
    elif what in ("zero", "gateprice"):
        await A.carry_mode(coin, what == "zero")
    elif what == "now":
        why = await A.carry_sell_now(coin, D(callback.data.split(":")[4]))
        if why:
            await callback.message.answer(f"⚠️ <b>{coin}</b>: {html.escape(why)}.", parse_mode="HTML")
    elif what == "carry":
        await A.cb_carry_withdraw(SimpleNamespace(from_user=callback.from_user, data=f"arbwd:{coin}", message=callback.message, answer=callback.answer))
        return None
    elif what in ("mgate", "mbybit", "mbingx"):
        k = {"mgate": "gate_sweep", "mbybit": "by_sweep", "mbingx": "bx_sweep"}[what]
        A.arb[k] = not A.arb.get(k, k != "gate_sweep")
        await A.save()
        return "money", ""
    elif what == "nochannel":
        await _run(S.set_channel, v, "")
        return "sigmore", ""
    else:
        f, args = {"keys": (A.cmd_key, ""), "wallet": (A.cmd_wallet, None), "server": (A.cmd_server, ""), "ex": (S.ex_cmd, None),
                   "debug": (S.debug_cmd, None), "status": (S.status_cmd, None), "fullstats": (A.cmd_stats, None), "statsnow": (A.cmd_stats_now, None),
                   "daysfile": (A.cmd_days_file, None),
                   "data7": (dataexport.cmd_data, "7"), "data20": (dataexport.cmd_data, "20")}[what]
        await _run(f, v, args)
        return None
    return "coin", coin


@router.callback_query(F.data.startswith("p:"))
async def on_button(callback: types.CallbackQuery):
    if not A._is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    if callback.message is None or not hasattr(callback.message, "edit_text"):
        await callback.answer("Это сообщение слишком старое — открой /arb")
        return
    A.ctx.chat_set(callback.message.chat.id)
    _, name, *rest = callback.data.split(":")
    arg = rest[0] if rest else ""

    async def ok(text=None):
        try:
            await callback.answer(text)
        except Exception:
            pass  # нажатие устарело — само действие важнее
    if name in SCREENS:
        if (pending.get(callback.message.chat.id) or {}).get("key") in ("newnet", "netcoin"):
            pending.pop(callback.message.chat.id)  # «Отмена»
        await ok()
        await show(callback.message, name, arg, edit=True)
    elif name == "newnet" or (name == "netcoin" and arg in A.NET_TITLES):
        await ok()
        await ask_net(callback.message, name, arg)
    elif name == "addnet" and arg.isdigit():
        await ok("Добавляю")
        await add_net(callback.message, "", int(arg))
    elif name == "mode" and arg in MODES:
        note = await set_mode(arg)
        await ok(note[:200])
        await show(callback.message, "home", edit=True)
    elif name == "halt":
        await ok()
        if arg == "yes":
            await callback.message.edit_text(await A.halt_all(), parse_mode="HTML", reply_markup=_kb([_b("▶️ Продолжить всё", "p:mode:on"), HOME]))
        else:
            now = f"Сейчас идут: {', '.join(sorted(A.deals))}." if A.deals else "Сделок сейчас нет."
            await callback.message.edit_text(
                f"🛑 <b>Остановить всё?</b>\n{now}\nНе буду покупать, выводить, пересылать и продавать, пока не нажмёшь «Продолжить».\n"
                "Если нужно только не покупать новое — хватит «⏸ Выкл».", parse_mode="HTML",
                reply_markup=_kb([_b("🛑 Да, остановить", "p:halt:yes"), _b("⬅️ Нет", "p:home")]))
    elif name == "full":
        await ok()
        await A.cmd_arb(Via(callback))
    elif name == "ask" and (arg in P or arg in ASKS):
        await ok()
        await ask(callback.message, arg, rest[1] if len(rest) > 1 else "")
    elif name == "tog" and arg in P and P[arg][3] is None:
        await _put(arg, not _value(arg))
        await ok(f"{P[arg][2]}: {'включено' if _value(arg) else 'выключено'}")
        scr, _, a = _group_of(arg).partition(":")
        await show(callback.message, scr, a, edit=True)
    elif name == "hal":
        S.settings["halal_check"], S.settings["halal_only"] = arg != "off", arg == "only"
        S.schedule_save()
        await ok()
        await show(callback.message, "halal", edit=True)
    elif name == "add" and len(rest) == 3 and rest[2] in A.NET_TITLES:
        await ok()
        await _run(A.cmd_add, Via(callback), " ".join(rest))
    elif name == "sure" and arg in SURE and len(rest) > 1:
        await ok()
        text, yes = SURE[arg]
        extra = await _carry_hint(rest[1]) if arg == "carry" else ""
        await callback.message.edit_text(text.format(c=rest[1], x=extra), parse_mode="HTML", reply_markup=_kb(
            [_b(yes, f"p:do:{arg}:{rest[1]}"), _b("⬅️ Нет", f"p:net:{rest[1]}" if arg == "netdel" else f"p:coin:{rest[1]}")]))
    elif name == "now":
        await ok()
        await ask_now(callback.message, arg)
    elif name == "do":
        if arg != "carry":
            await ok()
        after = await do(callback, arg, rest[1] if len(rest) > 1 else "")
        if after:
            await show(callback.message, *after, edit=arg in ("mgate", "mbybit", "mbingx", "mute", "unmute", "zero", "gateprice"))
    else:
        await ok("Кнопка устарела — открой /arb")
