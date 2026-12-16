"""Цены монеты по биржам через @SpreaderApp (вопрос задаёт юзербот).

Зачем: перед автопокупкой на HTX убедиться, что дорого не только на Gate.
Если на остальном рынке (или на биржах из списка) цена заметно ниже Gate, значит,
задрана одна Gate, а не дёшев HTX. Пока монеты едут на Gate, цена там обычно
возвращается, и сделка уходит в минус.

Правило: на каждой выбранной бирже цена не ниже Gate больше чем на половину
спреда HTX→Gate. Например, при спреде 6% любая из бирж может быть дешевле Gate
не больше чем на 3%.

На тикер бот присылает карточку: «DigiByte (DGB) / Price 0.002483 USDT · median of 8 spot».
Таблицу по биржам он показывает по кнопке «Spot», но в новом формате Telegram, который
юзербот видит пустым, — поэтому сверяем с медианой по всем спот-рынкам из карточки.
Разбор таблицы оставлен на случай, если она когда-нибудь придёт текстом.
Ничего не разобрали — «не проверено», и монету не покупаем.
"""

import os
import re
import time

import userbot

BOT = os.environ.get("SPREADER_BOT", "SpreaderApp").strip().lstrip("@")
TTL = 120          # цены живут недолго: кэш на 2 минуты
MIN_VOL_ALL = 1000  # «весь рынок»: биржи с объёмом за сутки меньше этого ($) не считаем
USD_QUOTES = {"USDT", "USDC", "USD", "FDUSD"}
_HEADER_WORDS = {"биржа", "цена", "объём", "объем", "exchange", "price", "volume", "δ%", "Δ%"}
_ALIASES = {"gateio": "gate", "huobi": "htx", "okex": "okx", "cryptocom": "cryptocom"}

_NAME = r"[A-Za-z][A-Za-z0-9.\-]*(?:\s[A-Za-z][A-Za-z0-9.\-]*)?(?:\s*\([A-Za-z]{2,6}\))?"
_NUM = r"\d[\d,]*(?:\.\d+)?(?:[eE]-?\d+)?"
_ROW_SPACES = re.compile(r"^\s*(%s)\s+(%s)\s+([+\-−]?\d[\d.,]*)\s+(\d[\d.,]*\s*[KMBkmb]?)\s*$" % (_NAME, _NUM))


def ex_key(name):
    """«OKX (USDT)» → «okx», «Gate.io» → «gate», «Huobi» → «htx»."""
    k = re.sub(r"\(.*?\)", "", name or "").lower()
    k = re.sub(r"[^a-z0-9]", "", k)
    return _ALIASES.get(k, k)


def _quote(name):
    m = re.search(r"\(([A-Za-z]{2,6})\)", name or "")
    return m.group(1).upper() if m else "USDT"


def _num(s):
    s = (s or "").strip().replace("−", "-").replace(",", "")
    mult = 1.0
    if s[-1:].upper() in ("K", "M", "B"):
        mult = {"K": 1e3, "M": 1e6, "B": 1e9}[s[-1].upper()]
        s = s[:-1].strip()
    return float(s) * mult


def _row(name, price, vol):
    name = re.sub(r"\s+", " ", name).strip()
    if name.lower() in _HEADER_WORDS:
        return None
    try:
        return {"name": name, "ex": ex_key(name), "quote": _quote(name), "price": _num(price), "vol": _num(vol)}
    except (ValueError, IndexError):
        return None


def parse_prices(text, ticker):
    """{"rows": [...], "mismatch": bool, "coin": str}. Строка: name, ex, quote, price, vol."""
    text = (text or "").replace("‎", "").replace("‏", "")
    m = re.search(r"\(([A-Za-z0-9]{1,15})\)\s*[·\-—|]", text) or re.search(r"\(([A-Za-z0-9]{1,15})\)", text.split("\n")[0])
    coin = m.group(1).upper() if m else ""
    rows = []
    lines = [ln for ln in text.splitlines() if ln.strip()]
    for ln in lines:
        ln2 = re.sub(r"[│┃¦\t]", "|", ln)
        if "|" in ln2:
            cells = [c.strip() for c in ln2.split("|") if c.strip()]
            if len(cells) >= 3 and re.fullmatch(_NAME, cells[0]) and re.fullmatch(_NUM, cells[1]):
                r = _row(cells[0], cells[1], cells[-1])
                if r:
                    rows.append(r)
            continue
        mm = _ROW_SPACES.match(ln2)
        if mm:
            r = _row(mm.group(1), mm.group(2), mm.group(4))
            if r:
                rows.append(r)
    if not rows:
        # Каждая ячейка на своей строке: имя, цена, Δ%, объём.
        cells = [ln.strip() for ln in lines]
        i = 0
        while i + 3 < len(cells):
            n, p, d, v = cells[i:i + 4]
            if (re.fullmatch(_NAME, n) and n.lower() not in _HEADER_WORDS and re.fullmatch(_NUM, p)
                    and re.fullmatch(r"[+\-−]?\d[\d.,]*", d) and re.fullmatch(r"\d[\d.,]*\s*[KMBkmb]?", v)):
                r = _row(n, p, v)
                if r:
                    rows.append(r)
                i += 4
            else:
                i += 1
    return {"rows": rows, "coin": coin, "mismatch": bool(coin) and coin != ticker.upper()}


_CARD = re.compile(r"(?:Price|Цена)\s+([\d.,]+(?:[eE]-?\d+)?)\s*USD[TC]?\s*·\s*(?:median of|медиана по)\s+(\d+)", re.I)


def parse_card(text, ticker):
    """Карточка монеты (ответ на тикер): «DigiByte (DGB) / Price 0.002483 USDT · median of 8 spot».
    {"coin", "median", "n", "mismatch"}; median None — карточку не разобрали."""
    text = (text or "").replace("\u200e", "").replace("\u200f", "")
    head = re.search(r"\(([A-Za-z0-9]{1,15})\)", text.split("\n")[0])
    coin = head.group(1).upper() if head else ""
    m = _CARD.search(text)
    median = n = None
    if m:
        try:
            median, n = float(m.group(1).replace(",", "")), int(m.group(2))
        except ValueError:
            median = n = None
    return {"coin": coin, "median": median, "n": n, "mismatch": bool(coin) and coin != ticker.upper()}


def _norm(x):
    return re.sub(r"[^a-z0-9]", "", (x or "").lower())


def card_name(text):
    """Название монеты из первой строки карточки: «Assemble AI (ASM)» → «Assemble AI»."""
    head = (text or "").replace("\u200e", "").replace("\u200f", "").split("\n")[0]
    return head.split("(")[0].strip() if "(" in head else ""


def same_name(a, b):
    """Название из Spreader и с биржи — одна монета? Точно или одно входит в другое
    («Cratos» и «Cratos Token»)."""
    a, b = _norm(a), _norm(b)
    return bool(a and b) and (a == b or a in b or b in a)


def is_choice(text):
    """Spreader не знает, какую монету имели в виду: «Several assets match, pick one:» + кнопки."""
    return bool(re.search(r"several assets match|несколько (?:монет|активов)", text or "", re.I))


def options(msg, ticker):
    """Варианты под «Several assets match»: [(текст кнопки, название, кнопка)] для нашего тикера."""
    out = []
    if not is_choice(getattr(msg, "raw_text", "") or ""):
        return out
    for row in getattr(msg, "buttons", None) or []:
        for b in row:
            parts = [x.strip() for x in (getattr(b, "text", "") or "").split("·")]
            if len(parts) >= 2 and parts[0].upper() == ticker.upper():
                out.append((b.text, parts[1], b))
    return out


def pick_button(msg, ticker, names):
    """Кнопка нужной монеты под «Several assets match»: «ASM · Assemble AI · 3».
    names — полные названия монеты (с Gate, с HTX, выбранное раньше); сначала точное совпадение,
    потом «одно входит в другое» (если такое одно). Не совпало — ничего не жмём."""
    names = [n for n in ([names] if isinstance(names, str) else names or []) if n]
    opts = options(msg, ticker)
    for n in names:
        exact = [b for _, nm, b in opts if _norm(nm) == _norm(n)]
        if exact:
            return exact[0]
    for n in names:
        loose = [b for _, nm, b in opts if same_name(nm, n)]
        if len(loose) == 1:
            return loose[0]
    return None


PRICE_FIT = (0.6, 1.6)  # медиана / цена из сигнала: дальше — другая монета (у двойников цены отличаются в разы)
MAX_OPTIONS = 4


def by_price(found, ref):
    """found — [(название, текст карточки, медиана)]. Монета, чья медиана близка к цене покупки из сигнала
    (в пределах PRICE_FIT). Если подходят две и больше — не угадываем (None): ошибиться тут значит
    сверить цену не с той монетой."""
    fit = [(nm, t) for nm, t, med in found
           if med and ref and PRICE_FIT[0] <= med / float(ref) <= PRICE_FIT[1]]
    if len({_norm(nm) for nm, _ in fit}) != 1:
        return None  # ни одной или две разные монеты — не угадываем (дубли одной карточки — не помеха)
    return fit[0]


def is_final(text, ticker):
    p = parse_prices(text, ticker)
    if not p["mismatch"] and len(p["rows"]) >= 2:
        return True
    c = parse_card(text, ticker)
    return not c["mismatch"] and c["median"] is not None


def spot_button(msg, ticker):
    """Кнопка «Спот» под карточкой монеты (на тикер @SpreaderApp сначала присылает карточку:
    «Ethereum Classic (ETC) · Цена … · Спот 12 · перп 16» и меню, таблица — по кнопке «Спот»).
    Нажимаем, только если карточка про нашу монету."""
    head = re.search(r"\(([A-Za-z0-9]{1,15})\)", (getattr(msg, "raw_text", "") or "").split("\n")[0])
    if head and head.group(1).upper() != ticker.upper():
        return None
    for row in getattr(msg, "buttons", None) or []:
        for b in row:
            if re.sub(r"[^\w]", "", getattr(b, "text", "") or "").lower() in ("спот", "spot"):
                return b
    return None


def market_check(rows, gate_ref, spread_pct, markets=None, share=50):
    """(ok, пояснение). markets — ключи бирж (okx, binance…); пусто — весь рынок, кроме HTX и Gate.
    ok=False, если хоть одна выбранная биржа дешевле Gate больше чем на spread_pct/2,
    или сверять не с чем."""
    rows = [r for r in rows if r["quote"] in USD_QUOTES and r["price"] > 0]
    gate = next((r["price"] for r in rows if r["ex"] == "gate"), None) or gate_ref
    if not gate:
        return False, "нет цены Gate"
    best = {}  # одна строка на биржу: пара к USDT, иначе к USDC
    for r in rows:
        if r["ex"] in ("gate", "htx"):
            continue
        if markets:
            if r["ex"] not in markets:
                continue
        elif r["vol"] < MIN_VOL_ALL:
            continue
        cur = best.get(r["ex"])
        if cur is None or (cur["quote"] != "USDT" and r["quote"] == "USDT"):
            best[r["ex"]] = r
    if not best:
        return False, ("на выбранных биржах (%s) монеты нет" % ", ".join(markets) if markets
                       else "кроме HTX и Gate сравнить не с чем")
    allowed = float(spread_pct) * float(share) / 100
    parts, bad = [], []
    for r in sorted(best.values(), key=lambda r: r["price"]):
        below = (gate - r["price"]) / gate * 100
        part = "%s %+.2f%%" % (r["name"], -below)
        parts.append(part)
        if below > allowed:
            bad.append(part)
    tail = " (к Gate; допуск −%.2f%% = %g%% спреда)" % (allowed, float(share))
    if bad:
        return False, "дешевле Gate больше допуска: %s%s" % (", ".join(bad), tail)
    return True, ", ".join(parts) + tail


def verdict(sp, gate_ref, spread_pct, markets=None, share=50):
    """(ok, пояснение) по результату check(): по таблице бирж, если она есть, иначе по медиане.
    Медиана — цена монеты по всем спот-рынкам из Spreader; правило то же: не ниже Gate больше
    чем на половину спреда HTX→Gate."""
    if sp.get("rows"):
        return market_check(sp["rows"], gate_ref, spread_pct, markets, share)
    median, n = sp.get("median"), sp.get("n") or 0
    if not median or not gate_ref:
        return False, "нет медианы цены по рынку"
    if not 0.5 < median / float(gate_ref) < 1.5:
        return False, "медиана %s слишком далеко от Gate — похоже, в Spreader другая монета с тем же тикером" % (
            ("%.8f" % median).rstrip("0").rstrip("."))
    if 0 < n <= 2:
        # Только HTX и Gate: медиана — середина между ними, сравнивать не с чем. Покупаем как обычно.
        return True, "монета только на HTX и Gate — сверять с рынком не с чем"
    below = (float(gate_ref) - median) / float(gate_ref) * 100
    allowed = float(spread_pct) * float(share) / 100
    note = "медиана по %d спот-рынкам %s (%+.2f%% к Gate; допуск −%.2f%% = %g%% спреда)" % (
        n, ("%.8f" % median).rstrip("0").rstrip("."), -below, allowed, float(share))
    if markets:
        note += "; по отдельным биржам Spreader цены не отдаёт — сверяю по медиане"
    return below <= allowed, ("" if below <= allowed else "дешевле Gate больше допуска: ") + note


def _unknown(note):
    return {"status": "unknown", "rows": [], "note": note}


class SpreaderChecker:
    def __init__(self, ub):
        self.ub = ub
        self.cache = {}
        self.markets = {}  # ТИКЕР -> (сколько спот-рынков у монеты, когда узнали) — живёт дольше кэша цен
        # ТИКЕР -> полное название монеты на Gate («ASM» → «Assemble AI»). Под одним тикером в Spreader
        # бывает несколько монет: по названию выбираем нужную. Заполняет сканер из /spot/currencies Gate.
        self.names = {}
        self.htx_names = {}  # ТИКЕР -> полное название на HTX (запасной вариант, если Gate не отдал или не совпало)
        self.chosen = {}     # ТИКЕР -> название, выбранное по цене: в следующий раз сразу его

    def known_markets(self, ticker):
        """Последнее известное число спот-рынков монеты: (n, когда) или None."""
        return self.markets.get(ticker.upper())

    def cached(self, ticker):
        e = self.cache.get(ticker.upper())
        return e if e and time.time() - e.get("ts", 0) < TTL else None

    async def check(self, ticker, fresh=False, ref=None):
        """Цены по биржам. status ok — таблица разобрана. Никогда не бросает исключений.
        ref — цена монеты из сигнала: если под тикером в Spreader несколько монет и ни одно название
        (Gate, HTX) не совпало, выбираем ту, чья медиана близка к этой цене."""
        ticker = ticker.upper()
        names = []
        for n in (self.chosen.get(ticker), self.names.get(ticker), self.htx_names.get(ticker)):
            if n and n not in names:
                names.append(n)
        name_ok = lambda t: not names or any(same_name(card_name(t), n) for n in names)
        if not fresh:
            hit = self.cached(ticker)
            if hit:
                return hit
        try:
            # Сначала инлайн-запрос («@SpreaderApp DGB»): один запрос без переписки — быстрее и почти
            # без риска FloodWait; карточка там та же. Под одним тикером бывает несколько монет —
            # берём карточку с нашим названием, иначе — по цене.
            text = note = None
            results, inote = await self.ub.inline(BOT, ticker)
            cards = []
            for r in list(results or []):
                t = getattr(getattr(r, "message", None), "message", None) or ""
                c = parse_card(t, ticker)
                if c["median"] is not None and not c["mismatch"]:
                    cards.append((card_name(t), t, c["median"]))
            if names:
                text = next((t for nm, t, _ in cards if name_ok(t)), None)
            if text is None and len({_norm(nm) for nm, _, _ in cards}) == 1 and not names:
                text = cards[0][1]  # монета под тикером одна — название не нужно
            if text is None and len(cards) >= 1 and ref:
                hit = by_price(cards, ref) if (names or len(cards) > 1) else None
                if hit:
                    self.chosen[ticker], text = hit
            if text is None:
                # Запасной путь — обычное сообщение боту. Кнопку «Spot» не жмём: таблицу бирж Spreader
                # присылает в новом формате Telegram, юзербот видит её пустой. Хватает медианы из карточки.
                seen = []

                def press(msg):
                    if not seen:
                        seen.extend(options(msg, ticker))
                    return pick_button(msg, ticker, names)

                text, note = await self.ub.ask(
                    BOT, ticker, lambda t: is_final(t, ticker) and name_ok(t),
                    tag="SPREADER", skip_if=None if fresh else (lambda: self.cached(ticker) is not None),
                    press=press)
                if text is None and note == userbot.SKIPPED:
                    return self.cached(ticker) or _unknown("проверка в очереди")
                if text is not None and is_choice(text) and seen and ref:
                    # Ни одно название не совпало — открываем каждую монету с этим тикером и берём ту,
                    # чья цена похожа на цену из сигнала.
                    found = []
                    for btn_text, nm, _ in seen[:MAX_OPTIONS]:
                        t2, _n2 = await self.ub.ask(
                            BOT, ticker, lambda t: is_final(t, ticker), tag="SPREADER",
                            press=lambda msg, bt=btn_text: next(
                                (b for tx, _, b in options(msg, ticker) if tx == bt), None))
                        if t2 and not is_choice(t2):
                            found.append((nm, t2, parse_card(t2, ticker)["median"]))
                    hit = by_price(found, ref)
                    if hit:
                        self.chosen[ticker], text = hit
                        print("[SPREADER] %s: под тикером несколько монет, по цене выбрал «%s»" % (ticker, hit[0]),
                              flush=True)
                if text is None and inote:
                    note = "%s; инлайн: %s" % (note, inote)
            if text is None:
                res = _unknown(note)
            elif is_choice(text):
                res = _unknown("в Spreader несколько монет с тикером %s, нужную не нашёл ни по названию (%s), "
                               "ни по цене" % (ticker, ", ".join(names) or "названия нет"))
            elif names and card_name(text) and not name_ok(text) and self.chosen.get(ticker) != card_name(text):
                res = _unknown("ответ про другую монету (%s, а на бирже — %s)" % (card_name(text), ", ".join(names)))
            else:
                p, c = parse_prices(text, ticker), parse_card(text, ticker)
                if p["mismatch"] or c["mismatch"]:
                    res = _unknown("ответ про другую монету (%s)" % (p["coin"] or c["coin"]))
                elif len(p["rows"]) >= 2:
                    res = {"status": "ok", "rows": p["rows"], "note": ""}
                elif c["median"] is not None:
                    res = {"status": "ok", "rows": [], "median": c["median"], "n": c["n"], "note": ""}
                else:
                    res = _unknown("не разобрал ответ: «%s»" % re.sub(r"\s+", " ", text).strip()[:120])
        except Exception as e:
            res = _unknown("ошибка: %s" % type(e).__name__)
            print("[SPREADER] %s: ошибка %r" % (ticker, e), flush=True)
        if res["status"] != "ok":
            print("[SPREADER] %s: не проверено — %s" % (ticker, res["note"]), flush=True)
        res["ts"] = time.time()
        if res["status"] == "ok":
            n = res.get("n") or len({r["ex"] for r in res.get("rows", [])}) or None
            if n:
                self.markets[ticker] = (n, res["ts"])
        self.cache[ticker] = res
        return res
