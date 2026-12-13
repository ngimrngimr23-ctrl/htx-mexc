"""Сбор данных по арбитражу для анализа: где упираемся, какие монеты подходят, какие паттерны.

Пишется всё в Upstash, но экономно — бесплатный тариф: 256 МБ и 500 тыс. команд в месяц.
Поэтому:
  * строки копятся в памяти и раз в FLUSH_SEC уходят ОДНОЙ командой на вид данных:
    сжатый gzip-кусок (base64) в список dl:<вид>:<день UTC>; ~1–2 тыс. команд в сутки;
  * у каждого списка срок жизни (KEEP_DAYS) — старое Upstash удаляет сам;
  * частые данные (стаканы каждую секунду, весь рынок каждый проход) не пишутся как есть,
    а сворачиваются: минутные бары по монетам в работе, 5-минутные окна по рынку,
    эпизоды «возможность открылась — закрылась»;
  * за сутки пишем не больше DAILY_CAP байт: дальше — только редкие ценные данные.

Выгрузка — /arb_data (см. dataexport.py), описание полей — README в архиве.
Модуль ничего не знает про биржи: данные ему отдают сканер и автоарбитраж.
"""

import asyncio
import base64
import datetime
import gzip
import json
import time

FLUSH_SEC = 600
DAILY_CAP = 4_000_000      # байт в сутки (после сжатия) — ~120 МБ за 30 дней с запасом
BUF_ROWS_MAX = 50_000      # если Upstash долго не отвечает — старые строки отбрасываем

# Сколько дней хранить каждый вид данных (EXPIRE ключа дня).
KEEP_DAYS = {
    "bar": 60,     # минутные бары по монетам в работе: спред, стакан, сколько можно было прокрутить
    "ep": 365,     # эпизоды возможностей по монетам в работе
    "scan": 30,    # 5-минутные окна спредов HTX⇄Gate по всему рынку
    "sig": 180,    # кандидаты сканера со стаканом и итогом (отправлен / чем отсеян)
    "why": 180,    # причины, по которым автоарбитраж не покупал
    "msg": 180,    # все сообщения автоарбитража (хронология)
    "fill": 365,   # наши исполнения и шаги сделки с контекстом
    "deal": 730,   # завершённые сделки целиком
    "net": 365,    # смены статусов ввода/вывода по сетям
    "cap": 180,    # капитал: USDT на биржах и кошельках
    "prof": 120,   # профили монет раз в сутки (объёмы, сети, комиссии, даты листинга)
}
# Что пишем и сверх суточного лимита: редкие, но самые ценные данные.
PRIORITY = {"ep", "sig", "why", "msg", "fill", "deal", "net", "cap"}

DEPTH_LEVELS = (1, 2, 5)  # % от лучшей цены, до которых считаем глубину стакана в $
X_LEVELS = (1, 2, 3, 4, 5)  # «а если бы % монеты был такой»: сколько $ можно прокрутить при каждом
EP_GAP = 15               # сек. без возможности — эпизод закрыт
SCAN_WIN = 300            # окно сводки по рынку, сек.
SCAN_MIN = 0.5            # монету в окне пишем, если спред хоть раз был ≥ этого %


def _day(ts=None):
    return datetime.datetime.utcfromtimestamp(ts or time.time()).strftime("%Y%m%d")


def _r(x, n=6):
    """Короткое число для JSON: значимые цифры, без хвостов float."""
    if x is None:
        return None
    x = float(x)
    if x == 0:
        return 0
    return float(f"{x:.{n}g}")


def cross(asks, bids, pct):
    """Сколько можно купить по asks и сразу продать по bids с грязным спредом ≥ pct %.
    asks — по возрастанию цены, bids — по убыванию; [(цена, кол-во)].
    Возвращает (стоимость покупки $, выручка $, кол-во)."""
    k = 1 + float(pct) / 100
    i = j = 0
    aq = bq = None
    cost = proceeds = qty = 0.0
    while i < len(asks) and j < len(bids):
        ap, bp = float(asks[i][0]), float(bids[j][0])
        if aq is None:
            aq = float(asks[i][1])
        if bq is None:
            bq = float(bids[j][1])
        if bp < ap * k:
            break
        take = min(aq, bq)
        cost += take * ap
        proceeds += take * bp
        qty += take
        aq -= take
        bq -= take
        if aq <= 1e-12:
            i, aq = i + 1, None
        if bq <= 1e-12:
            j, bq = j + 1, None
    return cost, proceeds, qty


def depth_usd(levels, best, pct, side):
    """$ в стакане от лучшей цены до ±pct %: side "ask" — вверх, "bid" — вниз."""
    if not levels or not best:
        return 0.0
    best = float(best)
    lim = best * (1 + pct / 100) if side == "ask" else best * (1 - pct / 100)
    tot = 0.0
    for p, q in levels:
        p = float(p)
        if (side == "ask" and p > lim) or (side == "bid" and p < lim):
            break
        tot += p * float(q)
    return tot


class DataLog:
    def __init__(self):
        self.redis = None
        self.buf = {}           # вид → [строки]
        self.bars = {}          # монета → открытый минутный бар
        self.eps = {}           # монета → открытый эпизод
        self.scan = {}          # монета → окно сводки по рынку
        self.scan_win = None
        self.scan_passes = 0
        self.net_prev = None    # (ключ сети) → (вывод, депозит)
        self.net_src = (None, None)
        self.last_prof = 0.0
        self.state = {}         # последнее известное: usdt на HTX и т.п. (ставит автоарбитраж)
        self.expired = set()    # ключи, которым уже выставлен срок жизни
        self.stats = {"day": _day(), "bytes": 0, "cmds": 0, "rows": 0, "dropped": 0,
                      "last_flush": 0.0, "last_err": "", "total_bytes": 0}
        self._lock = asyncio.Lock()

    def setup(self, redis_cmd):
        self.redis = redis_cmd

    # ---------- запись ----------

    def add(self, kind, row):
        row.setdefault("t", round(time.time(), 1))
        b = self.buf.setdefault(kind, [])
        b.append(row)
        if len(b) > BUF_ROWS_MAX:
            del b[: len(b) - BUF_ROWS_MAX]
            self.stats["dropped"] += 1

    async def flush(self):
        """Всё накопленное — в Upstash, по одной команде на вид данных."""
        if not self.redis:
            return
        async with self._lock:
            self._close_stale()
            if self.stats["day"] != _day():
                self.stats.update(day=_day(), bytes=0, cmds=0, rows=0)
            for kind in list(self.buf):
                rows = self.buf.get(kind) or []
                if not rows:
                    continue
                if self.stats["bytes"] >= DAILY_CAP and kind not in PRIORITY:
                    self.stats["dropped"] += len(rows)
                    self.buf[kind] = []
                    continue
                n = len(rows)  # пока ждём Upstash, в этот же список могут дописать новые строки
                raw = "\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows[:n])
                blob = base64.b64encode(gzip.compress(raw.encode(), 9)).decode()
                key = f"dl:{kind}:{_day()}"
                try:
                    await self.redis("RPUSH", key, blob)
                    self.stats["cmds"] += 1
                    if key not in self.expired:
                        await self.redis("EXPIRE", key, KEEP_DAYS.get(kind, 90) * 86400)
                        self.stats["cmds"] += 1
                        self.expired.add(key)
                except Exception as e:
                    self.stats["last_err"] = f"{type(e).__name__}: {str(e)[:120]}"
                    continue  # строки остаются в буфере — уйдут в следующий раз
                del rows[:n]
                self.stats["bytes"] += len(blob)
                self.stats["total_bytes"] += len(blob)
                self.stats["rows"] += n
                self.stats["last_err"] = ""
            self.stats["last_flush"] = time.time()

    async def loop(self):
        while True:
            await asyncio.sleep(FLUSH_SEC)
            try:
                await self.flush()
            except Exception as e:
                self.stats["last_err"] = f"{type(e).__name__}: {str(e)[:120]}"

    async def each(self, kind, since, until=None):
        """Строки вида kind за [since, until] — по одной, без накопления в памяти
        (за месяц их сотни тысяч, а у сервиса ~512 МБ)."""
        # Время строки округлено до 0.1 с — только что записанная может быть чуть «в будущем».
        until = until or time.time() + 60
        since = max(since, time.time() - 800 * 86400)  # дольше ничего не хранится
        d, days = since - 86400, []
        while d <= until + 86400:
            days.append(_day(d))
            d += 86400
        for day in sorted(set(days)):
            key = f"dl:{kind}:{day}"
            n = await self.redis("LLEN", key) or 0
            for i in range(0, int(n), 20):
                for blob in await self.redis("LRANGE", key, i, i + 19) or []:
                    try:
                        raw = gzip.decompress(base64.b64decode(blob)).decode()
                    except Exception:
                        continue
                    for line in raw.split("\n"):
                        try:
                            r = json.loads(line)
                        except Exception:
                            continue
                        if since <= r.get("t", 0) <= until:
                            yield r
        # Ещё не сброшенное в Upstash — тоже отдаём.
        for r in list(self.buf.get(kind, [])):
            if since <= r.get("t", 0) <= until:
                yield r

    async def read(self, kind, since, until=None):
        """То же списком, по времени (для небольших выборок)."""
        out = [r async for r in self.each(kind, since, until)]
        out.sort(key=lambda r: r.get("t", 0))
        return out

    # ---------- монеты в работе: стаканы каждую секунду → минутные бары и эпизоды ----------

    def book_tick(self, coin, pct, hasks, hbids, gasks, gbids, deal=""):
        """Снимок стаканов HTX и Gate по монете из списка автоарбитража.
        pct — заданный % монеты; deal — "b" идёт покупка, "" сделки нет."""
        if not hasks or not gbids:
            return
        now = time.time()
        ha, gb = float(hasks[0][0]), float(gbids[0][0])
        sp = (gb - ha) / ha * 100
        cost, proceeds, _ = cross(hasks[:150], gbids[:150], pct)
        xl = [cross(hasks[:150], gbids[:150], lv)[0] for lv in X_LEVELS] if sp >= X_LEVELS[0] else None
        minute = int(now // 60) * 60
        b = self.bars.get(coin)
        if b and b["m"] != minute:
            self._emit_bar(coin, b)
            b = None
        if b is None:
            b = self.bars[coin] = {"m": minute, "n": 0, "mn": sp, "mx": sp, "x": 0.0, "xs": None, "pct": pct}
        b["n"] += 1
        b["mn"] = min(b["mn"], sp)
        b["last"] = sp
        b["deal"] = deal
        if sp >= b["mx"]:
            b["mx"] = sp
        if cost > b["x"]:
            b["x"], b["xs"] = cost, (proceeds - cost) / cost * 100
        if xl:
            b["xl"] = [max(a, c) for a, c in zip(b.get("xl") or [0] * len(xl), xl)]
        # Глубина — по снимку с лучшим спредом за минуту (и последнему, если спреда нет).
        if sp >= b["mx"] or "ha" not in b:
            b.update(ha=ha, hb=float(hbids[0][0]) if hbids else None, gb=gb,
                     ga=float(gasks[0][0]) if gasks else None,
                     hd=[depth_usd(hasks, ha, p, "ask") for p in DEPTH_LEVELS],
                     gd=[depth_usd(gbids, gb, p, "bid") for p in DEPTH_LEVELS])
        # Эпизод: на заданный % есть что прокрутить хотя бы на 5$.
        e = self.eps.get(coin)
        if cost >= 5:
            if e is None:
                e = self.eps[coin] = {"start": now, "last": now, "n": 0, "spk": sp, "xpk": cost,
                                      "pct": pct, "usdt0": self.state.get("usdt"), "deal0": deal,
                                      "ha0": ha, "gb0": gb}
            e["last"] = now
            e["n"] += 1
            e["spk"] = max(e["spk"], sp)
            e["xpk"] = max(e["xpk"], cost)
            e["deal"] = deal
        elif e is not None and now - e["last"] >= EP_GAP:
            self._emit_ep(coin, e)

    def _emit_bar(self, coin, b):
        self.bars.pop(coin, None)
        row = {"t": b["m"], "c": coin, "n": b["n"], "mn": _r(b["mn"], 4), "mx": _r(b["mx"], 4),
               "last": _r(b.get("last"), 4)}
        if b["mx"] > -1 or b["x"] > 0:
            # Минута, когда спред был близко к нулю или выше, — пишем подробно.
            row.update(pct=b["pct"], x=_r(b["x"], 5), xs=_r(b["xs"], 4), deal=b.get("deal") or None,
                       xl=[_r(v, 4) for v in b["xl"]] if b.get("xl") else None,
                       ha=_r(b.get("ha")), hb=_r(b.get("hb")), gb=_r(b.get("gb")), ga=_r(b.get("ga")),
                       hd=[_r(v, 4) for v in b.get("hd") or []], gd=[_r(v, 4) for v in b.get("gd") or []])
        self.add("bar", row)

    def _emit_ep(self, coin, e):
        self.eps.pop(coin, None)
        self.add("ep", {"t": round(e["start"], 1), "c": coin, "end": round(e["last"], 1),
                        "dur": round(e["last"] - e["start"], 1), "n": e["n"], "pct": e["pct"],
                        "spk": _r(e["spk"], 4), "xpk": _r(e["xpk"], 5), "usdt0": _r(e["usdt0"], 6),
                        "deal0": e["deal0"] or None, "deal": e.get("deal") or None,
                        "ha0": _r(e["ha0"]), "gb0": _r(e["gb0"])})

    def _close_stale(self):
        now = time.time()
        minute = int(now // 60) * 60
        for coin, b in list(self.bars.items()):
            if b["m"] < minute:
                self._emit_bar(coin, b)
        for coin, e in list(self.eps.items()):
            if now - e["last"] >= EP_GAP:
                self._emit_ep(coin, e)
        if self.scan_win is not None and now >= self.scan_win + SCAN_WIN:
            self._emit_scan()

    # ---------- весь рынок: каждый проход сканера → 5-минутные окна ----------

    def scan_pass(self):
        """Начало прохода сканера (для подсчёта, сколько проходов было в окне)."""
        now = time.time()
        win = int(now // SCAN_WIN) * SCAN_WIN
        if self.scan_win is not None and win != self.scan_win:
            self._emit_scan()
        if self.scan_win is None:
            self.scan_win = win
        self.scan_passes += 1

    def scan_tick(self, coin, h, m):
        """Лучшие цены пары на HTX (h) и Gate (m) из общих тикеров: {"bid","ask","vol"}."""
        try:
            hg = (m["bid"] - h["ask"]) / h["ask"] * 100   # купить HTX → продать Gate
            gh = (h["bid"] - m["ask"]) / m["ask"] * 100   # купить Gate → продать HTX
        except Exception:
            return
        s = self.scan.get(coin)
        if s is None:
            s = self.scan[coin] = {"n": 0, "hg": hg, "gh": gh, "h": [0, 0, 0, 0], "g": [0, 0, 0, 0]}
        s["n"] += 1
        s["hg"], s["gh"] = max(s["hg"], hg), max(s["gh"], gh)
        for i, lim in enumerate((0.5, 1, 2, 3)):
            if hg >= lim:
                s["h"][i] += 1
            if gh >= lim:
                s["g"][i] += 1
        s.update(ha=h["ask"], hb=h["bid"], ga=m["ask"], gb=m["bid"], hv=h.get("vol"), gv=m.get("vol"))

    def _emit_scan(self):
        win, passes = self.scan_win, self.scan_passes
        coins = self.scan
        self.scan, self.scan_win, self.scan_passes = {}, None, 0
        if win is None:
            return
        hot = 0
        for coin, s in coins.items():
            if s["hg"] < SCAN_MIN and s["gh"] < SCAN_MIN:
                continue
            hot += 1
            row = {"t": win, "c": coin, "n": s["n"], "hg": _r(s["hg"], 3), "gh": _r(s["gh"], 3),
                   "ha": _r(s["ha"], 5), "gb": _r(s["gb"], 5), "hv": _r(s["hv"], 2), "gv": _r(s["gv"], 2)}
            if any(s["h"]):
                row["h"] = s["h"]
            if any(s["g"]):
                row["g"] = s["g"]
            self.add("scan", row)
        self.add("scan", {"t": win, "c": "*", "passes": passes, "coins": len(coins), "hot": hot})

    # ---------- статусы сетей ----------

    def net_status(self, htx_transfer, gate_contracts, prices):
        """Смены «вывод/депозит открыт» по каждой сети HTX и Gate. prices: монета → (htx ask, gate bid)."""
        if self.net_src == (id(htx_transfer), id(gate_contracts)):
            return  # те же данные из кэша — сравнивать нечего
        self.net_src = (id(htx_transfer), id(gate_contracts))
        cur = {}
        for coin, st in (htx_transfer or {}).items():
            for ch in st.get("chains") or []:
                cur[("HTX", coin, str(ch.get("chain")))] = (bool(ch.get("withdraw")), bool(ch.get("deposit")))
        for coin, nets in (gate_contracts or {}).items():
            for n in nets or []:
                cur[("Gate", coin, str(n.get("network")))] = (bool(n.get("withdraw_enable")),
                                                             bool(n.get("deposit_enable")))
        prev, self.net_prev = self.net_prev, cur
        if prev is None or not htx_transfer or not gate_contracts:
            return
        for k, v in cur.items():
            old = prev.get(k)
            if old is None or old == v:
                continue
            ex, coin, chain = k
            ha, gb = prices.get(coin, (None, None))
            self.add("net", {"ex": ex, "c": coin, "ch": chain, "w": v[0], "d": v[1], "w0": old[0], "d0": old[1],
                             "ha": _r(ha), "gb": _r(gb),
                             "sp": _r((gb - ha) / ha * 100, 4) if ha and gb else None})

    def profile_due(self, every=86400):
        if time.time() - self.last_prof >= every:
            self.last_prof = time.time()
            return True
        return False


log = DataLog()
