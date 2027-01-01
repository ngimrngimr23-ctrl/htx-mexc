"""Публичные данные дополнительных бирж для сканера (без ключей): BingX, DigiFinex, Bybit, Bitunix.

Формат цен как у Gate/HTX в сканере: {"BTCUSDT": {"bid", "ask", "vol", "bid_qty", "ask_qty"}},
vol — оборот за сутки в USDT. Стакан: (bids, asks) — [(цена, кол-во)], bids по убыванию,
asks по возрастанию. Сети: {"МОНЕТА": [{"names", "withdraw", "deposit", "fee", "ca"}]}
(fee — в монетах; None — неизвестно). Где биржа без ключа сетей не отдаёт — None.
"""

import asyncio
import hashlib
import hmac
import os
import time
import urllib.parse

import aiohttp

TIMEOUT = aiohttp.ClientTimeout(total=15)
DEPTH_TIMEOUT = aiohttp.ClientTimeout(total=8)

TITLES = {"bingx": "BingX", "digifinex": "DigiFinex", "bybit": "Bybit", "bitunix": "Bitunix"}
# Комиссия тейкера на споте, % (стандартная, без скидок).
TAKER_FEE = {"bingx": 0.1, "digifinex": 0.2, "bybit": 0.1, "bitunix": 0.1}
# Состояние последнего запроса цен по бирже — для /ex и /debug.
status = {k: {"ok": False, "pairs": 0, "err": "ещё не запрашивал", "ts": 0.0} for k in TITLES}


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def _book(bids, asks):
    b = sorted(((_f(p), _f(q)) for p, q, *_ in bids or []), key=lambda x: -x[0])
    a = sorted(((_f(p), _f(q)) for p, q, *_ in asks or []), key=lambda x: x[0])
    # Уровень с ценой, но без количества (бывает у BingX/DigiFinex) — не уровень.
    return [x for x in b if x[0] > 0 and x[1] > 0], [x for x in a if x[0] > 0 and x[1] > 0]


async def _get(session, url, timeout=TIMEOUT):
    async with session.get(url, timeout=timeout) as r:
        text = await r.text()
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status} {text[:120].strip()}")
    import json
    return json.loads(text)


# ---------- цены всех пар ----------

async def tickers_bingx(session):
    data = await _get(session, f"https://open-api.bingx.com/openApi/spot/v1/ticker/24hr?timestamp={int(time.time() * 1000)}")
    if data.get("code") not in (0, None):
        raise RuntimeError(f"{data.get('code')} {str(data.get('msg'))[:100]}")
    out = {}
    for t in data.get("data") or []:
        sym = str(t.get("symbol", ""))
        if not sym.endswith("-USDT"):
            continue
        bid, ask = _f(t.get("bidPrice")), _f(t.get("askPrice"))
        if bid > 0 and ask > 0:
            out[sym.replace("-", "")] = {"bid": bid, "ask": ask, "vol": _f(t.get("quoteVolume")),
                                         "bid_qty": _f(t.get("bidQty")) or None, "ask_qty": _f(t.get("askQty")) or None}
    return out


async def tickers_digifinex(session):
    data = await _get(session, "https://openapi.digifinex.com/v3/ticker")
    out = {}
    for t in data.get("ticker") or []:
        sym = str(t.get("symbol", ""))
        if not sym.endswith("_usdt"):
            continue
        bid, ask = _f(t.get("buy")), _f(t.get("sell"))
        if bid > 0 and ask > 0:
            # base_vol у DigiFinex — оборот в валюте котировки (USDT), vol — в монетах.
            out[sym.replace("_", "").upper()] = {"bid": bid, "ask": ask, "vol": _f(t.get("base_vol")),
                                                 "bid_qty": None, "ask_qty": None}
    return out


async def tickers_bybit(session):
    data = await _get(session, "https://api.bybit.com/v5/market/tickers?category=spot")
    if data.get("retCode") not in (0, None):
        raise RuntimeError(f"{data.get('retCode')} {str(data.get('retMsg'))[:100]}")
    out = {}
    for t in (data.get("result") or {}).get("list") or []:
        sym = str(t.get("symbol", ""))
        if not sym.endswith("USDT"):
            continue
        bid, ask = _f(t.get("bid1Price")), _f(t.get("ask1Price"))
        if bid > 0 and ask > 0:
            out[sym] = {"bid": bid, "ask": ask, "vol": _f(t.get("turnover24h")),
                        "bid_qty": _f(t.get("bid1Size")) or None, "ask_qty": _f(t.get("ask1Size")) or None}
    return out


# Bitunix запросом «все цены сразу» не отдаёт — только стакан по одной паре. Поэтому цены собирает фоновый обход:
# все пары по кругу (~10 запросов в сек., круг меньше минуты). Перед сигналом сканер всё равно берёт свежий стакан.
BITUNIX_URL = "https://openapi.bitunix.com/api/spot/v1"
BITUNIX_WORKERS = 4
BITUNIX_GAP = 0.15          # пауза каждого из них между запросами, сек.
BITUNIX_FRESH = 150         # цена старше — не показываем
BITUNIX_VOL_TTL = 3600      # объём за сутки — по часовым свечам, раз в час
_bitunix = {"asked": 0.0, "task": None, "px": {}, "vol": {}, "pairs": [], "pairs_ts": 0.0, "err": None}


async def _bitunix_get(session, path):
    d = await _get(session, BITUNIX_URL + path, DEPTH_TIMEOUT)
    if str(d.get("code")) != "0":
        raise RuntimeError(f"{d.get('code')} {str(d.get('msg'))[:100]}")
    return d.get("data")


def _bitunix_book(d):
    d = d or {}
    return _book([(x.get("price"), x.get("volume")) for x in d.get("bids") or []],
                 [(x.get("price"), x.get("volume")) for x in d.get("asks") or []])


async def _bitunix_pair(session, pair):
    """Обновить одну пару: лучшие цены и (раз в час) оборот за сутки."""
    c, now = _bitunix, time.time()
    if now - c["vol"].get(pair, (0,))[0] > BITUNIX_VOL_TTL:
        rows = await _bitunix_get(session, f"/market/kline?symbol={pair}&interval=60")
        c["vol"][pair] = (now, sum(_f(r.get("volume")) * _f(r.get("close")) for r in (rows or [])[:24]))
    bids, asks = _bitunix_book(await _bitunix_get(session, f"/market/depth?symbol={pair}"))
    if bids and asks:
        c["px"][pair] = (time.time(), {"bid": bids[0][0], "ask": asks[0][0], "vol": c["vol"][pair][1],
                                       "bid_qty": bids[0][1], "ask_qty": asks[0][1]})
    else:
        c["px"].pop(pair, None)


async def _bitunix_loop(session):
    """Обход пар, пока сканер спрашивает цены (биржу выключили в /ex — обход сам остановится)."""
    c = _bitunix
    while time.time() - c["asked"] < 120:
        try:
            if time.time() - c["pairs_ts"] > 3600 or not c["pairs"]:
                rows = await _bitunix_get(session, "/common/coin_pair/list")
                c["pairs"] = [str(r.get("symbol", "")).upper() for r in rows or []
                              if str(r.get("quote")).upper() == "USDT" and str(r.get("isOpen")) == "1"]
                c["pairs_ts"] = time.time()
            queue, bad = list(reversed(c["pairs"])), {"n": 0, "err": None}

            async def worker():
                while queue and bad["n"] < 20 and time.time() - c["asked"] < 120:
                    try:
                        await _bitunix_pair(session, queue.pop())
                        bad["n"] = 0
                    except Exception as e:  # одна пара не ответила — остальные обходим; подряд 20 — биржа недоступна
                        bad.update(n=bad["n"] + 1, err=str(e) or type(e).__name__)
                    await asyncio.sleep(BITUNIX_GAP)

            await asyncio.gather(*[worker() for _ in range(BITUNIX_WORKERS)])
            c["err"] = bad["err"] if bad["n"] >= 20 else None
        except Exception as e:
            c["err"] = str(e) or type(e).__name__
        await asyncio.sleep(30 if c["err"] else 1)


async def tickers_bitunix(session):
    c = _bitunix
    c["asked"] = time.time()
    if c["task"] is None or c["task"].done():
        c["task"] = asyncio.create_task(_bitunix_loop(session))
    out = {p: v for p, (t, v) in list(c["px"].items()) if time.time() - t < BITUNIX_FRESH}
    if not out:
        raise RuntimeError(c["err"] or "собираю цены, первый круг — около минуты")
    return out


TICKERS = {"bingx": tickers_bingx, "digifinex": tickers_digifinex, "bybit": tickers_bybit, "bitunix": tickers_bitunix}


async def tickers(session, ex):
    """Цены биржи или {} при ошибке (ошибка — в status[ex])."""
    try:
        out = await TICKERS[ex](session)
        status[ex].update(ok=True, pairs=len(out), err=None, ts=time.time())
        return out
    except Exception as e:
        msg = str(e) or type(e).__name__
        if "country" in msg.lower() or "403" in msg:
            msg = "биржа не пускает сервер бота (блок по стране / IP)"
        status[ex].update(ok=False, pairs=0, err=msg[:150], ts=time.time())
        return {}


# ---------- стаканы ----------

async def book(session, ex, pair):
    """Стакан по паре «BTCUSDT»: (bids, asks) или None."""
    base = pair[:-4]
    try:
        if ex == "bingx":
            d = await _get(session, f"https://open-api.bingx.com/openApi/spot/v1/market/depth?symbol={base}-USDT&limit=100",
                           DEPTH_TIMEOUT)
            d = d.get("data") or {}
            return _book(d.get("bids"), d.get("asks"))
        if ex == "digifinex":
            d = await _get(session, f"https://openapi.digifinex.com/v3/order_book?symbol={base.lower()}_usdt&limit=100",
                           DEPTH_TIMEOUT)
            return _book(d.get("bids"), d.get("asks"))
        if ex == "bybit":
            d = await _get(session, f"https://api.bybit.com/v5/market/orderbook?category=spot&symbol={pair}&limit=100",
                           DEPTH_TIMEOUT)
            r = d.get("result") or {}
            return _book(r.get("b"), r.get("a"))
        if ex == "bitunix":
            return _bitunix_book(await _bitunix_get(session, f"/market/depth?symbol={pair}"))
    except Exception:
        return None
    return None


# ---------- сети и комиссии вывода ----------

_nets_cache = {"digifinex": {"ts": 0.0, "data": {}}, "bingx": {"ts": 0.0, "data": {}, "err": None},
               "bybit": {"ts": 0.0, "data": {}, "err": None}, "bitunix": {"ts": 0.0, "data": {}}}

# Ключ BingX только на чтение — нужен лишь для сетей, депозита/вывода и комиссий (/arb_key bingx).
BINGX = {"key": os.environ.get("BINGX_API_KEY", "").strip(), "secret": os.environ.get("BINGX_API_SECRET", "").strip(),
         "from": "env" if os.environ.get("BINGX_API_KEY") else None}


def set_bingx_key(key, secret, source):
    BINGX.update(key=(key or "").strip(), secret=(secret or "").strip(), **{"from": source if key else None})
    _nets_cache["bingx"].update(ts=0.0, data={}, err=None)


async def bingx_signed(session, path, params=None, method="GET", raw=False):
    """Подписанный запрос BingX. Параметры (и у POST тоже) — в строке запроса, по алфавиту; подпись HMAC-SHA256
    от той же строки без URL-кодирования (как в ccxt). Ответ — поле data (или сам ответ, если это список)."""
    if not BINGX["key"] or not BINGX["secret"]:
        raise RuntimeError("ключ BingX не задан")
    q = dict(params or {}, timestamp=int(time.time() * 1000), recvWindow=10000)
    items = sorted((k, str(v)) for k, v in q.items() if v is not None)
    to_sign = "&".join(f"{k}={v}" for k, v in items)
    sig = hmac.new(BINGX["secret"].encode(), to_sign.encode(), hashlib.sha256).hexdigest()
    url = f"https://open-api.bingx.com{path}?{urllib.parse.urlencode(items)}&signature={sig}"
    async with session.request(method, url, headers={"X-BX-APIKEY": BINGX["key"]}, timeout=TIMEOUT) as r:
        import json
        text = await r.text()
    try:
        data = json.loads(text)
    except ValueError:
        raise RuntimeError(f"BingX HTTP {r.status}: {text[:150]}")
    if isinstance(data, list):
        return data
    if data.get("code") not in (0, None):
        raise BingxError(data.get("code"), data.get("msg"))
    if r.status >= 400 or ("code" not in data and "data" not in data):
        raise RuntimeError(f"BingX HTTP {r.status}: {text[:150]}")  # не ответ API (страница ошибки, 404 и т.п.)
    return data if raw else data.get("data")


class BingxError(RuntimeError):
    """Биржа BingX ответила отказом (код и текст), а не обрыв связи."""

    def __init__(self, code, msg):
        self.code = code
        super().__init__(f"BingX {code}: {str(msg)[:200]}")


# Ключ Bybit (/arb_key bybit): сети для сигналов, адрес депозита, баланс и продажа. Вывод боту не нужен.
BYBIT = {"key": "", "secret": ""}
BYBIT_URL = os.environ.get("BYBIT_API_URL") or "https://api.bybit.com"


class BybitError(RuntimeError):
    """Bybit ответил отказом (код и текст), а не обрыв связи."""

    def __init__(self, path, code, msg):
        self.code = code
        super().__init__(f"Bybit {path}: {str(msg)[:200]} ({code})")


def set_bybit_key(key, secret):
    BYBIT.update(key=(key or "").strip(), secret=(secret or "").strip())
    _nets_cache["bybit"].update(ts=0.0, data={}, err=None)


async def bybit_req(session, path, params=None, body=None):
    """Запрос Bybit v5 с подписью: HMAC-SHA256(время + ключ + окно + строка запроса | тело JSON). Поле result."""
    import json
    if not BYBIT["key"] or not BYBIT["secret"]:
        raise RuntimeError("ключ Bybit не задан")
    ts, window = str(int(time.time() * 1000)), "10000"
    qs = urllib.parse.urlencode([(k, str(v)) for k, v in (params or {}).items() if v is not None])
    payload = json.dumps(body) if body is not None else qs
    sign = hmac.new(BYBIT["secret"].encode(), (ts + BYBIT["key"] + window + payload).encode(), hashlib.sha256).hexdigest()
    head = {"X-BAPI-API-KEY": BYBIT["key"], "X-BAPI-TIMESTAMP": ts, "X-BAPI-RECV-WINDOW": window,
            "X-BAPI-SIGN": sign, "Content-Type": "application/json"}
    url = BYBIT_URL + path + (f"?{qs}" if qs else "")
    async with session.request("GET" if body is None else "POST", url, headers=head,
                               data=payload if body is not None else None, timeout=TIMEOUT) as r:
        text = await r.text()
    try:
        data = json.loads(text)
    except ValueError:
        raise RuntimeError(f"Bybit {path}: HTTP {r.status}: {text[:120]}")
    if data.get("retCode") != 0:
        raise BybitError(path, data.get("retCode"), data.get("retMsg"))
    return data.get("result") or {}


def bybit_chains(row):
    """Сети монеты из /v5/asset/coin/query-info → общий вид + то, что нужно для депозита ботом."""
    return [{"names": [c.get("chain") or "", c.get("chainType") or ""], "withdraw": str(c.get("chainWithdraw")) == "1",
             "deposit": str(c.get("chainDeposit")) == "1",
             "fee": _f(c.get("withdrawFee")) if c.get("withdrawFee") not in (None, "") else None,
             "ca": c.get("contractAddress") or None, "chain": c.get("chain") or "", "type": c.get("chainType") or "",
             "dep_min": c.get("depositMin") or "0", "conf": int(_f(c.get("confirmation")) or 0)} for c in row.get("chains") or []]


async def nets_bybit(session):
    """Сети Bybit по ключу: {МОНЕТА: [...]} или {} без ключа / при ошибке."""
    c = _nets_cache["bybit"]
    if not BYBIT["key"]:
        return {}
    if time.time() - c["ts"] > NETS_TTL or not c["data"]:
        if time.time() - c.get("try", 0) < 120:
            return c["data"]
        c["try"] = time.time()
        try:
            rows = (await bybit_req(session, "/v5/asset/coin/query-info")).get("rows") or []
            c.update(ts=time.time(), data={str(r.get("coin", "")).upper(): bybit_chains(r) for r in rows}, err=None)
        except Exception as e:
            c.update(err=str(e)[:150])
    return c["data"]


def bingx_net_names(coin, n):
    """Названия сети BingX для сопоставления. В name BingX пишет саму монету (ULTIMA: сети SMART, ULTIMA и BEP20 — и у всех
    name «ULTIMA»): по такому «названию» BEP20 сошла бы за собственную сеть монеты, и вывод ушёл бы не туда."""
    net, name = str(n.get("network") or ""), str(n.get("name") or "")
    return [net, "" if net and name.upper() == str(coin).upper() else name]


async def nets_bingx(session):
    """Сети BingX по ключу (только чтение): {МОНЕТА: [...]} или {} без ключа / при ошибке."""
    c = _nets_cache["bingx"]
    if not BINGX["key"]:
        return {}
    if time.time() - c["ts"] > NETS_TTL or not c["data"]:
        try:
            rows = await bingx_signed(session, "/openApi/wallets/v1/capital/config/getall")
            out = {}
            for coin in rows or []:
                name = str(coin.get("coin", "")).upper()
                out[name] = [{"names": bingx_net_names(name, n),
                              "withdraw": bool(n.get("withdrawEnable")), "deposit": bool(n.get("depositEnable")),
                              "fee": _f(n.get("withdrawFee")) if n.get("withdrawFee") not in (None, "") else None,
                              "ca": n.get("contractAddress") or n.get("contract") or None,
                              # для вывода ботом (BingX → Gate напрямую):
                              "network": n.get("network") or "", "min": n.get("withdrawMin"),
                              "prec": n.get("withdrawPrecision"),
                              "memo": str(n.get("needTagOrMemo")).lower() == "true"}
                             for n in coin.get("networkList") or []]
            if not c["data"]:  # раз за запуск: монеты в своих сетях — по этим кодам сопоставляем сети
                print("[bingx] сети: " + "; ".join(f"{x}: {', '.join(n['network'] for n in out[x])}" for x in
                      ("ULTIMA", "CORE", "TLOS", "THETA", "WAVES", "MINA", "AKT", "XEC") if x in out), flush=True)
            c.update(ts=time.time(), data=out, err=None)
        except Exception as e:
            c.update(ts=time.time() - NETS_TTL + 120, err=str(e)[:150])  # повторим через 2 мин.
    return c["data"]
NETS_TTL = 30 * 60


async def nets_bitunix(session):
    """Сети Bitunix (публично): {МОНЕТА: [...]}; при ошибке — прошлые."""
    c = _nets_cache["bitunix"]
    if time.time() - c["ts"] > NETS_TTL or not c["data"]:
        if time.time() - c.get("try", 0) < 120:
            return c["data"]
        c["try"] = time.time()
        try:
            out = {}
            for r in await _bitunix_get(session, "/common/coin/coin_network/list") or []:
                lst = []
                for n in r.get("networks") or []:
                    chain, ca = str(n.get("chain") or ""), str(n.get("contractAddress") or "")
                    names = [chain, str(n.get("name") or "")]
                    if "_" in chain and not chain.startswith("BTC_"):
                        names.append(chain.split("_")[0])  # BSC_BNB → BSC, BASE_ETH → BASE
                    lst.append({"names": names, "withdraw": str(n.get("withdrawOpen")) == "1",
                                "deposit": str(n.get("depositOpen")) == "1",
                                "fee": _f(n.get("withdrawFee")) if n.get("withdrawFee") not in (None, "") else None,
                                "ca": ca if ca and ca.upper() != "MAIN" else None})
                out[str(r.get("name", "")).upper()] = lst
            c.update(ts=time.time(), data=out)
        except Exception as e:
            print(f"[bitunix] сети: {type(e).__name__} {e}", flush=True)
    return c["data"]


async def nets_digifinex(session, prices):
    """Сети DigiFinex (публично): {МОНЕТА: [...]}. Комиссия бывает в другой монете (у PEPE — в ETH):
    пересчитываем в монеты по ценам DigiFinex (prices — тикеры биржи)."""
    c = _nets_cache["digifinex"]
    if time.time() - c["ts"] > NETS_TTL or not c["data"]:
        try:
            data = await _get(session, "https://openapi.digifinex.com/v3/currencies")
            raw = {}
            for r in data.get("data") or []:
                raw.setdefault(str(r.get("currency", "")).upper(), []).append(r)
            c.update(ts=time.time(), data=raw)
        except Exception:
            c["ts"] = time.time() - NETS_TTL + 120  # повторим через 2 мин.
    out = {}
    for coin, rows in c["data"].items():
        lst = []
        for r in rows:
            chain = str(r.get("chain") or "")
            fee, fcur = r.get("min_withdraw_fee"), str(r.get("withdraw_fee_currency") or coin).upper()
            if fee is not None and fcur != coin:
                pf, pc = (prices.get(f"{fcur}USDT") or {}).get("bid"), (prices.get(f"{coin}USDT") or {}).get("bid")
                fee = _f(fee) * pf / pc if pf and pc else None
            lst.append({"names": [chain] if chain else [coin], "withdraw": r.get("withdraw_status") == 1,
                        "deposit": r.get("deposit_status") == 1, "fee": _f(fee) if fee is not None else None,
                        "ca": None})
        out[coin] = lst
    return out
