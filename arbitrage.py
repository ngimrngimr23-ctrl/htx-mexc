"""
Автоарбитраж СТРОГО в одну сторону: купить на HTX → вывести на СВОЙ кошелёк →
переслать с кошелька на Gate → продать на Gate.

Подключается к основному боту (spread_scanner_bot.py) через setup() + router.

Логика одной сделки (подробно — в /arb_help):
  1. Монета из списка /arb_add, спред (грязный, Gate bid против HTX ask) не
     ниже заданного минимума. Покупка на HTX выкупом ордеров на продажу
     (buy-ioc) по цене не выше той, где спред ещё равен минимуму. На весь
     USDT-баланс, либо (режим «проба») сперва на N$, а после успешного вывода
     пробы — сразу на весь остаток.
  2. Вывод с HTX на свой адрес. Если HTX вернул ошибку — сразу аварийная
     продажа на HTX в ноль. Если заявку принял — через минуту смотрим
     СВОБОДНЫЙ баланс монеты: не обнулился = вывод не прошёл → продажа в ноль.
  3. Ждём монеты на кошельке, пересылаем всё на депозитный адрес Gate.
  4. Ждём зачисления на Gate. Продажа: сразу по ордерам на покупку, пока цена
     даёт минимальный %; остаток — лимиткой в безубыток (или чуть ниже
     ближайшего продавца, если он стоит ниже безубытка), каждые N минут минус
     шаг, до пола. Как только плановую выгоду взять не удалось — спам в
     Telegram каждую секунду до /stop или до полной продажи.

Все ключи — только из переменных окружения.
"""
import asyncio
import base64
import contextlib
import contextvars
import functools
import datetime
import gzip
import hashlib
import html
import hmac
import json
import os
import re
import time
import traceback
import urllib.parse
import uuid
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from types import SimpleNamespace

import aiohttp

import datalog
import daybook
import exchanges
import mina
import signalbot
import scanner_quality
import spreader
from aiogram import F, Router, types
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command, CommandObject
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

router = Router()

# ================= КЛЮЧИ И ОКРУЖЕНИЕ =================
# HTX: ключ с правами Read + Trade + Withdraw, привязанный к IP сервера. На HTX
# обязательно включить вывод только на адреса из адресной книги и добавить туда
# адреса кошельков бота (EVM и Sui) — тогда даже утёкший ключ не выведет чужому.
HTX_API_KEY = (os.environ.get("HTX_API_KEY") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
HTX_API_SECRET = (os.environ.get("HTX_API_SECRET") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
# Gate: достаточно «Спот: торговля» + «Кошелёк: чтение» (адрес депозита, история). Права на вывод НЕ нужны.
GATE_API_KEY = (os.environ.get("GATE_API_KEY") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
GATE_API_SECRET = (os.environ.get("GATE_API_SECRET") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
# MEXC ушла из РФ — торговли там больше нет. Ключ (если задан) нужен только /arb_stats:
# прочитать старые продажи на MEXC, чтобы итоги за месяц не потеряли их.
MEXC_API_KEY = (os.environ.get("MEXC_API_KEY") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
MEXC_API_SECRET = (os.environ.get("MEXC_API_SECRET") or "").strip() or None  # пробел/перенос при вставке в Render ломает ключ
# Кошельки бота: один EVM-ключ на ETH/BNB/Monad (адрес одинаковый) + ключ Sui.
EVM_PRIVATE_KEY = os.environ.get("EVM_PRIVATE_KEY")
SUI_PRIVATE_KEY = os.environ.get("SUI_PRIVATE_KEY")
# Aptos — только для пополнения HTX в USDT (своя пара ключей; без неё — из EVM_PRIVATE_KEY).
APTOS_PRIVATE_KEY = os.environ.get("APTOS_PRIVATE_KEY")
# Кто может управлять автоторговлей: Telegram user id через запятую. Без этой
# переменной команды /arb* не работают вообще — бот торгует реальными деньгами,
# и любой, кто нашёл бота в поиске, не должен иметь к этому доступа.
ADMIN_IDS = {
    int(x) for x in re.findall(r"-?\d+", os.environ.get("ARB_ADMIN_IDS", ""))
}

RPC_URLS = {
    "eth": os.environ.get("ETH_RPC_URL") or "https://ethereum-rpc.publicnode.com",
    "bsc": os.environ.get("BSC_RPC_URL") or "https://bsc-dataseed.bnbchain.org",
    "monad": os.environ.get("MONAD_RPC_URL") or "https://rpc.monad.xyz",
    "base": os.environ.get("BASE_RPC_URL") or "https://mainnet.base.org",
    "sui": os.environ.get("SUI_RPC_URL") or "https://fullnode.mainnet.sui.io:443",
    "waves": os.environ.get("WAVES_NODE_URL") or "https://nodes.wavesnodes.com",
    "egld": os.environ.get("EGLD_GATEWAY_URL") or "https://gateway.multiversx.com",
    "xec": os.environ.get("XEC_CHRONIK_URL") or "https://chronik.e.cash",
    "telos": (os.environ.get("TELOS_NODE_URL") or "https://mainnet.telos.net").rstrip("/"),
    "iost": (os.environ.get("IOST_NODE_URL") or "https://api.iost.io").rstrip("/"),
    "ultima": (os.environ.get("ULTIMA_NODE_URL") or "https://public.ultimachain.network").rstrip("/"),
    # Cosmos Hub: REST (LCD) API ноды, не JSON-RPC.
    "atom": (os.environ.get("COSMOS_REST_URL") or "https://cosmos-rest.publicnode.com").rstrip("/"),
    # BandChain (BAND): тоже Cosmos SDK, REST (LCD) официальной ноды.
    "band": (os.environ.get("BAND_REST_URL") or "https://laozi1.bandchain.org/api").rstrip("/"),
    # XION (монета VERONA — бывший XION, тот же uxion): Cosmos SDK, REST официальной ноды Burnt.
    "verona": (os.environ.get("XION_REST_URL") or "https://api.xion-mainnet-1.burnt.com").rstrip("/"),
    # Akash (AKT): Cosmos SDK, REST ноды ecostake.
    "akt": (os.environ.get("AKASH_REST_URL") or "https://rest-akash.ecostake.com").rstrip("/"),
    "mina": os.environ.get("MINA_GRAPHQL_URL") or "https://api.minascan.io/node/mainnet/v1/graphql",
    "sol": os.environ.get("SOLANA_RPC_URL") or "https://api.mainnet-beta.solana.com",
    "trx": (os.environ.get("TRON_API_URL") or "https://api.trongrid.io").rstrip("/"),
}
# Запасные публичные ноды встроенных EVM-сетей: основная может закрыть доступ серверу бота
# (Cloudflare «Just a moment…», HTTP 403) или упереться в лимит — тогда пробуем их.
RPC_SPARES = {
    "eth": ["https://eth.drpc.org", "https://eth-mainnet.public.blastapi.io", "https://ethereum-rpc.publicnode.com"],
    "bsc": ["https://bsc-dataseed1.defibit.io", "https://bsc.drpc.org", "https://bsc-rpc.publicnode.com",
            "https://bsc-dataseed.bnbchain.org"],
    "base": ["https://base-rpc.publicnode.com", "https://base.drpc.org", "https://mainnet.base.org"],
    "sol": ["https://api.mainnet.solana.com", "https://solana-rpc.publicnode.com",
            "https://api.mainnet-beta.solana.com"],
}
# Запасные ноды по chain id — для сетей, которые бот нашёл сам (Arbitrum, Avalanche…): publicnode,
# например, на квитанции транзакций в Arbitrum отвечает «Archive requests require a personal token».
RPC_SPARES_BY_CHAIN = {
    42161: ["https://arb1.arbitrum.io/rpc", "https://arbitrum.drpc.org", "https://arbitrum-one.public.blastapi.io"],
    43114: ["https://api.avax.network/ext/bc/C/rpc", "https://avalanche.drpc.org",
            "https://avalanche-c-chain-rpc.publicnode.com"],
}
# Ответы ноды, после которых стоит спросить запасную: лимит запросов или «эта нода такое не отдаёт».
_RPC_TRY_SPARE = re.compile(r"limit|rate|too many|-32005|-32001|-32029|personal token|archive|api key|"
                            r"unauthori[sz]ed|not allowed|forbidden|-32052|not available on free", re.I)
NET_TITLES = {"eth": "Ethereum", "bsc": "BNB Chain", "monad": "Monad", "base": "Base", "sui": "Sui", "atom": "Cosmos Hub",
              "sol": "Solana", "trx": "Tron", "waves": "Waves", "egld": "MultiversX", "xec": "eCash",
              "ultima": "Ultima", "band": "BandChain", "verona": "XION (VERONA)", "iost": "IOST", "akt": "Akash", "telos": "Telos (мост в EVM)", "mina": "Mina"}
NATIVE_COIN = {"eth": "ETH", "bsc": "BNB", "monad": "MON", "base": "ETH", "sui": "SUI", "atom": "ATOM", "sol": "SOL", "trx": "TRX",
               "waves": "WAVES", "egld": "EGLD", "xec": "XEC", "ultima": "ULTIMA", "band": "BAND", "verona": "VERONA", "iost": "IOST", "akt": "AKT", "telos": "TLOS", "mina": "MINA"}
BUILTIN_NETS = ("eth", "bsc", "monad", "base", "sui", "atom", "sol", "trx", "waves", "egld", "xec", "ultima", "band", "verona", "iost", "akt", "telos", "mina")
# Как сеть может называться у бирж. Сравниваем по отдельным словам названия
# ("BEP20(BSC)" → BEP20, BSC), а не подстрокой — иначе ETH совпал бы с ETHW.
NET_ALIASES = {
    "eth": {"ERC20", "ETH", "ETHEREUM"},
    "bsc": {"BEP20", "BSC", "BNB SMART CHAIN", "BNBSMARTCHAIN", "BSC20"},
    "monad": {"MONAD", "MON"},
    "base": {"BASE"},
    "sui": {"SUI"},
    "atom": {"ATOM", "COSMOS", "COSMOSHUB"},
    "sol": {"SOL", "SOLANA", "SPL"},
    "trx": {"TRX", "TRON", "TRC20"},
    "waves": {"WAVES"},
    "egld": {"EGLD", "MULTIVERSX", "ELROND"},
    "xec": {"XEC", "ECASH"},
    "ultima": {"ULTIMA"},
    "band": {"BAND", "BAND2", "BANDCHAIN"},
    "verona": {"VERONA", "XION"},
    "iost": {"IOST", "IOST2"},
    "akt": {"AKT", "AKASH", "AKASHNET"},
    "mina": {"MINA", "MINAPROTOCOL"},
    "telos": {"TELOSZERO", "TLOS2", "TLOS", "TELOS"},
}
SUI_NATIVE_TYPE = "0x2::sui::SUI"
# Сеть Theta: адрес тот же, что EVM (0x…, тот же ключ), но THETA — «родная» монета сети, не EVM-токен:
# EVM-интерфейс её не видит, перевод — в родном формате Theta (комиссия 0.3 TFUEL).
THETA_TOKEN = "theta:THETA"
THETA_CHAIN_ID = 361
THETA_RPC = os.environ.get("THETA_RPC", "https://theta-bridge-rpc.thetatoken.org/rpc")
THETA_FEE_WEI = 3 * 10 ** 17  # 0.3 TFUEL — комиссия перевода в сети Theta


# Сети, которые бот знает с самого начала (как добавленные через /arb_net add): ноды проверены по chain id.
PRESET_NETS = {
    "manta": {"rpc": "https://pacific-rpc.manta.network/http",
              "rpcs": ["https://pacific-rpc.manta.network/http", "https://manta-pacific.drpc.org", "https://1rpc.io/manta"],
              "native": "ETH", "aliases": ["MANTA", "MANTAETH", "MANTAPACIFIC"], "chain_id": 169, "title": "Manta Pacific"},
    "core": {"rpc": "https://rpc.coredao.org",
             "rpcs": ["https://rpc.coredao.org", "https://rpcar.coredao.org", "https://core.drpc.org", "https://1116.rpc.thirdweb.com"],
             "native": "CORE", "aliases": ["CORE", "COREDAO"], "chain_id": 1116, "title": "Core"},
}


def add_presets():
    for name, n in PRESET_NETS.items():
        n = arb.setdefault("networks", {}).setdefault(name, dict(n))
        register_net(name, n["rpc"], n["native"], n.get("aliases", []))
        NET_TITLES[name] = PRESET_NETS[name]["title"]


def register_net(name, rpc_url, native, aliases):
    """Добавляет пользовательскую EVM-сеть (/arb_net add) в общие справочники —
    дальше она работает во всех этапах сделки так же, как встроенные."""
    RPC_URLS[name] = rpc_url
    NET_TITLES[name] = name.upper()
    NATIVE_COIN[name] = native.upper()
    NET_ALIASES[name] = _own_aliases(name, aliases)


def _own_aliases(name, aliases):
    """Названия своей сети без слов, которые принадлежат встроенным сетям: у Arbitrum, Scroll, Taiko, Base
    в реестре «сеть» и «газ» = ETH — с ними Ethereum (ERC20) на биржах считался бы этой же сетью."""
    taken = set().union(*(NET_ALIASES[b] for b in BUILTIN_NETS if b != name and b in NET_ALIASES))
    return {a.upper() for a in aliases if a and a.upper() not in taken} | {name.upper()}


def unregister_net(name):
    for table in (RPC_URLS, NET_TITLES, NATIVE_COIN, NET_ALIASES):
        table.pop(name, None)


NET_WORDS = {"bnb": "bsc", "bep20": "bsc", "erc20": "eth", "ethereum": "eth", "mon": "monad",
             "cosmos": "atom", "cosmoshub": "atom", "solana": "sol", "spl": "sol",
             "tron": "trx", "trc20": "trx", "bandchain": "band", "xion": "verona", "akash": "akt"}


def parse_net(word):
    """Слово из команды → код сети или None, если это не сеть."""
    w = str(word or "").lower()
    w = NET_WORDS.get(w, w)
    return w if w in NET_TITLES else None


def net_for_coin(coin):
    """Сеть, у которой эта монета — родная (или сеть называется так же), иначе None."""
    c = coin.upper()
    for net, native in NATIVE_COIN.items():
        if native == c:
            return net
    return parse_net(c)


def nets_list_text():
    return ", ".join(f"<code>{n}</code>" for n in NET_TITLES)

HTX_HOST = "api.huobi.pro"
HTX_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}
TIMEOUT = aiohttp.ClientTimeout(total=15)

# ================= НАСТРОЙКИ АВТОТОРГОВЛИ =================
arb = {
    # «Купить и не выводить»: монета → чистый спред к BingX, от которого покупаем на HTX (/arb_hold). Выводит человек сам.
    "hold": {"TLOS": 1.0},
    "enabled": False,     # /arb on /arb off
    "dry_run": True,      # тестовый режим: только сообщает, что сделал бы
    # "PEPE": {"pct": 3.0, "net": "bsc", "probe": 0, "htx_chain": None, "gate_net": None}
    "coins": {},
    # Свои EVM-сети: "mapo": {"rpc": "https://...", "native": "MAPO", "aliases": ["MAPO", "MAP"]}
    "networks": {},
    "step_pct": 0.3,       # шаг снижения лимитки на Gate, % от безубытка
    "step_sec": 120,       # как часто снижать, сек
    "floor_pct": 1.2,      # ниже безубытка минус этот % не опускаемся
    "check_sec": 60,       # через сколько после заявки на вывод смотреть баланс HTX
    "spam_sec": 1.0,       # период спама при аварии
    "poll_sec": 1.0,       # как часто проверять спред по монетам из списка (/arb_set poll)
    # Учитывать стакан Gate при покупке: брать на HTX только столько, сколько на
    # Gate сейчас покупают с нужным %, а не ориентироваться на одну лучшую цену.
    "book_depth": True,
    # С какой суммы купленного сразу выводить партию, не снимая ордер (/arb_set batch).
    "batch_usd": 15.0,
    # Монеты, на которые бот временно «забил» после /stop аварии: {монета: до_когда}.
    "paused": {},
    # Пополнение HTX с кошелька бота: если USDT на HTX меньше topup_usd — перевести
    # недостающее из сетей TOPUP_NETS (0 — выключено). /arb_set topup 600
    "topup_usd": 600.0,
    # Цепочка USDT в сети Arbitrum: Gate (накопилось от gate_sweep_min) → промежуточный кошелёк
    # (ключ: /arb_key relay) → кошелёк бота → HTX (обычное пополнение /arb_set topup).
    # Включается, когда задан ключ промежуточного кошелька; /arb_set sweep off|on|700.
    "gate_sweep": False,
    "gate_sweep_min": 700.0,
    # USDT с Bybit (выручка продаж) → сеть Aptos → кошелёк бота в Aptos → HTX (обычное пополнение).
    # Выводим весь остаток, когда накопилось от by_sweep_min. /arb_money bybit 50 | off
    "by_sweep": True,
    # BingX: выручка от продаж там → Aptos-кошелёк промежуточного → кошелёк бота → HTX. /arb_money bingx 600 | off
    "bx_sweep": True,
    "bx_sweep_min": 600.0,
    "bx_keep": 0.0,  # сколько USDT держать на BingX для покупок там: не выводим и пополняем с кошелька бота (0 — не держать)
    "by_sweep_min": 10.0,
    "by_arb_min": 300.0,    # Aptos на Bybit закрыт — выводим в Arbitrum на кошелёк бота, но от такой суммы: комиссия там больше
    # Автоарбитраж всего рынка (/arb_auto): монету из сигнала сканера HTX→Gate бот берёт сам,
    # если она халяль, контракт на HTX и Gate совпал, сеть поддерживается и рынок (@SpreaderApp)
    # подтверждает цену. auto_net_pct — мин. ЧИСТЫЙ спред (после торговых комиссий и вывода).
    "auto_on": False,
    "auto_net_pct": 3.0,
    # Заявки первыми среди покупателей на HTX (/arb_set ambush on). «Пустые» монеты (большой разрыв
    # бид/аск, HTX не даёт купить у продавцов дороже своего потолка) — маленькие заявки по
    # amb_small_usd, до amb_small_max штук; «живые» (разрыв меньше live_gap_pct) — на сумму, которую
    # Gate купит с процентом монеты, до amb_live_max. Купленное — в отложенные, дальше обычный
    # вывод и продажа. Выводим сразу, как только комиссия вывода не больше amb_wd_share % прибыли купленного.
    "ambush_on": False,
    "amb_small_usd": 45.0,
    "amb_small_max": 6,
    "amb_live_max": 4,
    # Дорогой вывод: копить начинаем, только если сразу берём не меньше этой доли (%) суммы, выгодной для вывода; 0 — любую.
    "fast": True,            # следить за ценами HTX потоком и покупать, не дожидаясь прохода (/arb_set fast)
    "accum_from": 50.0,
    "amb_live_usd": 200.0,
    "mexc_check": False,    # сверка с MEXC перед покупкой — выключена, хватает медианы рынка (/arb_set mexc on|off)  # «живая» заявка (и ⚡) — не больше стольких $ (/arb_set liveusd 200)
    "live_gap_pct": 15.0,
    "spike_pct": 6.0,       # рывок на Gate: рост от стольких % за минуту — нужен спред больше (0 — выключено)
    "range_share": 20.0,    # размах цены на Gate за час: нужен спред от этой доли размаха (сверх 2.5%); 0 — выключено
    # Монета на Gate выросла — нужен чистый спред от этой доли роста, %; 0 — выключено. За час — рост от 5%, за 4 часа — от 10%.
    # slow — медленные сети (SPIKE_SLOW_NETS): монеты едут 1–2 часа, откат успевает стать глубже.
    "rise_share": 30.0,
    "rise4_share": 25.0,
    "riseslow_share": 50.0,
    "rise4slow_share": 30.0,
    # За 8 часов — рост от 15%, за сутки — от 20%: памп давно кончился, но цена ещё сползает (MINA 31.12).
    "rise8_share": 15.0,
    "rise24_share": 5.0,
    "rise8slow_share": 20.0,
    "rise24slow_share": 10.0,
    # За 2–7 дней: 2–4 дня — рост от 30%, 5–7 дней — от 50%. Чем старше памп, тем меньше он мешает.
    "rise48_share": 4.0, "rise72_share": 3.0, "rise96_share": 2.0, "rise120_share": 2.0, "rise144_share": 1.0, "rise168_share": 1.0,
    "rise48slow_share": 10.0, "rise72slow_share": 7.0, "rise96slow_share": 5.0, "rise120slow_share": 3.0,
    "rise144slow_share": 3.0, "rise168slow_share": 3.0,
    "band_pct": 15.0,
    "amb_wd_share": 15.0,
    "wd_share_trx": 25.0,   # то же для сети Tron: комиссия сети там дорогая (/arb_set fastwdtrx 25)
    "ambush": {},
    # Отказ «дорого только на Gate» с кнопкой ⚡: реальный спред чистыми от стольких % — сообщение как
    # сигнал (пауза /cd), ниже — не пишем (видно в /arb). /arb_set forcemin 0.9
    "force_note_min_pct": 0.9,
    # Биржи для сверки цены (/arb_markets): ключи вроде binance, okx; пусто — весь рынок.
    "auto_markets": [],
    # Насколько медиана по рынку может быть ниже Gate — в % ОТ СПРЕДА HTX→Gate (/arb_markets pct 50).
    # 50 — половина спреда: при спреде 6% медиана может быть дешевле Gate не больше чем на 3%.
    "auto_median_share": 50.0,
    # Куплено на HTX, но не выведено (вывод не окупался): {монета: {"qty", "cost"}}.
    # Следующая сделка по монете начинает с этого остатка и выводит всё разом.
    "carry": {},
    # Накопленное на HTX бот сам продаёт там же по цене Gate (не ниже закупки с комиссиями). /arb_set htxsell on | off
    "carry_htx_sell": True,
    "carry_sell": {},       # монета → наш ордер на продажу накопленного на HTX
}



def net_pct(qty, cost, fee_qty, gate_bid):
    """Выгода партии в % ЧИСТЫМИ — после комиссии вывода с HTX (в монетах):
    на Gate дойдёт qty − fee_qty монет, продать их можно по gate_bid."""
    if qty <= 0 or cost <= 0:
        return None
    return ((qty - fee_qty) * gate_bid - cost) / cost * 100


def fee_extra_pct(fee_qty, gate_bid, batch_cost):
    """Сколько % спреда съест комиссия вывода, размазанная на партию batch_cost $."""
    if batch_cost <= 0:
        return Decimal(10) ** 6
    extra = fee_qty * gate_bid / batch_cost * 100
    # Мизерная комиссия (< 0.01%) порог не двигает: иначе спред ровно на пороге
    # отклонялся бы из-за тысячных долей цента.
    return extra if extra >= Decimal("0.01") else Decimal(0)

# Сделки по монетам: {монета: сделка}. Покупать может только одна (весь USDT в
# ней), остальные в это время доводят свои партии до продажи.
deals = {}
rescues = []      # аварийные продажи на HTX (вывод не прошёл)
alarms = {}       # id -> {"text": str, "acked": bool}


class _Ctx:
    halal = None     # халяль-проверка (ставит сканер), см. halal.py
    spreader = None  # цены по биржам через @SpreaderApp, см. spreader.py
    bot = None
    session_getter = None
    redis = None
    chat_get = None
    chat_set = None
    clear_ask = staticmethod(lambda chat_id: None)  # забыть, какое значение ждали (ставит panel)


ctx = _Ctx()


def setup(bot, session_getter, redis_cmd, chat_get, chat_set):
    ctx.bot = bot
    ctx.session_getter = session_getter
    ctx.redis = redis_cmd
    ctx.chat_get = chat_get
    ctx.chat_set = chat_set
    datalog.log.setup(redis_cmd)


def http():
    return ctx.session_getter()


# Event loop держит на задачи только слабые ссылки — без этого набора сделку
# посреди выполнения мог бы убить сборщик мусора.
_tasks = set()


# Остановка (обновление, перезапуск): отправку монет и покупку, которые уже начались, доводим до ответа — убитая
# посередине пересылка WAVES 23.12 потеряла партию и время отправки. Новых в это время не начинаем.
_stopping = {"on": False}
_sending = set()


class sending:
    """with sending("что"): — перевод, который нельзя обрывать."""
    def __init__(self, what):
        self.what = (what, uuid.uuid4().hex)

    def __enter__(self):
        _sending.add(self.what)

    def __exit__(self, *_):
        _sending.discard(self.what)


async def quiet_stop(timeout=70):
    _stopping["on"] = True
    end = time.time() + timeout
    busy = lambda: _sending or any(d.get("ioc") for d in deals.values())
    if busy():
        print(f"[arb] остановка: жду {', '.join(w for w, _ in _sending) or 'ответ биржи на покупку'}", flush=True)
    while busy() and time.time() < end:
        await asyncio.sleep(0.2)
    while _notify_q is not None and (not _notify_q.empty() or _notify_busy["on"]) and time.time() < end:
        await asyncio.sleep(0.2)


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


class ExchangeError(Exception):
    pass


class NetworkMissing(ExchangeError):
    """Нужной сети у монеты на бирже просто нет — не ошибка, а повод пропустить монету."""


class CoinNotOnGate(NetworkMissing):
    """Монеты с таким тикером (или её пары к USDT) на Gate нет — добавлять её в список бессмысленно."""


class ContractMismatch(ExchangeError):
    """Контракты на HTX и Gate разные — это две разные монеты с одним тикером."""


# ================= ЧИСЛА =================

def D(x):
    return Decimal(str(x))


def clamp_qty(info, qty, price, side="buy"):
    """Количество под лимиты HTX на один ордер: не больше max монет и max суммы (остальное — следующим ордером)."""
    mq = info.get("max_buy_qty" if side == "buy" else "max_sell_qty")
    if mq:
        qty = min(qty, mq)
    mv = info.get("max_value")
    if mv and price and price > 0:
        qty = min(qty, mv / D(str(price)))
    return round_down(qty, info["step"])


def step_of(decimals):
    return Decimal(1).scaleb(-int(decimals))


def round_down(x, step):
    step = D(step)
    return (D(x) / step).to_integral_value(rounding=ROUND_DOWN) * step


def round_up(x, step):
    step = D(step)
    return (D(x) / step).to_integral_value(rounding=ROUND_UP) * step


def dstr(x):
    """Decimal → строка без экспоненты (биржи не понимают 1E-8)."""
    s = format(D(x), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def fmt(x, digits=8):
    try:
        x = float(x)
    except Exception:
        return str(x)
    if x == 0:
        return "0"
    if abs(x) >= 1:
        return f"{x:,.4f}".rstrip("0").rstrip(".")
    return f"{x:.{digits}f}".rstrip("0").rstrip(".")


def net_tokens(name):
    """'BNB Smart Chain(BEP20)' → {'BNB', 'SMART', 'CHAIN', 'BEP20', 'BNBSMARTCHAIN'}."""
    words = re.findall(r"[A-Z0-9]+", str(name or "").upper())
    return set(words) | {"".join(words)}


def matches_net(net, *names):
    aliases = NET_ALIASES[net]
    return any(net_tokens(n) & aliases for n in names if n)


# ================= HTX =================

def _htx_signed_query(method, path, params=None):
    p = {k: str(v) for k, v in (params or {}).items()}
    p.update({
        "AccessKeyId": HTX_API_KEY,
        "SignatureMethod": "HmacSHA256",
        "SignatureVersion": "2",
        "Timestamp": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
    })
    query = urllib.parse.urlencode(sorted(p.items()), quote_via=urllib.parse.quote)
    payload = f"{method}\n{HTX_HOST}\n{path}\n{query}"
    sig = base64.b64encode(
        hmac.new(HTX_API_SECRET.encode(), payload.encode(), hashlib.sha256).digest()
    ).decode()
    return f"{query}&Signature={urllib.parse.quote(sig, safe='')}"


async def htx_req(method, path, params=None, body=None, signed=True):
    if signed:
        if not HTX_API_KEY or not HTX_API_SECRET:
            raise ExchangeError("не заданы HTX_API_KEY / HTX_API_SECRET")
        query = _htx_signed_query(method, path, params if method == "GET" else None)
    else:
        query = urllib.parse.urlencode(params or {})
    url = f"https://{HTX_HOST}{path}" + (f"?{query}" if query else "")
    headers = dict(HTX_HEADERS)
    kwargs = {}
    if method == "POST":
        headers["Content-Type"] = "application/json"
        kwargs["data"] = json.dumps(body or {})
    async with http().request(method, url, headers=headers, timeout=TIMEOUT, **kwargs) as r:
        text = await r.text()
    try:
        data = json.loads(text)
    except Exception:
        raise ExchangeError(f"HTX {path}: HTTP {r.status} {text[:200]}")
    if data.get("status") == "error" or ("code" in data and data.get("code") not in (200, "200")):
        code = data.get("err-code") or data.get("code")
        msg = data.get("err-msg") or data.get("message")
        raise ExchangeError(f"HTX {path}: {msg} ({code})")
    if "tick" in data:
        return data["tick"]
    return data.get("data")


_htx_account_id = None


async def htx_account_id():
    global _htx_account_id
    if _htx_account_id is None:
        accounts = await htx_req("GET", "/v1/account/accounts")
        spot = [a for a in accounts or [] if a.get("type") == "spot"]
        if not spot:
            raise ExchangeError("HTX: не найден spot-аккаунт")
        _htx_account_id = spot[0]["id"]
    return _htx_account_id


async def htx_balance(currency):
    """(свободно, заморожено) по валюте на спотовом аккаунте HTX."""
    acc = await htx_account_id()
    data = await htx_req("GET", f"/v1/account/accounts/{acc}/balance")
    free, frozen = D(0), D(0)
    for item in (data or {}).get("list", []):
        if item.get("currency") != currency.lower():
            continue
        if item.get("type") == "trade":
            free += D(item.get("balance") or 0)
        elif item.get("type") == "frozen":
            frozen += D(item.get("balance") or 0)
    if currency.lower() == "usdt":
        datalog.log.state["usdt"] = float(free)  # для эпизодов: сколько было денег на HTX
    return free, frozen


_htx_sym_cache = {}


async def htx_symbol(sym):
    """Точности пары HTX: шаг цены, шаг количества, мин. сумма ордера."""
    sym = sym.lower()
    if sym in _htx_sym_cache:
        return _htx_sym_cache[sym]
    info = None
    try:
        data = await htx_req("GET", "/v1/settings/common/market-symbols",
                             {"symbols": sym}, signed=False)
        row = (data or [None])[0]
        if row:
            info = {
                "tick": step_of(row["pp"]),
                "step": step_of(row["ap"]),
                "min_value": D(row.get("minov") or 1),
                "min_qty": D(row.get("lominoa") or row.get("minoa") or 0),
                # Больше этого HTX не примет в одном лимитном ордере (MOVR: 606 шт., «order-limitorder-amount-max-error»).
                "max_buy_qty": D(str(row.get("lomaxba") or row.get("lomaxoa") or row.get("maxoa") or 0)) or None,
                "max_sell_qty": D(str(row.get("lomaxsa") or row.get("lomaxoa") or row.get("maxoa") or 0)) or None,
                "max_value": D(str(row.get("maxov") or 0)) or None,
                "band": D(str(row.get("blmlt") or 0)) or None,  # во сколько раз дороже рынка можно купить
            }
    except Exception:
        info = None
    if info is None:
        data = await htx_req("GET", "/v1/common/symbols", signed=False)
        row = next((s for s in data or [] if s.get("symbol") == sym), None)
        if not row:
            raise ExchangeError(f"HTX: пара {sym} не найдена")
        info = {
            "tick": step_of(row["price-precision"]),
            "step": step_of(row["amount-precision"]),
            "min_value": D(row.get("min-order-value") or 1),
            "min_qty": D(row.get("limit-order-min-order-amt") or row.get("min-order-amt") or 0),
            "max_buy_qty": D(str(row.get("limit-order-max-buy-amt") or row.get("limit-order-max-order-amt") or 0)) or None,
            "max_sell_qty": D(str(row.get("limit-order-max-sell-amt") or row.get("limit-order-max-order-amt") or 0)) or None,
            "max_value": D(str(row.get("max-order-value") or 0)) or None,
        }
    _htx_sym_cache[sym] = info
    return info


_seen_px = {}  # (биржа, пара) → (когда, лучший покупатель, лучший продавец): цены для строки в уведомлениях


def _seen_book(ex, pair, bids, asks):
    _seen_px[(ex, pair)] = (time.time(), bids[0][0] if bids else None, asks[0][0] if asks else None)


async def htx_depth(sym):
    tick = await htx_req("GET", "/market/depth",
                         {"symbol": sym.lower(), "type": "step0"}, signed=False)
    asks = [(D(p), D(q)) for p, q in (tick or {}).get("asks", [])]
    bids = [(D(p), D(q)) for p, q in (tick or {}).get("bids", [])]
    _seen_book("htx", sym.lower(), bids, asks)
    return bids, asks


_my_asks_cache = {}


async def htx_my_asks(sym, ttl=3):
    """Наши открытые ордера на продажу по паре на HTX: {цена: остаток}. Кэш ttl сек."""
    hit = _my_asks_cache.get(sym)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    rows = await htx_req("GET", "/v1/order/openOrders", {
        "account-id": str(await htx_account_id()), "symbol": sym.lower(), "side": "sell", "size": 500}) or []
    mine = {}
    for o in rows:
        left = D(str(o.get("amount") or 0)) - D(str(o.get("filled-amount") or o.get("field-amount") or 0))
        if left > 0:
            p = D(str(o.get("price") or 0)).normalize()
            mine[p] = mine.get(p, D(0)) + left
    _my_asks_cache[sym] = (time.time(), mine)
    return mine


async def without_my_asks(sym, asks, ttl=3):
    """Стакан продавцов HTX, у которых можно купить, не задев НАШИ ордера на продажу:
    только цены строго ниже нашего самого дешёвого ордера. Ордер «исполнить сразу»
    с ценой P сводится со всеми продавцами до P — в том числе с нашим, если он
    дешевле или на той же цене раньше в очереди. Если свои ордера узнать не
    удалось — считаем, что их нет (как раньше)."""
    try:
        mine = await htx_my_asks(sym, ttl)
    except Exception:
        return asks
    if not mine:
        return asks
    cut = min(mine)
    return [(p, q) for p, q in asks if D(p) < cut]


htx_caps = {}   # пара HTX → (когда, потолок цены покупки из отказа HTX «Buy price cannot be higher than X», посл. цена)
htx_last = {}   # пара HTX (BTCUSDT) → последняя цена сделки (ставит сканер раз в несколько секунд)


HARD_BAND = D("1.3")    # дороже последней цены ×1.3 HTX купить не даёт (на деле потолок ~+10–25%; есть пары до ×2.5)
CAP_KEEP_SEC = 6 * 3600


def _pair_band(hpair):
    """Во сколько раз дороже последней сделки HTX даёт купить пару (blmlt, обычно 1.1). None — не знаем. По данным
    14–24.12: из 300 ордеров «купить сразу» выше этой границы не исполнился ни один."""
    band = (_htx_sym_cache.get(hpair.lower()) or {}).get("band")
    return band if band and band > 1 else None


def exact_cap(hpair):
    """Потолок покупки на HTX, выше которого ордер точно не исполнится (None — неизвестен): названный самой HTX —
    2 мин. или пока последняя цена пары не сменилась (по ней HTX его и считает); без него — последняя цена × лимит пары
    (blmlt), а если он неизвестен — ×1.3.
    Так «пустая» монета с одиноким дорогим продавцом (VERONA: 269 покупок на 0) не выглядит как «есть продавцы»."""
    hit, last = htx_caps.get(hpair.lower()), htx_last.get(hpair.upper())
    if hit:
        age = time.time() - hit[0]
        if age < 120 or (len(hit) > 2 and hit[2] and hit[2] == last and age < CAP_KEEP_SEC):
            return hit[1]
    if last:
        return D(str(last)) * (_pair_band(hpair) or HARD_BAND)
    return None


def _named_cap(hpair):
    """Потолок, названный самой HTX, ещё действует."""
    hit = htx_caps.get(hpair.lower())
    return bool(hit) and exact_cap(hpair) == hit[1]


def band_cap(hpair):
    """Потолок цены покупки на HTX: точный — из недавнего отказа биржи, иначе последняя цена + band_pct%.
    None — неизвестен."""
    cap, last = exact_cap(hpair), htx_last.get(hpair.upper())
    if not last:
        return cap
    if _named_cap(hpair) or _pair_band(hpair):
        return cap
    return min(cap, D(str(last)) * (1 + D(str(arb.get("band_pct", 15))) / 100))


async def htx_place(sym, order_type, amount, price=None, client_id=None, out=None):
    """out (dict) — сюда пишутся цена и client-order-id, с которыми ордер реально ушёл
    (после прижатия к потолку HTX они другие)."""
    out = {} if out is None else out
    body = {
        "account-id": str(await htx_account_id()),
        "symbol": sym.lower(),
        "type": order_type,
        "amount": dstr(amount),
        "source": "spot-api",
    }
    if client_id:
        body["client-order-id"] = client_id  # по нему найдём ордер, если ответ на постановку не дошёл
    if price is not None:
        body["price"] = dstr(price)
    out["price"], out["cid"] = (D(price) if price is not None else None), client_id
    try:
        return str(await htx_req("POST", "/v1/order/orders/place", body=body))
    except ExchangeError as e:
        # Защита цены HTX: лимитка не дальше определённой полосы от рынка («Buy price
        # cannot be higher than 0.3671»). Прижимаем цену к границе и пробуем ещё раз:
        # покупка дешевле / продажа дороже только лучше, просто исполнится меньше.
        m = re.search(r"(higher|lower) than ([0-9]+(?:\.[0-9]+)?)", str(e))
        if price is None or not m or "price-m" not in str(e):
            raise
        limit = D(m.group(2))
        if m.group(1) == "higher":
            htx_caps[sym.lower()] = (time.time(), limit, htx_last.get(sym.upper()))  # потолок покупки — для заявок и чтобы не долбить
        if (m.group(1) == "higher" and limit >= D(price)) or (m.group(1) == "lower" and limit <= D(price)):
            raise
        body["price"] = dstr(limit)
        out["price"] = limit
        if client_id:
            # Новый id: отклонённый ордер мог «занять» прежний client-order-id.
            out["cid"] = body["client-order-id"] = client_id[:40] + "r"
        return str(await htx_req("POST", "/v1/order/orders/place", body=body))


async def htx_order(order_id):
    o = await htx_req("GET", f"/v1/order/orders/{order_id}")
    filled = D(o.get("filled-amount", o.get("field-amount")) or 0)
    cash = D(o.get("filled-cash-amount", o.get("field-cash-amount")) or 0)
    return {"state": o.get("state"), "filled": filled, "cash": cash}


async def htx_cancel(order_id):
    try:
        await htx_req("POST", f"/v1/order/orders/{order_id}/submitcancel")
    except ExchangeError:
        pass  # уже исполнен/отменён


HTX_FINAL = ("filled", "partial-canceled", "canceled")


async def htx_wait_final(order_id, timeout=15):
    deadline = time.time() + timeout
    while True:
        o = await htx_order(order_id)
        if o["state"] in HTX_FINAL or time.time() > deadline:
            return o
        await asyncio.sleep(1)


_htx_chains_cache = {}


async def htx_chains(coin):
    """Сети монеты на HTX (кэш 60 сек — статус вывода должен быть свежим)."""
    hit = _htx_chains_cache.get(coin)
    if hit and time.time() - hit[0] < 60:
        return hit[1]
    data = await htx_req("GET", "/v2/reference/currencies",
                         {"currency": coin.lower()}, signed=False)
    # Берём строго свою монету: на неизвестный тикер HTX может ответить чужими.
    item = next((x for x in data or [] if str(x.get("currency", "")).lower() == coin.lower()), None)
    chains = item.get("chains", []) if item else []
    _htx_chains_cache[coin] = (time.time(), chains)
    return chains


_htx_ca_cache = {}


async def htx_v1_row(coin, chain):
    """Строка сети из второго источника HTX (/v1/settings/common/chains):
    ca — контракт, we/de — вывод/ввод включены, withdraw-desc — причина
    приостановки. Кэш 60 сек. {} если HTX не ответил."""
    key = (coin.lower(), chain.get("chain"))
    hit = _htx_ca_cache.get(key)
    if hit and time.time() - hit[0] < 60:
        return hit[1]
    found = {}
    try:
        rows = await htx_req("GET", "/v1/settings/common/chains",
                             {"currency": coin.lower()}, signed=False)
        found = next((r for r in rows or [] if r.get("chain") == chain.get("chain")), {}) or {}
    except Exception as e:
        print(f"[arb] HTX chains {coin}: {e}", flush=True)
    _htx_ca_cache[key] = (time.time(), found)
    return found


async def htx_contract(coin, chain):
    """Адрес контракта монеты в сети на HTX или None, если HTX его не отдал."""
    row = await htx_v1_row(coin, chain)
    ca = str(row.get("ca") or row.get("contractAddress") or chain.get("contractAddress") or chain.get("ca") or "").strip()
    # Вместо контракта HTX иногда пишет имя сети («MANTA», «theta1», «TelosZero») — это «не отдала», а не другой контракт.
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,14}", ca) and not ca.startswith("0x"):
        return None
    return ca or None


def v1_closed(v):
    """True, если флаг второго источника HTX явно говорит «выключено»."""
    return v is not None and v != "" and str(v).strip().lower() in ("false", "0", "no", "off")


def norm_contract(x):
    """Приводит адреса к одному виду: регистр EVM не важен, у Sui 0x2 == 0x000…02,
    Tron в hex (41…) == Tron в base58 (T…)."""
    raw = str(x or "").strip()
    m = re.fullmatch(r"(?:0x)?(41[0-9a-fA-F]{40})", raw)
    if m:
        return _b58check(bytes.fromhex(m.group(1)))
    if re.fullmatch(r"T[1-9A-HJ-NP-Za-km-z]{33}", raw) or (len(raw) >= 32 and not raw.startswith("0x")):
        return raw  # base58 (Tron/Solana): регистр значим
    x = raw.lower()
    addr, sep, rest = x.partition("::")
    if addr.startswith("0x"):
        addr = "0x" + (addr[2:].lstrip("0") or "0")
    return addr + sep + rest


def htx_chain_fee(chain):
    ftype = chain.get("withdrawFeeType")
    try:
        if ftype == "fixed":
            return D(chain.get("transactFeeWithdraw") or 0)
        if ftype in ("circulated", "ratio"):
            return D(chain.get("minTransactFeeWithdraw") or 0)
    except Exception:
        pass
    return D(0)


async def htx_withdraw(address, coin, amount, chain_code, fee):
    body = {
        "address": address,
        "currency": coin.lower(),
        "amount": dstr(amount),
        "chain": chain_code,
    }
    if fee:
        body["fee"] = dstr(fee)
    return await htx_req("POST", "/v1/dw/withdraw/api/create", body=body)


HTX_WD_BAD = {"reject", "wallet-reject", "repealed", "failed", "canceled", "confirm-error", "verify-reject"}


async def htx_wd_find(coin, since=0, amount=None, wid=None):
    """Вывод в истории HTX: по номеру или по времени и сумме. (номер, отклонён ли) или None — такого нет."""
    rows = await htx_req("GET", "/v1/query/deposit-withdraw",
                         {"type": "withdraw", "currency": coin.lower(), "size": 50, "direct": "next"}) or []
    for x in rows:
        if (str(x.get("id")) == str(wid) if wid is not None else
                x.get("created-at", 0) / 1000 >= since - 10 and abs(D(str(x.get("amount") or 0)) - D(amount)) <= D(amount) * D("0.001")):
            return str(x.get("id")), str(x.get("state", "")).lower() in HTX_WD_BAD
    return None


# ================= GATE =================
# Биржа продажи. API v4: подпись HMAC-SHA512 от «метод\nпуть\nзапрос\nsha512(тело)\nвремя».

GATE_KEY_SOURCE = {"from": "env" if GATE_API_KEY else None}


def set_gate_key(key, secret, source):
    """Ключ Gate из команды /arb_key (хранится в Upstash) — важнее переменных окружения:
    его задали позже и руками."""
    global GATE_API_KEY, GATE_API_SECRET
    GATE_API_KEY, GATE_API_SECRET = (key or None), (secret or None)
    GATE_KEY_SOURCE["from"] = source if key else None
    _gate_mode["ts"] = 0.0  # режим счёта — перепроверить уже с новым ключом
    _gate_mode["unified"] = None


GATE_HOST = "https://api.gateio.ws"
GATE_PREFIX = "/api/v4"
_gate_clock = {"offset": 0.0}


def gsym(coin):
    """Пара монеты к USDT на Gate: PEPE → PEPE_USDT."""
    return f"{str(coin).upper()}_USDT"


async def gate_sync_clock():
    """Поправка на расхождение часов сервера бота и Gate (ошибка REQUEST_EXPIRED)."""
    t0 = time.time()
    async with http().get(f"{GATE_HOST}{GATE_PREFIX}/spot/time", timeout=TIMEOUT) as r:
        data = json.loads(await r.text())
    t1 = time.time()
    _gate_clock["offset"] = int(data["server_time"]) / 1000 - (t0 + t1) / 2


async def gate_req(method, path, params=None, body=None, signed=True):
    try:
        return await _gate_req(method, path, params, body, signed)
    except ExchangeError as e:
        if not signed or "REQUEST_EXPIRED" not in str(e):
            raise
        await gate_sync_clock()  # часы разошлись — подстраиваемся и повторяем один раз
        return await _gate_req(method, path, params, body, signed)


async def _gate_req(method, path, params=None, body=None, signed=True):
    query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v is not None})
    payload = json.dumps(body) if body is not None else ""
    url = f"{GATE_HOST}{GATE_PREFIX}{path}" + (f"?{query}" if query else "")
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if signed:
        if not GATE_API_KEY or not GATE_API_SECRET:
            raise ExchangeError("Gate: не заданы GATE_API_KEY / GATE_API_SECRET")
        ts = str(int(time.time() + _gate_clock["offset"]))
        sign_str = "\n".join([method, GATE_PREFIX + path, urllib.parse.unquote_plus(query),
                              hashlib.sha512(payload.encode()).hexdigest(), ts])
        headers.update({"KEY": GATE_API_KEY, "Timestamp": ts,
                        "SIGN": hmac.new(GATE_API_SECRET.encode(), sign_str.encode(), hashlib.sha512).hexdigest()})
    async with http().request(method, url, headers=headers, data=payload or None, timeout=TIMEOUT) as r:
        text = await r.text()
        status = r.status
    try:
        data = json.loads(text) if text.strip() else None
    except Exception:
        raise ExchangeError(f"Gate {path}: HTTP {status} {text[:200]}")
    if status >= 400 or (isinstance(data, dict) and data.get("label")):
        msg = (data.get("message") or data.get("detail")) if isinstance(data, dict) else text[:200]
        label = data.get("label") if isinstance(data, dict) else None
        raise ExchangeError(f"Gate {path}: {msg} ({label or status})")
    return data


# ================= БИРЖА ПРОДАЖИ: Gate, Bybit или BingX =================
#
# Сделка продаёт там, где записано в d["venue"] (выбирается при старте: /arb_sell, arb["sell_ex"]). Весь код сделки
# зовёт функции gate_* — внутри сделки с venue="bybit" они выполняются на Bybit (by_*), с venue="bingx" — на BingX (bxs_*), а в её сообщениях вместо
# Gate пишется Bybit. Вне сделок (статистика, цепочка USDT, комиссии сети) — всегда Gate.

VENUE = contextvars.ContextVar("venue", default=None)
BY_TEST_USD = 20  # первая отправка монеты на Bybit — не больше: проверяем, что депозит с кошелька бота зачисляется


V_TITLE = {"gate": "Gate", "bybit": "Bybit", "bingx": "BingX"}


def venue_title(v):
    return V_TITLE.get(v or "gate", "Gate")


def venue_key(v):
    """Есть ли ключ биржи продажи (у Gate ключ обязателен всегда)."""
    return bool({"bybit": exchanges.BYBIT, "bingx": exchanges.BINGX}[v]["key"]) if v in ("bybit", "bingx") else True


@contextlib.contextmanager
def in_venue(v):
    token = VENUE.set(v)
    try:
        yield
    finally:
        VENUE.reset(token)


def by_ready(coin, venue="bybit"):
    """Депозит монеты с кошелька бота на Bybit / BingX уже зачислялся. На BingX хватает любой монеты той же сети, на Bybit
    для монет из сигналов HTX → Bybit — любой монеты вообще (как в pick_venue): путь уже проверен, а контракт самой
    монеты сверяется перед покупкой."""
    cfg = arb["coins"].get(coin.upper()) or (deals.get(coin.upper()) or {}).get("cfg") or {}
    if venue == "bingx":
        ok = arb.get("bxs_ok") or {}
        return coin.upper() in ok or bool(cfg.get("net") and cfg["net"] in ok.values())
    ok = arb.get("by_ok") or {}
    return bool(ok.get(coin.upper()) or (ok and cfg.get("sell_ex") == "bybit"))


def venue_set(coin):
    """Биржа продажи, заданная монете: сигналом (cfg["sell_ex"]) или вручную (/arb_sell). None — не задана."""
    c = coin.upper()
    cfg = arb["coins"].get(c) or {}
    now = cfg.get("sell_ex") if cfg.get("sell_ex_until", float("inf")) > time.time() else None
    return now or (arb.get("sell_ex") or {}).get(c)


def venue_for_a_while(coin, venue, secs):
    """Монета из списка secs сек. покупается с продажей на бирже сигнала; потом — как было. Настройки монеты не трогаем."""
    cfg = arb["coins"][coin]
    if venue_of(coin) != venue:
        _venue_forget(coin)
    if venue == "gate":
        cfg.pop("sell_ex", None)
        cfg.pop("sell_ex_until", None)
    else:
        cfg["sell_ex"], cfg["sell_ex_until"] = venue, time.time() + secs


def venue_of(coin):
    """Где продавать монету в новой сделке. Пока депозит на Bybit не проверен, крупное накопленное туда не шлём."""
    c = coin.upper()
    v = venue_set(c) or "gate"
    if v == "gate" or not venue_key(v):
        return "gate"
    if not by_ready(c, v) and D((arb.get("carry", {}).get(coin) or {}).get("cost") or 0) > BY_TEST_USD * D("1.5"):
        return "gate"
    return v


def venue_text(text):
    """В сообщениях сделки с продажей на Bybit — название настоящей биржи."""
    v = VENUE.get()
    return re.sub("(?<!\u2060)Gate", V_TITLE[v], text) if v in ("bybit", "bingx") else text  # \u2060 — «именно Gate»


def _in_venue(pick):
    """Декоратор: функция выполняется с биржей продажи pick(аргументы); уже выбранную снаружи не меняет."""
    def deco(f):
        @functools.wraps(f)
        async def run(x, *a, **k):
            v = pick(x)
            if v is None:
                return await f(x, *a, **k)
            token = VENUE.set(v)
            try:
                return await f(x, *a, **k)
            finally:
                VENUE.reset(token)
        return run
    return deco


by_coin = _in_venue(lambda coin: None if VENUE.get() else venue_of(coin))    # функции (coin, …)
by_deal = _in_venue(lambda d: d.get("venue") or "gate")                      # функции (d, …)
only_gate = _in_venue(lambda _: "gate")


def _bybit(name):
    """Декоратор gate_*-функции: при продаже на Bybit вместо неё — функция name (by_…), на BingX — bxs_…."""
    def deco(f):
        @functools.wraps(f)
        async def run(*a, **k):
            v = VENUE.get()
            g = globals()[name] if v == "bybit" else globals()["bxs_" + name[3:]] if v == "bingx" else f
            return await g(*a, **k)
        return run
    return deco


async def by_req(path, params=None, body=None):
    try:
        return await exchanges.bybit_req(http(), path, params, body)
    except exchanges.BybitError as e:
        raise ExchangeError(str(e)) from None


def bysym(sym):
    return sym.replace("_", "").upper()


async def by_public(path, params):
    async with http().get(f"{exchanges.BYBIT_URL}{path}?{urllib.parse.urlencode(params)}",
                          timeout=aiohttp.ClientTimeout(total=10)) as r:
        data = json.loads(await r.text())
    if data.get("retCode") != 0:
        raise ExchangeError(f"Bybit {path}: {data.get('retMsg')} ({data.get('retCode')})")
    return data.get("result") or {}


async def by_depth(sym):
    r = await by_public("/v5/market/orderbook", {"category": "spot", "symbol": bysym(sym), "limit": 200})
    bids, asks = [(D(p), D(q)) for p, q in r.get("b") or []], [(D(p), D(q)) for p, q in r.get("a") or []]
    _seen_book("bybit", sym, bids, asks)
    return bids, asks


_by_sym_cache = {}


async def by_symbol(sym):
    hit = _by_sym_cache.get(sym)
    if hit and time.time() - hit[0] < 600:
        return hit[1]
    rows = (await by_public("/v5/market/instruments-info", {"category": "spot", "symbol": bysym(sym)})).get("list") or []
    if not rows:
        raise CoinNotOnGate(f"на Bybit нет пары {sym.replace('_', '/')}")
    lot, pf = rows[0]["lotSizeFilter"], rows[0]["priceFilter"]
    info = {"tick": D(pf["tickSize"]), "step": D(lot["basePrecision"]), "min_value": D(lot.get("minOrderAmt") or 1),
            "min_qty": D(lot.get("minOrderQty") or 0),
            "status": "tradable" if rows[0].get("status") == "Trading" else rows[0].get("status")}
    _by_sym_cache[sym] = (time.time(), info)
    return info


async def by_accounts(asset):
    """Монета на Bybit: (свободно на торговом счёте, в ордерах, на счёте Funding — туда могут падать депозиты)."""
    a = asset.upper()
    uni, fund = await asyncio.gather(
        by_req("/v5/account/wallet-balance", {"accountType": "UNIFIED", "coin": a}),
        by_req("/v5/asset/transfer/query-account-coins-balance", {"accountType": "FUND", "coin": a}))
    rows = [c for x in uni.get("list") or [] for c in x.get("coin") or [] if c.get("coin") == a]
    total, locked = (D(rows[0].get("walletBalance") or 0), D(rows[0].get("locked") or 0)) if rows else (D(0), D(0))
    f = next((D(b.get("transferBalance") or 0) for b in fund.get("balance") or [] if b.get("coin") == a), D(0))
    return total - locked, locked, f


async def by_account(asset):
    free, locked, fund = await by_accounts(asset)
    return free + fund, locked


async def by_place(sym, side, tif, qty, price, cid=None):
    coin = sym.split("_")[0]
    if side == "sell":
        free, _, fund = await by_accounts(coin)
        if free < qty and fund > 0:  # депозит лежит на Funding — переводим на торговый счёт
            await by_req("/v5/asset/transfer/inter-transfer", body={
                "transferId": str(uuid.uuid4()), "coin": coin, "amount": dstr(min(fund, qty - free)),
                "fromAccountType": "FUND", "toAccountType": "UNIFIED"})
            await asyncio.sleep(1)
    body = {"category": "spot", "symbol": bysym(sym), "side": side.capitalize(), "orderType": "Limit",
            "timeInForce": tif.upper(), "qty": dstr(qty), "price": dstr(price), "orderLinkId": cid or "arb" + uuid.uuid4().hex[:24]}
    try:
        r = await by_req("/v5/order/create", body=body)
    except ExchangeError as e:
        # Bybit не даёт продавать намного дешевле рынка: «Sell order price cannot be lower than 0.0646USDT (170194)»
        # (WAVES 25.12: цель 0.062, покупатель на 0.0679 — отказ каждые 15 сек.). Ставим по её границе: это только дороже.
        m = re.search(r"Sell order price cannot be lower than ([0-9]+(?:\.[0-9]+)?)", str(e))
        if side != "sell" or not m or D(m.group(1)) <= D(price):
            raise
        body["price"] = m.group(1)
        r = await by_req("/v5/order/create", body=body)
        _by_price[str(r["orderId"])] = D(m.group(1))
    return str(r["orderId"])


_by_price = {}  # ордер → цена, по которой он реально встал, если Bybit подняла её до своей границы


BY_FINAL = {"Filled": "FILLED", "Cancelled": "CANCELED", "PartiallyFilledCanceled": "CANCELED", "Rejected": "CANCELED",
            "Deactivated": "CANCELED"}


async def by_order_cid(sym, cid):
    o = await by_order(sym, None, cid)
    return None if o.get("missing") else o


async def by_order(sym, order_id, cid=None):
    p = {"category": "spot", "symbol": bysym(sym), **({"orderLinkId": cid} if cid else {"orderId": order_id})}
    rows = (await by_req("/v5/order/realtime", p)).get("list") or (await by_req("/v5/order/history", p)).get("list") or []
    if not rows:
        return {"status": "NEW", "filled": D(0), "quote": D(0), "missing": True}  # ещё не виден — спросим снова
    o = rows[0]
    fees = o.get("cumFeeDetail") or {}
    fee = D(fees.get("USDT") or 0) if fees else D(o.get("cumExecFee") or 0)
    return {"id": str(o.get("orderId")), "status": BY_FINAL.get(o.get("orderStatus"), "NEW"), "filled": D(o.get("cumExecQty") or 0),
            "quote": D(o.get("cumExecValue") or 0) - (fee if o.get("side") == "Sell" else 0)}


async def by_cancel(sym, order_id):
    try:
        await by_req("/v5/order/cancel", body={"category": "spot", "symbol": bysym(sym), "orderId": order_id})
    except ExchangeError:
        pass  # уже исполнен / снят


async def by_networks(coin):
    key = f"bybit:{coin.upper()}"
    hit = _gate_nets_cache.get(key)
    if hit and time.time() - hit[0] < 120:
        return hit[1]
    rows = (await by_req("/v5/asset/coin/query-info", {"coin": coin.upper()})).get("rows") or []
    nets = [{"chain": c["chain"], "name": c["type"], "contract": str(c["ca"] or "").strip(), "deposit_ok": c["deposit"],
             "dep_min": c["dep_min"], "type": c["type"], "conf": c.get("conf") or 0} for r in rows for c in exchanges.bybit_chains(r)]
    _gate_nets_cache[key] = (time.time(), nets)
    return nets


async def by_deposit_address(coin, net_entry):
    r = await by_req("/v5/asset/deposit/query-address", {"coin": coin.upper(), "chainType": net_entry["chain"]})
    want = {str(net_entry["chain"]).upper(), str(net_entry.get("type") or net_entry["chain"]).upper()}
    for c in r.get("chains") or []:
        if want & {str(c.get("chain")).upper(), str(c.get("chainType")).upper()} and _gate_addr_ok(c.get("addressDeposit")):
            return c["addressDeposit"].strip(), (c.get("tagDeposit") or None)
    raise ExchangeError(f"Bybit: не получил адрес депозита {coin} в сети {net_entry['chain']} — открой один раз "
                        f"депозит {coin} в этой сети на сайте Bybit")


async def _by_pages(path, params, rows_key):
    out, cursor = [], None
    for _ in range(50):
        r = await by_req(path, dict(params, limit=50, cursor=cursor))
        out += r.get(rows_key) or []
        cursor = r.get("nextPageCursor")
        if not cursor:
            break
    return out


async def by_transfers(since, until):
    t = max(since, until - 29 * 86400)
    p = {"startTime": int(t * 1000), "endTime": int(until * 1000)}
    out = [{"ex": "Bybit", "kind": "deposit", "asset": str(r.get("coin")).upper(), "t": float(r.get("successAt") or 0) / 1000,
            "amount": D(str(r.get("amount") or 0))}
           for r in await _by_pages("/v5/asset/deposit/query-record", p, "rows") if str(r.get("status")) == "3"]
    out += [{"ex": "Bybit", "kind": "withdraw", "asset": str(r.get("coin")).upper(), "t": float(r.get("createTime") or 0) / 1000,
             "amount": D(str(r.get("amount") or 0)), "fee": D(str(r.get("withdrawFee") or 0))}
            for r in await _by_pages("/v5/asset/withdraw/query-record", dict(p, withdrawType=2), "rows")
            if str(r.get("status")) not in ("CancelByUser", "Reject", "Fail")]
    return out


async def by_sold_since(sym, since, until=None):
    qty, quote, t, until = D(0), D(0), since, until or time.time()
    while t < until:
        end = min(t + 6.9 * 86400, until)
        for x in await _by_pages("/v5/execution/list", {"category": "spot", "symbol": bysym(sym), "startTime": int(t * 1000),
                                                        "endTime": int(end * 1000)}, "list"):
            if x.get("side") == "Sell" and x.get("execType") == "Trade":
                qty += D(x["execQty"])
                quote += D(x["execValue"]) - (D(x.get("execFee") or 0) if x.get("feeCurrency") in (None, "", "USDT") else 0)
        t = end
    return qty, quote


async def by_flash_none(coin, since, until=None):
    return D(0), D(0)  # «Конвертацию» Bybit бот не читает


@_bybit("by_depth")
async def gate_depth(sym):
    data = await gate_req("GET", "/spot/order_book", {"currency_pair": sym, "limit": 100}, signed=False)
    bids = [(D(p), D(q)) for p, q in (data or {}).get("bids", [])]
    asks = [(D(p), D(q)) for p, q in (data or {}).get("asks", [])]
    _seen_book("gate", sym, bids, asks)
    return bids, asks


_gate_sym_cache = {}


@_bybit("by_symbol")
async def gate_symbol(sym):
    """Шаги цены/количества пары и минимальная сумма ордера. Пары нет — CoinNotOnGate."""
    hit = _gate_sym_cache.get(sym)
    if hit and time.time() - hit[0] < 600:
        return hit[1]
    try:
        row = await gate_req("GET", f"/spot/currency_pairs/{sym}", signed=False)
    except ExchangeError as e:
        if "INVALID_CURRENCY" in str(e):
            raise CoinNotOnGate(f"на Gate нет пары {sym.replace('_', '/')}")
        raise
    info = {
        "tick": step_of(row.get("precision", 8)),
        "step": step_of(row.get("amount_precision", 8)),
        "min_value": D(row.get("min_quote_amount") or 1),
        "min_qty": D(row.get("min_base_amount") or 0),
        "status": row.get("trade_status"),
    }
    _gate_sym_cache[sym] = (time.time(), info)
    return info


_gate_mode = {"ts": 0.0, "unified": None}


def _no_unified_access(e):
    """Ключ без прав на запрос режима счёта — тогда это обычный счёт (единый ключ видел бы)."""
    t = str(e).upper()
    if "WHITELIST" in t or "NOT IN WHITE" in t:
        return False  # «IP не в белом списке» — ключ не пускают вообще, это не «нет прав на режим счёта»
    return "FORBIDDEN" in t or "PERMISSION" in t or "NOT_FOUND" in t


async def gate_unified():
    """Включён ли на Gate «Единый счёт»: тогда балансы — в /unified/accounts, а ордера —
    с account=unified. Режим перепроверяем раз в 10 мин. Сбой проверки (лимит запросов, ошибка Gate)
    режим НЕ меняет: раньше любая ошибка на 10 мин. переключала бота на «обычный счёт» — он читал баланс
    не с того счёта, видел 0 монет, не продавал их и решал, что монеты сделки ушли с Gate. Режим ещё ни разу
    не узнан — берём запомненный в Upstash; нет и его — ошибка наверх (лучше пропустить шаг, чем
    сделать его по неверному балансу). Нет прав на запрос режима — обычный счёт."""
    if _gate_mode["unified"] is None or time.time() - _gate_mode["ts"] > 600:
        try:
            data = await gate_req("GET", "/unified/unified_mode")
            mode = str((data or {}).get("mode") or "classic") != "classic"
        except ExchangeError as e:
            if not _no_unified_access(e):
                known = _gate_mode["unified"] if _gate_mode["unified"] is not None else arb.get("gate_unified")
                if known is None:
                    raise
                _gate_mode["unified"] = known
                _gate_mode["ts"] = time.time() - 570  # проверим ещё раз через 30 сек.
                print(f"[arb] режим счёта Gate не проверился ({_err(e)[:100]}) — оставляю прежний", flush=True)
                return known
            mode = False
        _gate_mode["unified"] = mode
        _gate_mode["ts"] = time.time()
        arb["gate_unified"] = mode  # после перезапуска — сразу верный режим, даже если Gate не ответит
    return _gate_mode["unified"]


async def _gate_balances(currency=None):
    """{монета: (свободно, в ордерах)} на спотовом (или едином) счёте Gate."""
    out = {}
    if await gate_unified():
        data = await gate_req("GET", "/unified/accounts", {"currency": currency.upper() if currency else None})
        for c, b in ((data or {}).get("balances") or {}).items():
            out[str(c).upper()] = (D(b.get("available") or 0), D(b.get("freeze") or 0))
        return out
    for b in await gate_req("GET", "/spot/accounts", {"currency": currency.upper() if currency else None}) or []:
        out[str(b.get("currency", "")).upper()] = (D(b.get("available") or 0), D(b.get("locked") or 0))
    return out


@_bybit("by_account")
async def _gate_account(asset):
    return (await _gate_balances(asset)).get(asset.upper(), (D(0), D(0)))


async def gate_free(asset):
    return (await _gate_account(asset))[0]


async def gate_total(asset):
    """Свободно + в ордерах."""
    free, locked = await _gate_account(asset)
    return free + locked


async def gate_trades_live(until):
    """Сделки текущей недели по всем парам Gate сразу: {пара: строки}. None — не вышло, тогда по каждой паре отдельно."""
    out, t = {}, until - until % WEEK
    try:
        for page in range(1, 30):
            rows = await _hist_req(gate_req, "GET", "/spot/my_trades", {"from": int(t), "to": int(until), "limit": 1000, "page": page}) or []
            for r in rows:
                out.setdefault(r["currency_pair"], []).append(r)
            if len(rows) < 1000:
                return out or None  # пусто — подозрительно: переспросим по парам
    except Exception as e:
        print(f"[arb] Gate не отдала сделки по всем парам сразу: {_err(e)[:120]}", flush=True)
    return None


async def gate_trades(sym, since, until, live=None):
    """Все свои исполнения по паре на Gate за [since, until] (сек.). Gate отдаёт историю окнами не длиннее
    30 дней и не больше 100 страниц — берём окнами по 7 дней; прошедшие окна — из памяти."""
    async def fetch(t, end):
        out, page = [], 1
        while page <= 100:
            rows = await _hist_req(gate_req, "GET", "/spot/my_trades", {
                "currency_pair": sym, "from": int(t), "to": int(end), "limit": 1000, "page": page}) or []
            out += rows
            if len(rows) < 1000:
                return out
            page += 1
        return out
    return await _windowed("gate", sym, since, until, fetch, _GATE_FIELDS,
                           lambda r: float(r.get("create_time_ms") or 0) / 1000 or float(r.get("create_time") or 0),
                           lambda r: r.get("id"), live=live)


@_bybit("by_sold_since")
async def gate_sold_since(sym, since, until=None):
    """Продажи по паре на Gate с момента since (сек.) до until (по умолчанию — сейчас): (кол-во, выручка $ за
    вычетом комиссии в USDT) — по истории сделок, кто бы ни продавал: бот или ты вручную."""
    qty, quote = D(0), D(0)
    for t in await gate_trades(sym, since, until or time.time()):
        if t.get("side") != "sell":
            continue
        q = D(t["amount"])
        qty += q
        quote += q * D(t["price"])
        if str(t.get("fee_currency", "")).upper() == "USDT":
            quote -= D(t.get("fee") or 0)
    return qty, quote


@_bybit("by_flash_none")
async def gate_flash_sold_since(coin, since, until=None):
    """Продажи монеты за USDT через «Конвертацию» Gate (flash swap) с момента since: (кол-во, получено USDT).
    В истории спотовых сделок их нет — продажу в приложении через «Конвертировать» иначе бот не увидит."""
    qty, quote, page = D(0), D(0), 1
    while page <= 20:
        rows = await gate_req("GET", "/flash_swap/orders", {"status": 1, "sell_currency": coin.upper(),
                                                           "buy_currency": "USDT", "limit": 100, "page": page}) or []
        old = False
        for r in rows:
            t = float(r.get("create_time") or 0)
            t = t / 1000 if t > 1e11 else t
            if t < since:
                old = True
                continue
            if until and t > until:
                continue
            qty += D(str(r.get("sell_amount") or 0))
            quote += D(str(r.get("buy_amount") or 0))
        if len(rows) < 100 or old:
            break
        page += 1
    return qty, quote


async def gate_flash_orders(since):
    """Все успешные «Конвертации» Gate (flash swap) к USDT с момента since:
    [(время, монета, "sell"|"buy", кол-во монеты, USDT)]. Для /arb_stats — продажи и покупки мимо спота."""
    out, page = [], 1
    while page <= 50:
        rows = await _hist_req(gate_req, "GET", "/flash_swap/orders", {"status": 1, "limit": 100, "page": page}) or []
        old = False
        for r in rows:
            t = float(r.get("create_time") or 0)
            t = t / 1000 if t > 1e11 else t
            if t < since:
                old = True
                continue
            sc, bc = str(r.get("sell_currency") or "").upper(), str(r.get("buy_currency") or "").upper()
            sa, ba = D(str(r.get("sell_amount") or 0)), D(str(r.get("buy_amount") or 0))
            if bc == "USDT" and sc not in STABLES:
                out.append((t, sc, "sell", sa, ba))
            elif sc == "USDT" and bc not in STABLES:
                out.append((t, bc, "buy", ba, sa))
        if len(rows) < 100 or old:
            break
        page += 1
    return out


async def deal_sales(d, since=None, until=None):
    """Сколько монет сделки продано на Gate и за сколько — по истории: спот (бот или ты вручную) +
    «Конвертация». Если по паре продано больше, чем пришло по сделке, берём долю сделки.
    until — конец окна: у сделки, закрытой без найденных продаж, — момент закрытия (иначе при перепроверке
    попали бы продажи следующих сделок по этой монете)."""
    since = d["started"] if since is None else since
    sold, proceeds = await gate_sold_since(gsym(d["coin"]), since, until)
    try:
        fq, fu = await gate_flash_sold_since(d["coin"], since, until)
        sold, proceeds = sold + fq, proceeds + fu
    except Exception as e:
        print(f"[arb] конвертации Gate по {d['coin']}: {_err(e)[:120]}", flush=True)
    fwd = _dd(d, "forwarded")
    if sold > fwd > 0:
        sold, proceeds = fwd, proceeds * fwd / sold
    return sold, proceeds


@_bybit("by_place")
async def gate_place(sym, side, tif, qty, price, cid=None):
    """Лимитный ордер. tif: gtc — стоит в стакане, ioc — только по встречным ордерам. cid — наш номер ордера: по нему
    найдём ордер, если ответ не дойдёт (gate_order_cid)."""
    data = await gate_req("POST", "/spot/orders", body={
        "currency_pair": sym, "side": side, "type": "limit", "time_in_force": tif,
        "amount": dstr(qty), "price": dstr(price), "text": f"t-{cid or 'arb'}",
        "account": "unified" if await gate_unified() else "spot",
    })
    return str(data["id"])


def _gate_order_view(o):
    amount, left = D(o.get("amount") or 0), D(o.get("left") or 0)
    filled = D(o["filled_amount"]) if o.get("filled_amount") not in (None, "") else amount - left
    status = {"closed": "FILLED", "cancelled": "CANCELED"}.get(o.get("status"), "NEW")
    quote = D(o.get("filled_total") or o.get("fill_price") or 0)
    if str(o.get("fee_currency") or "").upper() == "USDT":
        quote -= D(str(o.get("fee") or 0))  # выручка — за вычетом комиссии Gate, как в истории сделок
    return {"status": status, "filled": filled, "quote": quote}


@_bybit("by_order_cid")
async def gate_order_cid(sym, cid):
    """Ордер по нашему номеру; None — такого на бирже нет."""
    try:
        o = await gate_req("GET", f"/spot/orders/t-{cid}", {"currency_pair": sym})
    except ExchangeError as e:
        if re.search(r"NOT_FOUND|not found|INVALID_ORDER", str(e), re.I):
            return None
        raise
    return dict(_gate_order_view(o), id=str(o["id"]))


@_bybit("by_order")
async def gate_order(sym, order_id):
    return _gate_order_view(await gate_req("GET", f"/spot/orders/{order_id}", {"currency_pair": sym}))


@_bybit("by_cancel")
async def gate_cancel(sym, order_id):
    try:
        await gate_req("DELETE", f"/spot/orders/{order_id}", {"currency_pair": sym})
    except ExchangeError:
        pass  # уже исполнен / снят


async def gate_wait_final(sym, order_id, timeout=15):
    deadline = time.time() + timeout
    while True:
        o = await gate_order(sym, order_id)
        if o["status"] in ("FILLED", "CANCELED") or time.time() > deadline:
            return o
        await asyncio.sleep(1)


_gate_nets_cache = {}


@_bybit("by_networks")
async def gate_networks(coin):
    """Сети монеты на Gate: [{chain, name, contract, deposit_ok}]. Монеты нет — []. Кэш 2 мин."""
    c = coin.upper()
    hit = _gate_nets_cache.get(c)
    if hit and time.time() - hit[0] < 120:
        return hit[1]
    try:
        rows = await gate_req("GET", "/wallet/currency_chains", {"currency": c}, signed=False)
    except ExchangeError as e:
        if "INVALID_CURRENCY" not in str(e):
            raise
        rows = []
    nets = [{"chain": str(x.get("chain") or ""), "name": str(x.get("name_en") or x.get("chain") or ""),
             "contract": str(x.get("contract_address") or "").strip(),
             "deposit_ok": not int(x.get("is_disabled") or 0) and not int(x.get("is_deposit_disabled") or 0)}
            for x in rows or []]
    _gate_nets_cache[c] = (time.time(), nets)
    return nets


def gate_net_names(n):
    """Названия сети Gate для сопоставления. У кодов Gate с хвостом EVM/ETH добавляем и
    слово без хвоста: SCROLLETH → SCROLL, ZILEVM → ZIL, ARBEVM → ARB."""
    c = str(n.get("chain") or "").upper()
    short = c[:-3] if len(c) > 4 and c.endswith(("EVM", "ETH")) else None
    return tuple(x for x in (n.get("chain"), n.get("name"), short) if x)


def _gate_addr_ok(a):
    a = str(a or "").strip()
    return len(a) >= 3 and not re.search(r"\s", a)  # не «New address is being generated…»


@_bybit("by_deposit_address")
async def gate_deposit_address(coin, net_entry):
    data = await gate_req("GET", "/wallet/deposit_address", {"currency": coin.upper()}) or {}
    rows = data.get("multichain_addresses") or []
    want = str(net_entry["chain"]).upper()
    for row in rows:
        if str(row.get("chain") or "").upper() == want and not int(row.get("obtain_failed") or 0) \
                and _gate_addr_ok(row.get("address")):
            return row["address"].strip(), (row.get("payment_id") or None)
    # У монеты с одной сетью Gate может отдать адрес только в общем поле address
    # (или одной строкой списка под другим названием сети).
    if len(await gate_networks(coin)) == 1:
        good = [r for r in rows if not int(r.get("obtain_failed") or 0) and _gate_addr_ok(r.get("address"))]
        if len(good) == 1:
            return good[0]["address"].strip(), (good[0].get("payment_id") or None)
        if not rows and _gate_addr_ok(data.get("address")):
            return data["address"].strip(), None
    got = "; ".join(f"{r.get('chain')}: {'ошибка выдачи' if int(r.get('obtain_failed') or 0) else (r.get('address') or 'пусто')}"
                    for r in rows) or f"сетей нет, общий адрес: {data.get('address') or 'пусто'}"
    if any(int(r.get("obtain_failed") or 0) for r in rows) or re.search(r"generat", str(data.get("address") or ""), re.I):
        # Первый запрос по монете: Gate создаёт адрес только сейчас (AKT 01.01 — готов через 16 сек.). _is_net_error: молча повторяем.
        raise ExchangeError(f"Gate создаёт адрес депозита {coin} в сети {net_entry['chain']} (отдал: {got[:200]}). Если это "
                            f"не проходит — открой депозит {coin} на сайте Gate в этой сети")
    raise ExchangeError(f"Gate: не удалось получить адрес депозита {coin} в сети {net_entry['chain']} "
                        f"(Gate отдал: {got[:200]}). Если адреса нет — открой один раз депозит {coin} "
                        f"на сайте Gate в этой сети, Gate его создаст")


# ================= MEXC (только старая история для /arb_stats) =================

_mexc_clock = {"offset_ms": 0}


async def mexc_sync_clock():
    """Поправка на расхождение часов сервера бота и MEXC (ошибка 700003 «outside of the recvWindow»)."""
    t0 = time.time()
    async with http().get("https://api.mexc.com/api/v3/time", timeout=TIMEOUT) as r:
        data = json.loads(await r.text())
    t1 = time.time()
    _mexc_clock["offset_ms"] = int(data["serverTime"]) - int((t0 + t1) / 2 * 1000)


async def mexc_req(method, path, params=None, signed=True):
    try:
        return await _mexc_req(method, path, params, signed)
    except ExchangeError as e:
        if not signed or "700003" not in str(e):
            raise
        await mexc_sync_clock()  # часы разошлись — подстраиваемся и повторяем один раз
        return await _mexc_req(method, path, params, signed)


async def _mexc_req(method, path, params=None, signed=True):
    params = dict(params or {})
    if signed:
        if not MEXC_API_KEY or not MEXC_API_SECRET:
            raise ExchangeError("не заданы MEXC_API_KEY / MEXC_API_SECRET")
        params["timestamp"] = int(time.time() * 1000) + _mexc_clock["offset_ms"]
        params.setdefault("recvWindow", 10000)
        query = urllib.parse.urlencode(params)
        sig = hmac.new(MEXC_API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
        query = f"{query}&signature={sig}"
    else:
        query = urllib.parse.urlencode(params)
    url = f"https://api.mexc.com{path}" + (f"?{query}" if query else "")
    headers = {"Content-Type": "application/json"}
    if signed:
        headers["X-MEXC-APIKEY"] = MEXC_API_KEY
    async with http().request(method, url, headers=headers, timeout=TIMEOUT) as r:
        text = await r.text()
        status = r.status
    try:
        data = json.loads(text)
    except Exception:
        raise ExchangeError(f"MEXC {path}: HTTP {status} {text[:200]}")
    if status != 200 or (isinstance(data, dict) and data.get("code") not in (None, 0, 200, "0", "200")):
        msg = data.get("msg") if isinstance(data, dict) else text[:200]
        code = data.get("code") if isinstance(data, dict) else status
        raise ExchangeError(f"MEXC {path}: {msg} ({code})")
    return data


# ================= КОШЕЛЬКИ =================

class RpcUnavailable(Exception):
    """Нода сети ответила не JSON (пусто, страница ошибки, лимит запросов) — временный сбой."""


async def _rpc_once(url, net, method, params):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    async with http().post(url, json=body, timeout=TIMEOUT) as r:
        text, status = await r.text(), r.status
    try:
        data = json.loads(text)
    except ValueError:
        raise RpcUnavailable(f"нода сети {net} не ответила ({method}): HTTP {status} "
                             f"{(text.strip()[:80] or 'пустой ответ')}")
    if not isinstance(data, dict):
        raise RpcUnavailable(f"нода сети {net} ответила непонятно ({method}): {text.strip()[:80]}")
    if data.get("error"):
        raise ExchangeError(f"RPC {net} {method}: {data['error']}")
    return data.get("result")


async def rpc(net, method, params):
    """JSON-RPC к ноде сети. Если нода не отвечает, а у сети есть проверенные
    запасные (сети, найденные автоматически), — пробуем их и переходим на рабочую."""
    try:
        return await _rpc_once(RPC_URLS[net], net, method, params)
    except ExchangeError as e:
        # Нода ответила ошибкой по существу — запасная не поможет; но лимит запросов или
        # «нужен личный токен / архивный запрос» — поможет.
        if not _RPC_TRY_SPARE.search(str(e)):
            raise
        first = e
    except Exception as e:
        first = e
    cid = arb.get("networks", {}).get(net, {}).get("chain_id")
    spares = (arb.get("networks", {}).get(net, {}).get("rpcs", []) + RPC_SPARES.get(net, [])
              + RPC_SPARES_BY_CHAIN.get(cid, []))
    for url in dict.fromkeys(u for u in spares if u != RPC_URLS[net]):
        try:
            res = await _rpc_once(url, net, method, params)
        except Exception:
            continue
        print(f"[arb] сеть {net}: нода {RPC_URLS[net]} не отвечает ({str(first)[:80]}), перешёл на {url}", flush=True)
        RPC_URLS[net] = url
        if net in arb.get("networks", {}):
            arb["networks"][net]["rpc"] = url
        return res
    if re.search(r"429|too many|rate", str(first), re.I):
        await asyncio.sleep(3)  # все ноды упёрлись в лимит — короткая пауза и ещё попытка
        return await _rpc_once(RPC_URLS[net], net, method, params)
    raise first


def _pad32(hex_no0x):
    return hex_no0x.rjust(64, "0")


_evm_account = None
# Свой ключ для отдельной EVM-сети (/arb_key avax …): сеть → приватный ключ. Хранится в Upstash.
EVM_NET_KEYS = {}
_evm_net_accounts = {}


def evm_account(net=None):
    """Кошелёк бота в EVM-сети: свой ключ сети, если задан, иначе общий EVM_PRIVATE_KEY."""
    global _evm_account
    if net and net in EVM_NET_KEYS:
        if net not in _evm_net_accounts:
            from eth_account import Account
            _evm_net_accounts[net] = Account.from_key(EVM_NET_KEYS[net].strip())
        return _evm_net_accounts[net]
    if _evm_account is None:
        if not EVM_PRIVATE_KEY:
            raise ExchangeError("не задан EVM_PRIVATE_KEY")
        from eth_account import Account
        _evm_account = Account.from_key(EVM_PRIVATE_KEY.strip())
    return _evm_account


# Промежуточный кошелёк для USDT с Gate (/arb_key relay КЛЮЧ): Gate → он → кошелёк бота → HTX.
# И обратно, монеты сделок: HTX → кошелёк бота → он → биржа продажи (relay_for, relay_start, relay_step).
RELAY = {"key": None, "acct": None}


def set_relay_key(key):
    if key:
        from eth_account import Account
        RELAY.update(key=key.strip(), acct=Account.from_key(key.strip()))
    else:
        RELAY.update(key=None, acct=None)


def relay_for(net):
    """Через какой кошелёк идут монеты с HTX после кошелька бота: HTX → кошелёк бота → он → биржа. Только сети, где
    адрес 0x… один и тот же (EVM и Theta); в остальных и без ключа /arb_key relay — None: с кошелька бота сразу на биржу."""
    acct = RELAY["acct"]
    if not acct or not (net in ("eth", "bsc", "monad", "base") or net in arb.get("networks", {})):
        return None
    return acct if acct.address != evm_account(net).address else None


def set_evm_net_key(net, key):
    if key:
        EVM_NET_KEYS[net] = key
    else:
        EVM_NET_KEYS.pop(net, None)
    _evm_net_accounts.pop(net, None)


async def evm_balance(net, token, acct=None):
    addr = (acct or evm_account(net)).address
    if not token:
        return int(await rpc(net, "eth_getBalance", [addr, "latest"]), 16)
    data = "0x70a08231" + _pad32(addr[2:].lower())
    res = await rpc(net, "eth_call", [{"to": token, "data": data}, "latest"])
    return int(res or "0x0", 16)


_evm_dec = {}  # (сеть, токен) → знаков после запятой: у контракта они не меняются


async def evm_decimals(net, token):
    if not token:
        return 18
    if (net, token) not in _evm_dec:
        _evm_dec[(net, token)] = int(await rpc(net, "eth_call", [{"to": token, "data": "0x313ce567"}, "latest"]), 16)
    return _evm_dec[(net, token)]


_evm_send_locks = {}


async def evm_send_all(net, token, to, amount=None, acct=None):
    """Отправляет ВЕСЬ баланс токена (или нативной монеты за вычетом газа), а если
    задан amount (в минимальных единицах токена) — столько, но не больше баланса.
    acct — с какого кошелька (по умолчанию кошелёк бота в этой сети).
    Возвращает (tx_hash, отправлено_в_минимальных_единицах)."""
    acct = acct or evm_account(net)
    lock = _evm_send_locks.setdefault((net, acct.address), asyncio.Lock())
    async with lock:  # две отправки с одного кошелька в одной сети получили бы один nonce
        return await _evm_send(net, token, to, amount, acct)


async def _evm_send(net, token, to, want=None, acct=None):
    from eth_utils import to_checksum_address
    acct = acct or evm_account(net)
    to = to_checksum_address(to)
    chain_id = int(await rpc(net, "eth_chainId", []), 16)
    nonce = int(await rpc(net, "eth_getTransactionCount", [acct.address, "pending"]), 16)
    gas_price = int(int(await rpc(net, "eth_gasPrice", []), 16) * 1.2)
    balance = await evm_balance(net, token, acct)
    if token:
        amount = balance if want is None else min(int(want), balance)
        data = "0xa9059cbb" + _pad32(to[2:].lower()) + _pad32(format(amount, "x"))
        est = int(await rpc(net, "eth_estimateGas", [{
            "from": acct.address, "to": token, "data": data}]), 16)
        tx = {"to": to_checksum_address(token), "value": 0, "data": data,
              "gas": int(est * 1.3) + 10000}
        have = int(await rpc(net, "eth_getBalance", [acct.address, "latest"]), 16)
        if tx["gas"] * gas_price > have:
            # На обычный запас газа не хватает (DKA 31.12: не хватило цента, а сам перевод стоил вдвое меньше) — берём запас поменьше.
            tx["gas"] = int(est * 1.1)
            low = int(gas_price / 1.2 * 1.05)
            gas_price = min(gas_price, have // tx["gas"])
            if gas_price < low:
                cur = NATIVE_COIN.get(net, "монеты сети")
                raise ExchangeError(f"{NET_TITLES[net]}: на кошельке {acct.address} не хватает {cur} на комиссию сети: есть "
                                    f"{fmt(D(have) / D(10) ** 18)}, нужно от {fmt(D(low * tx['gas']) / D(10) ** 18)}. Пополни — перешлю сам")
    else:
        gas = 21000
        amount = balance - gas * gas_price * 2  # запас на скачок цены газа
        if want is not None:
            amount = min(int(want), amount)
        if amount <= 0:
            raise ExchangeError(f"{NET_TITLES[net]}: на кошельке не хватает даже на газ")
        tx = {"to": to, "value": amount, "data": b"", "gas": gas}
    if amount <= 0:
        raise ExchangeError(f"{NET_TITLES[net]}: на кошельке нет монет для пересылки")
    tx.update({"nonce": nonce, "gasPrice": gas_price, "chainId": chain_id})
    signed = acct.sign_transaction(tx)
    raw = getattr(signed, "raw_transaction", None) or getattr(signed, "rawTransaction")
    tx_hash = await rpc(net, "eth_sendRawTransaction", ["0x" + bytes(raw).hex()])
    deadline = time.time() + 600
    while time.time() < deadline:
        await asyncio.sleep(4)
        try:
            receipt = await rpc(net, "eth_getTransactionReceipt", [tx_hash])
        except ExchangeError as e:
            if _RPC_TRY_SPARE.search(str(e)):
                continue  # нода не отдаёт квитанцию — транзакция уже отправлена, ждём дальше
            raise
        except Exception:
            continue  # нода моргнула — транзакция уже отправлена, ждём её дальше, а не шлём заново
        if receipt:
            if int(receipt.get("status", "0x0"), 16) != 1:
                raise ExchangeError(f"{NET_TITLES[net]}: транзакция {tx_hash} упала")
            return tx_hash, amount
    raise ExchangeError(f"{NET_TITLES[net]}: транзакция {tx_hash} не подтвердилась за 10 минут")


# ---- Sui ----
_BECH32 = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"


def _bech32_polymod(values):
    gen = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3]
    chk = 1
    for v in values:
        b = chk >> 25
        chk = (chk & 0x1ffffff) << 5 ^ v
        for i in range(5):
            chk ^= gen[i] if ((b >> i) & 1) else 0
    return chk


def bech32_decode(s):
    s = s.lower()
    pos = s.rfind("1")
    hrp, data = s[:pos], [_BECH32.index(c) for c in s[pos + 1:]]
    if _bech32_polymod([ord(c) >> 5 for c in hrp] + [0] + [ord(c) & 31 for c in hrp] + data) != 1:
        raise ValueError("неверная контрольная сумма bech32")
    acc, bits, out = 0, 0, []
    for v in data[:-6]:
        acc = (acc << 5) | v
        bits += 5
        while bits >= 8:
            bits -= 8
            out.append((acc >> bits) & 0xff)
    return hrp, bytes(out)


def parse_sui_key(raw):
    """Принимает suiprivkey1..., hex (32 байта) или base64 (флаг + 32 байта)."""
    raw = raw.strip()
    if raw.startswith("suiprivkey"):
        _, data = bech32_decode(raw)
        if data[0] != 0:
            raise ValueError("поддерживается только ключ Ed25519")
        return data[1:33]
    hex_part = raw[2:] if raw.startswith("0x") else raw
    if re.fullmatch(r"[0-9a-fA-F]{64}", hex_part):
        return bytes.fromhex(hex_part)
    data = base64.b64decode(raw)
    if len(data) == 33:
        if data[0] != 0:
            raise ValueError("поддерживается только ключ Ed25519")
        return data[1:]
    if len(data) == 32:
        return data
    raise ValueError("не удалось разобрать SUI_PRIVATE_KEY")


_sui_keys = None


def sui_keys():
    """(приватный ключ, публичный ключ bytes, адрес 0x...)."""
    global _sui_keys
    if _sui_keys is None:
        if not SUI_PRIVATE_KEY:
            raise ExchangeError("не задан SUI_PRIVATE_KEY")
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        priv = Ed25519PrivateKey.from_private_bytes(parse_sui_key(SUI_PRIVATE_KEY))
        pub = priv.public_key().public_bytes(serialization.Encoding.Raw,
                                             serialization.PublicFormat.Raw)
        addr = "0x" + hashlib.blake2b(b"\x00" + pub, digest_size=32).hexdigest()
        _sui_keys = (priv, pub, addr)
    return _sui_keys


def sui_sign(tx_bytes_b64):
    priv, pub, _ = sui_keys()
    tx_bytes = base64.b64decode(tx_bytes_b64)
    digest = hashlib.blake2b(b"\x00\x00\x00" + tx_bytes, digest_size=32).digest()
    return base64.b64encode(b"\x00" + priv.sign(digest) + pub).decode()


# ---- Sui через GraphQL ----
# JSON-RPC на нодах Sui отключён (полное удаление — середина октября 2026), поэтому всё
# через GraphQL RPC: баланс, монеты, цена газа, отправка. Транзакцию перевода
# (programmable transaction) собираем и сериализуем в BCS сами, подписываем ed25519.

def _uleb(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _sui_addr(a):
    return bytes.fromhex(a[2:].rjust(64, "0") if a.startswith("0x") else a.rjust(64, "0"))


def _sui_objref(c):
    """ObjectRef = (ObjectID, SequenceNumber u64, ObjectDigest — 32 байта с длиной)."""
    digest = b58decode(c["digest"])
    return _sui_addr(c["id"]) + int(c["version"]).to_bytes(8, "little") + _uleb(len(digest)) + digest


def sui_transfer_bytes(sender, to, coin_type, coins, gas_coins, gas_price, gas_budget):
    """BCS TransactionData::V1 с programmable transaction:
      * SUI целиком: оплата газа всеми монетами SUI, TransferObjects([GasCoin], to) —
        получателю уходит всё, кроме газа;
      * токен: MergeCoins всех монет токена в первую, TransferObjects([первая], to),
        газ — монетами SUI."""
    if coin_type == SUI_NATIVE_TYPE:
        inputs = [b"\x00" + _uleb(32) + _sui_addr(to)]                       # Pure(адрес)
        cmds = [b"\x01" + _uleb(1) + b"\x00" + b"\x01" + (0).to_bytes(2, "little")]  # Transfer([Gas], In0)
        payment = coins
    else:
        inputs = [b"\x01\x00" + _sui_objref(c) for c in coins]                  # Object(ImmOrOwned)
        inputs.append(b"\x00" + _uleb(32) + _sui_addr(to))
        arg = lambda i: b"\x01" + i.to_bytes(2, "little")                      # Argument::Input(i)
        cmds = []
        if len(coins) > 1:                                                      # MergeCoins(In0, [In1..])
            cmds.append(b"\x03" + arg(0) + _uleb(len(coins) - 1) + b"".join(arg(i) for i in range(1, len(coins))))
        cmds.append(b"\x01" + _uleb(1) + arg(0) + arg(len(coins)))           # TransferObjects([In0], to)
        payment = gas_coins
    pt = _uleb(len(inputs)) + b"".join(inputs) + _uleb(len(cmds)) + b"".join(cmds)
    gas = (_uleb(len(payment)) + b"".join(_sui_objref(c) for c in payment) + _sui_addr(sender)
           + int(gas_price).to_bytes(8, "little") + int(gas_budget).to_bytes(8, "little"))
    # TransactionData::V1, TransactionKind::ProgrammableTransaction, …, TransactionExpiration::None
    return b"\x00" + b"\x00" + pt + _sui_addr(sender) + gas + b"\x00"


SUI_GRAPHQL = os.environ.get("SUI_GRAPHQL_URL") or "https://graphql.mainnet.sui.io/graphql"


async def _sui_gql(query):
    async with http().post(SUI_GRAPHQL, json={"query": query}, timeout=TIMEOUT) as r:
        text = await r.text()
    try:
        data = json.loads(text)
    except Exception:
        raise ExchangeError(f"Sui GraphQL: HTTP {r.status} {text[:200]}")
    if data.get("errors"):
        raise ExchangeError(f"Sui GraphQL: {str(data['errors'])[:300]}")
    return data.get("data") or {}


def _gq(v):
    return json.dumps(str(v))  # строка для подстановки в запрос GraphQL (в кавычках, экранированная)


async def sui_balance(coin_type):
    """Баланс в монетах-объектах (coinBalance) — именно их бот умеет переслать.
    Средства «на балансе адреса» (addressBalance) перевод монетами не трогает."""
    data = await _sui_gql(f"{{ address(address: {_gq(sui_keys()[2])}) {{ balance(coinType: "
                          f"{_gq(coin_type or SUI_NATIVE_TYPE)}) {{ coinBalance totalBalance }} }} }}")
    bal = ((data.get("address") or {}).get("balance")) or {}
    return int(bal.get("coinBalance") if bal.get("coinBalance") is not None else bal.get("totalBalance") or 0)


async def sui_decimals(coin_type):
    if not coin_type or coin_type == SUI_NATIVE_TYPE:
        return 9
    data = await _sui_gql(f"{{ coinMetadata(coinType: {_gq(coin_type)}) {{ decimals }} }}")
    meta = data.get("coinMetadata")
    if not meta or meta.get("decimals") is None:
        raise ExchangeError(f"Sui: нет данных о токене {coin_type}")
    return int(meta["decimals"])


async def sui_coins(owner, coin_type):
    """Монеты (объекты Coin<T>) адреса: [{id, version, digest, balance}]."""
    out, after = [], None
    while True:
        page = f", after: {_gq(after)}" if after else ""
        data = await _sui_gql(
            f"{{ objects(filter: {{owner: {_gq(owner)}, type: {_gq('0x2::coin::Coin<' + coin_type + '>')}}}, "
            f"first: 50{page}) {{ pageInfo {{ hasNextPage endCursor }} nodes {{ address version digest "
            f"asMoveObject {{ contents {{ json }} }} }} }} }}")
        conn = data.get("objects") or {}
        for n in conn.get("nodes") or []:
            js = (((n.get("asMoveObject") or {}).get("contents")) or {}).get("json") or {}
            out.append({"id": n["address"], "version": n["version"], "digest": n["digest"],
                        "balance": int(js.get("balance") or 0)})
        info = conn.get("pageInfo") or {}
        if not info.get("hasNextPage") or len(out) >= 500:
            return out
        after = info.get("endCursor")


SUI_GAS_BUDGET = 10_000_000  # 0.01 SUI — потолок газа на простой перевод (списывается фактический)


async def sui_send_all(coin_type, to):
    _, _, addr = sui_keys()
    coin_type = coin_type or SUI_NATIVE_TYPE
    coins = [c for c in await sui_coins(addr, coin_type) if c["balance"] > 0]
    if not coins:
        raise ExchangeError("Sui: на кошельке нет монет для пересылки")
    epoch = (await _sui_gql("{ epoch { referenceGasPrice } }")).get("epoch") or {}
    gas_price = int(epoch.get("referenceGasPrice") or 1000)
    total = sum(c["balance"] for c in coins)
    if coin_type == SUI_NATIVE_TYPE:
        coins = coins[:250]  # оплата газа — не больше 256 объектов
        total = sum(c["balance"] for c in coins)
        if total <= SUI_GAS_BUDGET:
            raise ExchangeError("Sui: SUI на кошельке меньше, чем нужно на газ")
        gas_coins, amount = coins, total - SUI_GAS_BUDGET  # точнее — за вычетом фактического газа
    else:
        gas_coins = sorted([c for c in await sui_coins(addr, SUI_NATIVE_TYPE) if c["balance"] > 0],
                           key=lambda c: -c["balance"])[:50]
        if sum(c["balance"] for c in gas_coins) < SUI_GAS_BUDGET:
            raise ExchangeError("Sui: на кошельке нет SUI на газ для перевода токена")
        coins = coins[:500]
        amount = total
    tx = sui_transfer_bytes(addr, to, coin_type, coins, gas_coins, gas_price, SUI_GAS_BUDGET)
    tx_b64 = base64.b64encode(tx).decode()
    res = await _sui_gql(
        f"mutation {{ executeTransaction(transactionDataBcs: {_gq(tx_b64)}, signatures: [{_gq(sui_sign(tx_b64))}]) "
        f"{{ effects {{ status transaction {{ digest }} }} }} }}")
    eff = (res.get("executeTransaction") or {}).get("effects") or {}
    if str(eff.get("status", "")).upper() != "SUCCESS":
        raise ExchangeError(f"Sui: транзакция не прошла: {str(res)[:300]}")
    return (eff.get("transaction") or {}).get("digest"), amount


# ---- Cosmos SDK: Cosmos Hub (ATOM), BandChain (BAND) ----
# Ключ secp256k1 — тот же, что у EVM (EVM_PRIVATE_KEY), если не задан отдельный
# COSMOS_PRIVATE_KEY. Адрес <префикс>1… = bech32(ripemd160(sha256(сжатый pubkey))): cosmos1…, band1….
# Транзакции — protobuf Cosmos SDK, режим подписи SIGN_MODE_DIRECT, отправка через
# REST ноды. Поддерживается только родная монета сети (uatom, uband), не IBC-токены.
COSMOS_PRIVATE_KEY = os.environ.get("COSMOS_PRIVATE_KEY")
COSMOS_CHAINS = {
    # min_price — запасная цена газа (в мин. единицах), если нода свою не отдала.
    "atom": {"hrp": "cosmos", "denom": "uatom", "title": "Cosmos", "coin": "ATOM", "min_price": "0.025"},
    "band": {"hrp": "band", "denom": "uband", "title": "BandChain", "coin": "BAND", "min_price": "0.0025"},
    # VERONA = переименованный XION: родная монета сети XION, в сети это uxion (алиасы uverona / VERONA).
    # Минимум сети — 0.001 uxion за газ (реестр Cosmos), нода свой не отдаёт — берём ×1.5.
    "verona": {"hrp": "xion", "denom": "uxion", "title": "XION", "coin": "VERONA", "min_price": "0.0015"},
    # floor — меньше не платим: ноды Akash называют от 0.0025 до 0.05, с низкой ценой перевод завис бы у валидаторов.
    "akt": {"hrp": "akash", "denom": "uakt", "title": "Akash", "coin": "AKT", "min_price": "0.05", "floor": "0.05"},
}
COSMOS_SPARES = {"band": ["https://band-api.polkachu.com"], "verona": ["https://verona-api.polkachu.com"],
                 "akt": ["https://akash-api.polkachu.com", "https://akash-rest.publicnode.com", "https://api.akashnet.net"]}
COSMOS_DENOM = "uatom"
COSMOS_GAS_LIMIT = 150000
MEMO_NETS = {"atom", "band", "verona", "iost", "akt", "mina"}  # сети, где бот умеет передать memo для депозита Gate


def _bech32_encode(hrp, data8):
    acc = bits = 0
    data5 = []
    for b in data8:
        acc = (acc << 8) | b
        bits += 8
        while bits >= 5:
            bits -= 5
            data5.append((acc >> bits) & 31)
    if bits:
        data5.append((acc << (5 - bits)) & 31)
    values = [ord(c) >> 5 for c in hrp] + [0] + [ord(c) & 31 for c in hrp] + data5 + [0] * 6
    pm = _bech32_polymod(values) ^ 1
    checksum = [(pm >> 5 * (5 - i)) & 31 for i in range(6)]
    return hrp + "1" + "".join(_BECH32[x] for x in data5 + checksum)


def _ripemd160(data):
    try:
        from Crypto.Hash import RIPEMD160
        return RIPEMD160.new(data).digest()
    except ImportError:
        return hashlib.new("ripemd160", data).digest()


_cosmos_keys = {}


def cosmos_keys(net="atom"):
    """(приватный ключ eth_keys, сжатый pubkey 33 байта, адрес cosmos1… / band1…)."""
    if net not in _cosmos_keys:
        raw = (COSMOS_PRIVATE_KEY or EVM_PRIVATE_KEY or "").strip()
        if not raw:
            raise ExchangeError(f"не задан EVM_PRIVATE_KEY (или COSMOS_PRIVATE_KEY) для {COSMOS_CHAINS[net]['title']}")
        from eth_keys import keys
        pk = keys.PrivateKey(bytes.fromhex(raw[2:] if raw.startswith("0x") else raw))
        pub = pk.public_key.to_compressed_bytes()
        addr = _bech32_encode(COSMOS_CHAINS[net]["hrp"], _ripemd160(hashlib.sha256(pub).digest()))
        _cosmos_keys[net] = (pk, pub, addr)
    return _cosmos_keys[net]


def _pb_varint(n):
    out = bytearray()
    while True:
        b = n & 0x7f
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _pb_bytes(field, data):
    """Поле length-delimited (строки, байты, вложенные сообщения). Пустые — опускаем."""
    if isinstance(data, str):
        data = data.encode()
    if not data:
        return b""
    return _pb_varint(field << 3 | 2) + _pb_varint(len(data)) + data


def _pb_uint(field, n):
    return _pb_varint(field << 3) + _pb_varint(n) if n else b""


def _pb_coin(denom, amount):
    return _pb_bytes(1, denom) + _pb_bytes(2, str(amount))


def cosmos_build_tx(from_addr, to_addr, amount, memo, fee_amount, gas_limit, pubkey,
                    account_number, sequence, chain_id, sign_fn, denom=COSMOS_DENOM):
    """Собирает и подписывает MsgSend. Возвращает байты TxRaw."""
    msg = _pb_bytes(1, from_addr) + _pb_bytes(2, to_addr) + _pb_bytes(3, _pb_coin(denom, amount))
    any_msg = _pb_bytes(1, "/cosmos.bank.v1beta1.MsgSend") + _pb_bytes(2, msg)
    body = _pb_bytes(1, any_msg) + _pb_bytes(2, memo or "")
    any_pub = _pb_bytes(1, "/cosmos.crypto.secp256k1.PubKey") + _pb_bytes(2, _pb_bytes(1, pubkey))
    mode_info = _pb_bytes(1, _pb_uint(1, 1))  # single { mode: SIGN_MODE_DIRECT }
    signer = _pb_bytes(1, any_pub) + _pb_bytes(2, mode_info) + _pb_uint(3, sequence)
    fee = _pb_bytes(1, _pb_coin(denom, fee_amount)) + _pb_uint(2, gas_limit)
    auth = _pb_bytes(1, signer) + _pb_bytes(2, fee)
    sign_doc = _pb_bytes(1, body) + _pb_bytes(2, auth) + _pb_bytes(3, chain_id) + _pb_uint(4, account_number)
    sig = sign_fn(hashlib.sha256(sign_doc).digest())
    return _pb_bytes(1, body) + _pb_bytes(2, auth) + _pb_bytes(3, sig)


def cosmos_sign(digest, net="atom"):
    """Подпись secp256k1 в формате Cosmos: r‖s (64 байта, low-S)."""
    pk = cosmos_keys(net)[0]
    sig = pk.sign_msg_hash(digest)
    n = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
    s_ = sig.s if sig.s <= n // 2 else n - sig.s
    return sig.r.to_bytes(32, "big") + s_.to_bytes(32, "big")


async def cosmos_get(path, net="atom"):
    """GET к REST ноды сети; не ответила (сеть, 5xx) — запасные ноды."""
    last = None
    for base in [RPC_URLS[net]] + COSMOS_SPARES.get(net, []):
        try:
            async with http().get(base + path, timeout=TIMEOUT) as r:
                data = await r.json(content_type=None)
                if r.status >= 500:
                    last = ExchangeError(f"{COSMOS_CHAINS[net]['title']} {path}: HTTP {r.status}")
                    continue
                if r.status != 200:
                    raise ExchangeError(f"{COSMOS_CHAINS[net]['title']} {path}: HTTP {r.status} {str(data)[:200]}")
                return data
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            last = ExchangeError(f"{COSMOS_CHAINS[net]['title']} {path}: {type(e).__name__} {e}")
    raise last


async def cosmos_balance(net="atom"):
    denom = COSMOS_CHAINS[net]["denom"]
    data = await cosmos_get(f"/cosmos/bank/v1beta1/balances/{cosmos_keys(net)[2]}/by_denom?denom={denom}", net)
    return int((data.get("balance") or {}).get("amount") or 0)


async def cosmos_fee(net="atom"):
    """Комиссия в мин. единицах: цена газа сети (x/feemarket у Cosmos Hub, иначе минимальная цена ноды)
    с запасом ×1.5; не отдала — запасная из COSMOS_CHAINS."""
    ch = COSMOS_CHAINS[net]
    price = D(ch["min_price"])
    try:
        data = await cosmos_get(f"/feemarket/v1/gas_price/{ch['denom']}", net)
        price = max(D(str(data["price"]["amount"])) * D("1.5"), price / 5)
    except Exception:
        try:
            cfg = await cosmos_get("/cosmos/base/node/v1beta1/config", net)
            m = re.match(r"([\d.]+)" + re.escape(ch["denom"]), str(cfg.get("minimum_gas_price") or ""))
            if m and D(m.group(1)) > 0:
                price = D(m.group(1)) * D("1.5")
        except Exception:
            pass
    price = max(price, D(ch.get("floor") or 0))
    return int((price * COSMOS_GAS_LIMIT).to_integral_value(rounding=ROUND_UP))


async def cosmos_send_all(to, memo, net="atom"):
    """Отправляет всю родную монету сети за вычетом комиссии. Возвращает (txhash, отправлено в мин. единицах)."""
    ch = COSMOS_CHAINS[net]
    pk, pub, addr = cosmos_keys(net)
    acc = (await cosmos_get(f"/cosmos/auth/v1beta1/accounts/{addr}", net))["account"]
    acc = acc.get("base_account") or acc
    chain_id = (await cosmos_get("/cosmos/base/tendermint/v1beta1/node_info", net))["default_node_info"]["network"]
    fee = await cosmos_fee(net)
    amount = await cosmos_balance(net) - fee
    if amount <= 0:
        raise ExchangeError(f"{ch['title']}: на кошельке не хватает {ch['coin']} даже на комиссию")
    tx = cosmos_build_tx(addr, to, amount, memo, fee, COSMOS_GAS_LIMIT, pub,
                         int(acc.get("account_number") or 0), int(acc.get("sequence") or 0), chain_id,
                         lambda dg: cosmos_sign(dg, net), denom=ch["denom"])
    async with http().post(RPC_URLS[net] + "/cosmos/tx/v1beta1/txs", timeout=TIMEOUT,
                           json={"tx_bytes": base64.b64encode(tx).decode(), "mode": "BROADCAST_MODE_SYNC"}) as r:
        res = (await r.json(content_type=None)).get("tx_response") or {}
    if int(res.get("code") or 0) != 0:
        raise ExchangeError(f"{ch['title']}: транзакция отклонена: {res.get('raw_log') or res}")
    txhash = res.get("txhash")
    deadline = time.time() + 120
    while time.time() < deadline:
        await asyncio.sleep(3)
        try:
            got = (await cosmos_get(f"/cosmos/tx/v1beta1/txs/{txhash}", net)).get("tx_response") or {}
        except ExchangeError:
            continue  # ещё не в блоке
        if int(got.get("code") or 0) != 0:
            raise ExchangeError(f"{ch['title']}: транзакция {txhash} упала: {got.get('raw_log')}")
        return txhash, amount
    raise ExchangeError(f"{ch['title']}: транзакция {txhash} не подтвердилась за 2 минуты")


# ---- base58 ----
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(b):
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + out


def b58decode(s):
    n = 0
    for c in s:
        n = n * 58 + _B58.index(c)
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\0" * (len(s) - len(s.lstrip("1"))) + body


# ---- Solana ----
# Ключ ed25519: SOLANA_PRIVATE_KEY (base58 из Phantom — 64 байта, или JSON-массив
# байтов), иначе выводится из EVM_PRIVATE_KEY (те же 32 байта как seed ed25519).
# Перевод SOL (System Program) и SPL-токенов (Token / Token-2022, transferChecked,
# ATA получателя создаётся при необходимости). Legacy-транзакции, отправка через RPC.
SOLANA_PRIVATE_KEY = os.environ.get("SOLANA_PRIVATE_KEY")
SOL_SYSTEM = "11111111111111111111111111111111"
SOL_TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
SOL_TOKEN22 = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SOL_ATA = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
SOL_FEE_RESERVE = 3_000_000  # лампорты, оставляем на кошельке SOL под комиссии/ренту


_sol_keys = None


def sol_keys():
    """(приватный ключ ed25519, pubkey 32 байта, адрес base58)."""
    global _sol_keys
    if _sol_keys is None:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        raw = (SOLANA_PRIVATE_KEY or "").strip()
        if raw.startswith("["):
            seed = bytes(json.loads(raw))[:32]
        elif raw:
            seed = b58decode(raw)[:32]
        else:
            evm = (EVM_PRIVATE_KEY or "").strip()
            if not evm:
                raise ExchangeError("не задан SOLANA_PRIVATE_KEY (или EVM_PRIVATE_KEY) для Solana")
            seed = bytes.fromhex(evm[2:] if evm.startswith("0x") else evm)
        priv = Ed25519PrivateKey.from_private_bytes(seed)
        pub = priv.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        _sol_keys = (priv, pub, b58encode(pub))
    return _sol_keys


_ED_P = 2 ** 255 - 19
_ED_D = (-121665 * pow(121666, _ED_P - 2, _ED_P)) % _ED_P


def _on_curve(b32):
    """Лежит ли 32-байтовая строка на кривой ed25519 (для поиска PDA)."""
    y = int.from_bytes(b32, "little") & ((1 << 255) - 1)
    if y >= _ED_P:
        return False
    u = (y * y - 1) % _ED_P
    v = (_ED_D * y * y + 1) % _ED_P
    x2 = u * pow(v, _ED_P - 2, _ED_P) % _ED_P
    if x2 == 0:
        return True
    x = pow(x2, (_ED_P + 3) // 8, _ED_P)
    if (x * x - x2) % _ED_P != 0:
        x = x * pow(2, (_ED_P - 1) // 4, _ED_P) % _ED_P
    return (x * x - x2) % _ED_P == 0


def sol_find_pda(seeds, program):
    prog = b58decode(program)
    for bump in range(255, -1, -1):
        h = hashlib.sha256(b"".join(seeds) + bytes([bump]) + prog + b"ProgramDerivedAddress").digest()
        if not _on_curve(h):
            return b58encode(h)
    raise ExchangeError("Solana: не нашёл PDA")


def sol_ata(owner, mint, token_program=SOL_TOKEN):
    return sol_find_pda([b58decode(owner), b58decode(token_program), b58decode(mint)], SOL_ATA)


def _compact(n):
    out = bytearray()
    while True:
        b = n & 0x7f
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def sol_build_tx(payer, instructions, blockhash, sign_fn):
    """instructions: [(program, [(pubkey, is_signer, is_writable)], data)]. Legacy-сообщение."""
    metas = {payer: [True, True]}
    order = [payer]
    for prog, accs, _ in instructions:
        for pk, s_, w in accs:
            if pk not in metas:
                metas[pk] = [s_, w]
                order.append(pk)
            else:
                metas[pk][0] |= s_
                metas[pk][1] |= w
        if prog not in metas:
            metas[prog] = [False, False]
            order.append(prog)
    groups = ([k for k in order if metas[k] == [True, True]], [k for k in order if metas[k] == [True, False]],
              [k for k in order if metas[k] == [False, True]], [k for k in order if metas[k] == [False, False]])
    keys = groups[0] + groups[1] + groups[2] + groups[3]
    idx = {k: i for i, k in enumerate(keys)}
    msg = bytes([len(groups[0]) + len(groups[1]), len(groups[1]), len(groups[3])])
    msg += _compact(len(keys)) + b"".join(b58decode(k).rjust(32, b"\0") for k in keys)
    msg += b58decode(blockhash).rjust(32, b"\0")
    msg += _compact(len(instructions))
    for prog, accs, data in instructions:
        msg += bytes([idx[prog]]) + _compact(len(accs)) + bytes(idx[a[0]] for a in accs)
        msg += _compact(len(data)) + data
    return _compact(1) + sign_fn(msg) + msg


def sol_sign(msg):
    return sol_keys()[0].sign(msg)


async def sol_rpc(method, params):
    return await rpc("sol", method, params)


async def sol_token_program(mint):
    info = await sol_rpc("getAccountInfo", [mint, {"encoding": "base64"}])
    owner = ((info or {}).get("value") or {}).get("owner")
    if owner not in (SOL_TOKEN, SOL_TOKEN22):
        raise ExchangeError(f"Solana: {mint} — не SPL-токен")
    return owner


async def sol_token_accounts(owner, mint):
    res = await sol_rpc("getTokenAccountsByOwner", [owner, {"mint": mint}, {"encoding": "jsonParsed"}])
    out = []
    for a in (res or {}).get("value", []):
        amt = a["account"]["data"]["parsed"]["info"]["tokenAmount"]
        out.append((a["pubkey"], int(amt["amount"]), int(amt["decimals"])))
    return out


_sol_prog_cache = {}
_sol_scan_at = {}  # mint → когда последний раз искали токен-счета «тяжёлым» запросом
_sol_off_ata = set()  # mint, у которых монеты нашлись не на ATA: для них баланс только по всем счетам


async def sol_balance(mint):
    """Баланс кошелька бота. Токен — по его основному токен-счёту (ATA) лёгким запросом
    getTokenAccountBalance: публичная нода Solana жёстко ограничивает getTokenAccountsByOwner
    (ошибка 429 «Too many requests for a specific RPC call»). Нет ATA — монеты ещё не пришли;
    тогда раз в минуту проверяем и прочие токен-счета (вдруг биржа прислала не на ATA)."""
    addr = sol_keys()[2]
    if not mint:
        return int((await sol_rpc("getBalance", [addr]))["value"])
    prog = _sol_prog_cache.get(mint)
    if prog is None:
        prog = _sol_prog_cache[mint] = await sol_token_program(mint)
    try:
        res = await sol_rpc("getTokenAccountBalance", [sol_ata(addr, mint, prog)])
        amount = int(((res or {}).get("value") or {}).get("amount") or 0)
    except ExchangeError as e:
        if not re.search(r"could not find account|Invalid param|not found", str(e), re.I):
            raise
        amount = 0
    if mint not in _sol_off_ata and (amount > 0 or time.time() - _sol_scan_at.get(mint, 0) < 60):
        return amount
    _sol_scan_at[mint] = time.time()
    total = sum(a for _, a, _ in await sol_token_accounts(addr, mint))
    if total > amount:
        _sol_off_ata.add(mint)  # монеты лежат не только на ATA — дальше считаем по всем счетам
    return total


async def sol_decimals(mint):
    if not mint:
        return 9
    return int((await sol_rpc("getTokenSupply", [mint]))["value"]["decimals"])


async def sol_send_all(mint, to):
    addr = sol_keys()[2]
    bh = (await sol_rpc("getLatestBlockhash", [{"commitment": "finalized"}]))["value"]["blockhash"]
    if not mint:
        amount = await sol_balance(None) - 5000 - SOL_FEE_RESERVE
        if amount <= 0:
            raise ExchangeError("Solana: на кошельке нет SOL для пересылки")
        ix = [(SOL_SYSTEM, [(addr, True, True), (to, False, True)],
               (2).to_bytes(4, "little") + amount.to_bytes(8, "little"))]
    else:
        prog = await sol_token_program(mint)
        accs = sorted(await sol_token_accounts(addr, mint), key=lambda a: -a[1])
        if not accs or accs[0][1] <= 0:
            raise ExchangeError("Solana: на кошельке нет токенов для пересылки")
        src, amount, dec = accs[0]
        dest = sol_ata(to, mint, prog)
        ix = [
            # Создать ATA получателя, если его ещё нет (Idempotent — не падает, если есть).
            (SOL_ATA, [(addr, True, True), (dest, False, True), (to, False, False), (mint, False, False),
                       (SOL_SYSTEM, False, False), (prog, False, False)], bytes([1])),
            (prog, [(src, False, True), (mint, False, False), (dest, False, True), (addr, True, False)],
             bytes([12]) + amount.to_bytes(8, "little") + bytes([dec])),
        ]
    for attempt in range(4):
        tx = sol_build_tx(addr, ix, bh, sol_sign)
        try:
            sig = await sol_rpc("sendTransaction", [base64.b64encode(tx).decode(),
                                                    {"encoding": "base64", "preflightCommitment": "confirmed"}])
            break
        except ExchangeError as e:
            # Публичная нода иногда ещё не знает только что выданный blockhash (балансировщик
            # отдаёт запросы разным узлам). Транзакция отвергнута на симуляции — ничего не ушло,
            # безопасно повторить со свежим blockhash.
            if "BlockhashNotFound" not in str(e) or attempt == 3:
                raise
            await asyncio.sleep(2)
            bh = (await sol_rpc("getLatestBlockhash", [{"commitment": "confirmed"}]))["value"]["blockhash"]
    deadline = time.time() + 120
    while time.time() < deadline:
        await asyncio.sleep(3)
        st = ((await sol_rpc("getSignatureStatuses", [[sig]])) or {}).get("value", [None])[0]
        if st and st.get("err"):
            raise ExchangeError(f"Solana: транзакция {sig} упала: {st['err']}")
        if st and st.get("confirmationStatus") in ("confirmed", "finalized"):
            return sig, amount
    raise ExchangeError(f"Solana: транзакция {sig} не подтвердилась за 2 минуты")


# ---- Tron ----
# Ключ secp256k1 — тот же EVM_PRIVATE_KEY (TronLink импортирует тот же hex-ключ),
# адрес T… = base58check(0x41 + последние 20 байт keccak(pubkey)). Транзакции
# собирает нода TronGrid, мы только подписываем txID и отправляем.
TRON_API_KEY = os.environ.get("TRON_API_KEY")
TRC20_FEE_LIMIT = 30_000_000  # сан (30 TRX) — потолок сжигания на энергию для TRC20


def _b58check(payload):
    return b58encode(payload + hashlib.sha256(hashlib.sha256(payload).digest()).digest()[:4])


class TronNoGas(ExchangeError):
    """На кошельке бота в сети Tron нет TRX на комиссию — повтор не поможет, пока не пополнят."""


def tron_hex(addr):
    raw = b58decode(addr)
    return raw[:21]


_tron_keys = None


def tron_keys():
    """(ключ eth_keys, адрес T…)."""
    global _tron_keys
    if _tron_keys is None:
        from eth_keys import keys
        from eth_utils import keccak
        raw = (EVM_PRIVATE_KEY or "").strip()
        if not raw:
            raise ExchangeError("не задан EVM_PRIVATE_KEY для Tron")
        pk = keys.PrivateKey(bytes.fromhex(raw[2:] if raw.startswith("0x") else raw))
        addr = _b58check(b"\x41" + keccak(pk.public_key.to_bytes())[-20:])
        _tron_keys = (pk, addr)
    return _tron_keys


TRON_SPARES = ["https://tron-rpc.publicnode.com"]  # TronGrid без API-ключа часто режет по лимиту запросов
TRON_MIN_TRX = 30_000_000  # сан: TRX на кошельке для пересылки TRC20 (сжигание за энергию — до TRC20_FEE_LIMIT)


async def tron_post(path, body):
    """Запрос к ноде Tron. TronGrid ответил «лимит запросов» — сразу пробуем запасную ноду."""
    urls = [RPC_URLS["trx"]] + [u for u in TRON_SPARES if u != RPC_URLS["trx"]]
    err = None
    for i, base in enumerate(urls):
        headers = {"TRON-PRO-API-KEY": TRON_API_KEY} if TRON_API_KEY and "trongrid" in base else {}
        try:
            async with http().post(base + path, json=body, headers=headers, timeout=TIMEOUT) as r:
                data = await r.json(content_type=None)
        except (asyncio.TimeoutError, aiohttp.ClientError) as e:
            err = e
            continue
        if isinstance(data, dict) and data.get("Error"):
            err = ExchangeError(f"Tron {path}: {data['Error']}")
            if re.search(r"rate|exceeded|suspended|limit", str(data["Error"]), re.I) and i + 1 < len(urls):
                continue
            raise err
        return data
    raise err


def _abi_address(addr):
    return tron_hex(addr)[1:].hex().rjust(64, "0")


async def tron_const_call(contract, selector, param=""):
    res = await tron_post("/wallet/triggerconstantcontract", {
        "owner_address": tron_keys()[1], "contract_address": contract,
        "function_selector": selector, "parameter": param, "visible": True})
    out = (res.get("constant_result") or ["0"])[0]
    return int(out or "0", 16)


async def tron_balance(token):
    addr = tron_keys()[1]
    if not token:
        acc = await tron_post("/wallet/getaccount", {"address": addr, "visible": True})
        return int(acc.get("balance") or 0)
    return await tron_const_call(token, "balanceOf(address)", _abi_address(addr))


async def tron_decimals(token):
    return 6 if not token else await tron_const_call(token, "decimals()")


def tron_sign(txid_hex):
    """Подпись txID: r‖s‖v (65 байт, v = 0/1), как ждёт Tron."""
    return tron_keys()[0].sign_msg_hash(bytes.fromhex(txid_hex)).to_bytes().hex()


async def tron_send_all(token, to):
    addr = tron_keys()[1]
    if not token:
        amount = await tron_balance(None) - 2_000_000  # 2 TRX на bandwidth
        if amount <= 0:
            raise ExchangeError("Tron: на кошельке нет TRX для пересылки")
        tx = await tron_post("/wallet/createtransaction",
                             {"owner_address": addr, "to_address": to, "amount": amount, "visible": True})
    else:
        amount = await tron_balance(token)
        if amount <= 0:
            raise ExchangeError("Tron: на кошельке нет токенов для пересылки")
        trx = await tron_balance(None)
        if trx < TRON_MIN_TRX:
            raise TronNoGas(f"Tron: на кошельке бота {addr} {trx / 1e6:g} TRX — нечем заплатить комиссию за пересылку "
                            f"токенов на Gate. Пополни кошелёк на {TRON_MIN_TRX // 1_000_000}+ TRX — бот перешлёт сам.")
        res = await tron_post("/wallet/triggersmartcontract", {
            "owner_address": addr, "contract_address": token, "function_selector": "transfer(address,uint256)",
            "parameter": _abi_address(to) + format(amount, "x").rjust(64, "0"),
            "fee_limit": TRC20_FEE_LIMIT, "call_value": 0, "visible": True})
        tx = res.get("transaction") or {}
    if not tx.get("txID"):
        raise ExchangeError(f"Tron: нода не собрала транзакцию: {str(tx)[:200]}")
    tx["signature"] = [tron_sign(tx["txID"])]
    res = await tron_post("/wallet/broadcasttransaction", tx)
    if not res.get("result"):
        raise ExchangeError(f"Tron: транзакция отклонена: {res}")
    txid = tx["txID"]
    deadline = time.time() + 120
    while time.time() < deadline:
        await asyncio.sleep(4)
        info = await tron_post("/wallet/gettransactioninfobyid", {"value": txid})
        if info.get("id"):
            rcpt = (info.get("receipt") or {}).get("result")
            if token and rcpt not in (None, "SUCCESS"):
                raise ExchangeError(f"Tron: транзакция {txid} упала: {rcpt}")
            return txid, amount
    raise ExchangeError(f"Tron: транзакция {txid} не подтвердилась за 2 минуты")


# ---------- Ultima (ULTIMA) ----------
# Сеть Ultima — форк Tron (обозреватель ultimachain.info работает на «UltimaWeb» = TronWeb 6.0.4): API ноды
# /wallet/… как у Tron, подпись txID тем же ключом. Отличие — префикс адреса 0x44 (адреса U…), монета ULTIMA,
# 6 знаков. Сверено на настоящих переводах ULTIMA: txID = sha256(raw_data), из подписи восстанавливается
# адрес отправителя 0x44+keccak(pub)[-20:]; нода признаёт наш U-адрес. Транзакцию собирает нода — перед
# подписью проверяем, что собрано ровно то: перевод с нашего адреса на нужный, на нужную сумму.
ULTIMA_TX_BYTES = 300   # с запасом: перевод ~270 байт «трафика» (данные + подпись)


def ultima_address():
    from eth_utils import keccak
    return _b58check(b"\x44" + keccak(tron_keys()[0].public_key.to_bytes())[-20:])


def ultima_hex(addr):
    """U… → 21 байт (0x44 + 20); неверная контрольная сумма или чужая сеть — ошибка."""
    try:
        raw = b58decode(str(addr).strip())
    except Exception:
        raw = b""
    if len(raw) != 25 or raw[0] != 0x44 or hashlib.sha256(hashlib.sha256(raw[:21]).digest()).digest()[:4] != raw[21:]:
        raise ExchangeError(f"Ultima: это не адрес сети Ultima: {addr}")
    return raw[:21]


async def ultima_post(path, body):
    async with http().post(RPC_URLS["ultima"] + path, json=body, headers=HTX_HEADERS, timeout=TIMEOUT) as r:
        data = await r.json(content_type=None)
    if isinstance(data, dict) and data.get("Error"):
        raise ExchangeError(f"Ultima {path}: {data['Error']}")
    return data


async def ultima_balance():
    acc = await ultima_post("/wallet/getaccount", {"address": ultima_address(), "visible": True})
    return int(acc.get("balance") or 0)


async def _ultima_fee_reserve(addr):
    """Сколько оставить на комиссию: 0, если хватает бесплатного/своего трафика, иначе байты × цена байта."""
    net = await ultima_post("/wallet/getaccountnet", {"address": addr, "visible": True})
    free = (int(net.get("freeNetLimit") or 0) - int(net.get("freeNetUsed") or 0)
            + int(net.get("NetLimit") or 0) - int(net.get("NetUsed") or 0))
    if free >= ULTIMA_TX_BYTES:
        return 0
    params = await ultima_post("/wallet/getchainparameters", {})
    fee = next((int(p.get("value") or 0) for p in params.get("chainParameter") or [] if p.get("key") == "getTransactionFee"), 10)
    return ULTIMA_TX_BYTES * max(fee, 1) + 1000  # + немного на создание аккаунта получателя, если его нет


_ultima_lock = asyncio.Lock()


async def ultima_send_all(to):
    """Пересылает все ULTIMA кошелька бота на to. (txID, отправлено в 10^-6 ULTIMA)."""
    to_hex = ultima_hex(to)
    me = ultima_address()
    async with _ultima_lock:
        bal = await ultima_balance()
        amount = bal - await _ultima_fee_reserve(me)
        if amount <= 0:
            raise ExchangeError(f"Ultima: на кошельке {me} нет ULTIMA для пересылки")
        tx = await ultima_post("/wallet/createtransaction",
                               {"owner_address": me, "to_address": to, "amount": amount, "visible": True})
        raw_hex = tx.get("raw_data_hex") or ""
        v = (((tx.get("raw_data") or {}).get("contract") or [{}])[0].get("parameter") or {}).get("value") or {}
        raw = bytes.fromhex(raw_hex) if raw_hex else b""
        # Проверяем, что нода собрала ровно наш перевод, прежде чем подписывать.
        if (not tx.get("txID") or hashlib.sha256(raw).hexdigest() != tx["txID"]
                or v.get("owner_address") != me or v.get("to_address") != str(to).strip() or int(v.get("amount") or 0) != amount
                or ultima_hex(me) not in raw or to_hex not in raw or b"protocol.TransferContract" not in raw
                or _pb_varint(amount) not in raw):
            raise ExchangeError(f"Ultima: нода собрала не тот перевод — не подписываю: {str(tx)[:200]}")
        tx["signature"] = [tron_sign(tx["txID"])]
        res = await ultima_post("/wallet/broadcasttransaction", tx)
        if not res.get("result"):
            raise ExchangeError(f"Ultima: перевод отклонён: {str(res)[:200]}")
        txid = tx["txID"]
        deadline = time.time() + 180
        while time.time() < deadline:
            await asyncio.sleep(4)
            info = await ultima_post("/wallet/gettransactioninfobyid", {"value": txid})
            if info.get("id"):
                return txid, amount
        raise ExchangeError(f"Ultima: перевод {txid} не подтвердился за 3 мин — проверь в ultimachain.info")


# ================= APTOS (только пополнение HTX в USDT) =================
# Перевод USDt (fungible asset) — вызов 0x1::primary_fungible_store::transfer; транзакцию
# собираем в BCS сами и подписываем ed25519, отправляем через REST ноды.

APTOS_NODE = (os.environ.get("APTOS_RPC_URL") or "https://fullnode.mainnet.aptoslabs.com/v1").rstrip("/")
APTOS_USDT = "0x357b0b74bc833e95a115ad22604854d6b0fca151cecd94111770e5d6ffc9dc2b"  # USDt (Tether), 6 знаков
APTOS_KEY_SOURCE = {"from": "env" if APTOS_PRIVATE_KEY else None}


def set_aptos_key(raw, source):
    """Ключ Aptos из /arb_key (хранится в Upstash) — важнее переменной окружения."""
    global APTOS_PRIVATE_KEY, _aptos_keys
    APTOS_PRIVATE_KEY = raw or None
    APTOS_KEY_SOURCE["from"] = source if raw else None
    _aptos_keys = None


APTOS_MAX_GAS = 20000  # лимит газа на перевод (минимум у Aptos — около 10 000; тратится в разы меньше)
_aptos_keys = None


def aptos_keys():
    """(приватный ключ ed25519, pubkey 32 байта, адрес 0x…)."""
    global _aptos_keys
    if _aptos_keys is None:
        raw = (APTOS_PRIVATE_KEY or "").strip()
        if raw.lower().startswith("ed25519-priv-"):  # формат AIP-80
            raw = raw[len("ed25519-priv-"):]
        if not raw:
            raw = (EVM_PRIVATE_KEY or "").strip()
            if not raw:
                raise ExchangeError("не задан APTOS_PRIVATE_KEY (или EVM_PRIVATE_KEY) для Aptos")
        _aptos_keys = _aptos_derive(raw)
    return _aptos_keys


def _aptos_derive(raw):
    """Ключ (64 hex) → (приватный ed25519, pubkey, адрес Aptos)."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives import serialization
    hx = raw[2:] if raw.lower().startswith("0x") else raw
    if not re.fullmatch(r"[0-9a-fA-F]{64}", hx):
        raise ExchangeError("APTOS_PRIVATE_KEY: нужен ключ ed25519 — 64 hex-символа")
    priv = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(hx))
    pub = priv.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return priv, pub, "0x" + hashlib.sha3_256(pub + b"\x00").hexdigest()  # схема ed25519 = 0x00


def relay_aptos_keys():
    """Кошелёк Aptos промежуточного кошелька — из того же ключа /arb_key relay (как у бота из EVM-ключа). None — ключа нет."""
    if not RELAY["key"]:
        return None
    if RELAY.get("apt_for") != RELAY["key"]:
        RELAY.update(apt=_aptos_derive(RELAY["key"]), apt_for=RELAY["key"])
        print(f"[arb] промежуточный кошелёк в Aptos: {RELAY['apt'][2]}", flush=True)
    return RELAY["apt"]


async def aptos_req(method, path, body=None, raw=None):
    url = f"{APTOS_NODE}{path}"
    kw = {"timeout": TIMEOUT}
    if raw is not None:
        kw.update(data=raw, headers={"Content-Type": "application/x.aptos.signed_transaction+bcs"})
    elif body is not None:
        kw["json"] = body
    async with http().request(method, url, **kw) as r:
        text = await r.text()
        status = r.status
    try:
        data = json.loads(text)
    except Exception:
        raise ExchangeError(f"Aptos {path}: HTTP {status} {text[:200]}")
    if status >= 400:
        msg = data.get("message") if isinstance(data, dict) else text[:200]
        raise ExchangeError(f"Aptos {path}: {msg} ({(data or {}).get('error_code') or status})")
    return data


async def aptos_view(function, type_args, args):
    return await aptos_req("POST", "/view", {"function": function, "type_arguments": type_args, "arguments": args})


async def aptos_usdt_balance(keys=None):
    """USDt на кошельке бота (или keys) в Aptos, в минимальных единицах (6 знаков)."""
    res = await aptos_view("0x1::primary_fungible_store::balance", ["0x1::fungible_asset::Metadata"],
                           [(keys or aptos_keys())[2], APTOS_USDT])
    return int(res[0])


async def aptos_apt_balance(keys=None):
    """APT на газ, в октах (8 знаков). Аккаунта ещё нет — 0."""
    try:
        res = await aptos_view("0x1::coin::balance", ["0x1::aptos_coin::AptosCoin"], [(keys or aptos_keys())[2]])
        return int(res[0])
    except ExchangeError:
        return 0


def _apt_addr(a):
    return bytes.fromhex(a[2:].rjust(64, "0") if a.lower().startswith("0x") else a.rjust(64, "0"))


def _bcs_str(x):
    b = x.encode()
    return _uleb(len(b)) + b


def _aptos_transfer_payload(to, amount):
    """TransactionPayload::EntryFunction — primary_fungible_store::transfer<fungible_asset::Metadata>(USDt, to, amount)."""
    args = [_apt_addr(APTOS_USDT), _apt_addr(to), int(amount).to_bytes(8, "little")]
    type_tag = (b"\x07" + _apt_addr("0x1") + _bcs_str("fungible_asset") + _bcs_str("Metadata") + _uleb(0))
    return (b"\x02" + _apt_addr("0x1") + _bcs_str("primary_fungible_store") + _bcs_str("transfer")
            + _uleb(1) + type_tag + _uleb(len(args)) + b"".join(_uleb(len(a)) + a for a in args))


def _aptos_signed_tx(seq, payload, gas_price, expires, chain_id, keys=None):
    priv, pub, addr = keys or aptos_keys()
    raw = (_apt_addr(addr) + int(seq).to_bytes(8, "little") + payload
           + APTOS_MAX_GAS.to_bytes(8, "little") + int(gas_price).to_bytes(8, "little")
           + int(expires).to_bytes(8, "little") + bytes([chain_id]))
    sig = priv.sign(hashlib.sha3_256(b"APTOS::RawTransaction").digest() + raw)
    return raw + b"\x00" + _uleb(32) + pub + _uleb(64) + sig  # аутентификатор Ed25519


async def aptos_send_usdt(to, amount, keys=None):
    """Переводит amount (единицы USDt) на адрес to с кошелька бота (или keys). Возвращает хэш, когда транзакция прошла."""
    _, _, addr = keys or aptos_keys()
    info, gas = await asyncio.gather(aptos_req("GET", ""), aptos_req("GET", "/estimate_gas_price"))
    try:
        seq = int((await aptos_req("GET", f"/accounts/{addr}"))["sequence_number"])
    except ExchangeError as e:
        if "account_not_found" not in str(e).lower() and "404" not in str(e):
            raise
        seq = 0
    price = int(gas.get("gas_estimate") or 100)
    tx = _aptos_signed_tx(seq, _aptos_transfer_payload(to, amount), price, int(time.time()) + 120,
                          int(info["chain_id"]), keys)
    txh = (await aptos_req("POST", "/transactions", raw=tx))["hash"]
    for _ in range(40):
        await asyncio.sleep(3)
        try:
            t = await aptos_req("GET", f"/transactions/by_hash/{txh}")
        except ExchangeError:
            continue
        if t.get("type") == "pending_transaction":
            continue
        if t.get("success"):
            return txh
        raise ExchangeError(f"Aptos: перевод не прошёл ({t.get('vm_status')}), tx {txh}")
    raise ExchangeError(f"Aptos: транзакция {txh} не подтвердилась за 2 минуты")


# ---------- IOST ----------
# Адрес в IOST — имя аккаунта (5–11 символов), а не строка из ключа: аккаунт заводят в кошельке (TokenPocket и т.п.), боту дают
# имя и приватный ключ: /arb_key iost ИМЯ КЛЮЧ. Комиссию (газ) даёт залог IOST на аккаунте и он сам восстанавливается —
# монеты за перевод не списываются, поэтому пересылаем весь баланс.
# Байты для подписи — как в официальном iost.js (0.1.22): числа big-endian, строки с длиной впереди, sha3-256, подпись
# издателя ed25519; газ × 100. Настоящий вывод HTX (27.12) израсходовал 9 140 газа.
IOST_GAS_LIMIT = 100000
IOST_GAS_MIN = 30000        # меньше на аккаунте — перевод может не пройти
IOST_NAME = re.compile(r"[a-z0-9_]{5,11}\Z")
IOST = {"name": None, "priv": None, "pub": None}


def set_iost_key(name, key):
    """Имя аккаунта и приватный ключ (base58, ed25519: 64 или 32 байта). None — убрать."""
    if not name:
        IOST.update(name=None, priv=None, pub=None)
        return
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives import serialization
    if not IOST_NAME.fullmatch(name):
        raise ExchangeError("имя аккаунта IOST — 5–11 символов: маленькие латинские буквы, цифры и _")
    try:
        raw = _b58d(key)
    except ValueError:
        raw = b""
    if len(raw) not in (32, 64):
        raise ExchangeError("это не приватный ключ IOST (нужен ключ ed25519 в base58, обычно 87–88 символов)")
    priv = Ed25519PrivateKey.from_private_bytes(raw[:32])
    pub = priv.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    if len(raw) == 64 and raw[32:] != pub:
        raise ExchangeError("ключ IOST повреждён: его части не сходятся — скопируй ещё раз целиком")
    IOST.update(name=name, priv=priv, pub=pub)


def iost_account_name():
    if not IOST["name"]:
        raise ExchangeError("нужен аккаунт IOST: заведи его в кошельке и задай боту — /arb_key iost ИМЯ КЛЮЧ")
    return IOST["name"]


async def iost_req(path, body=None):
    url = RPC_URLS["iost"] + path
    async with (http().post(url, json=body, timeout=TIMEOUT) if body is not None else http().get(url, timeout=TIMEOUT)) as r:
        text, status = await r.text(), r.status
    try:
        data = json.loads(text)
    except ValueError:
        raise aiohttp.ClientError(f"IOST {path.split('/')[1]}: HTTP {status}")  # не ответ сети, а сбой — не «отказ»
    if not isinstance(data, dict) or data.get("code") or status >= 400:
        raise ExchangeError(f"IOST {path.split('/')[1]}: {str((data or {}).get('message') if isinstance(data, dict) else data)[:200]}")
    return data


async def iost_account(name):
    return await iost_req(f"/getAccount/{name}/true")


def iost_raw(acc):
    """Баланс аккаунта в 10^-8 IOST."""
    return int(D(str(acc.get("balance_string") or acc.get("balance") or 0)) * D(10) ** 8)


def iost_key_ok(acc):
    """Может ли ключ бота один подписывать переводы этого аккаунта."""
    p = ((acc.get("permissions") or {}).get("active") or {})
    mine = _b58e(IOST["pub"])
    return any(i.get("id") == mine and i.get("is_key_pair") and int(i.get("weight") or 0) >= int(p.get("threshold") or 1)
               for i in p.get("items") or [])


_iost_ok = {"t": 0.0}


async def iost_ready():
    """Перед покупкой: аккаунт задан, ключ от него, газа хватает — иначе купленное застряло бы. Хорошая проверка — кэш 5 мин."""
    name = iost_account_name()
    if time.time() - _iost_ok["t"] < 300:
        return
    acc = await iost_account(name)
    if not iost_key_ok(acc):
        raise ExchangeError(f"ключ не подходит к аккаунту IOST {name} — задай заново: /arb_key iost ИМЯ КЛЮЧ")
    gas = float((acc.get("gas_info") or {}).get("current_total") or 0)
    if gas < IOST_GAS_MIN:
        raise ExchangeError(f"на аккаунте IOST {name} мало газа ({gas:.0f}, нужно от {IOST_GAS_MIN}) — внеси в залог на газ ещё 10 IOST")
    _iost_ok["t"] = time.time()


def _iost_bytes(tx, sigs=None):
    """Байты транзакции для подписи издателя (sigs — подписи других подписантов, у нас их нет)."""
    i4, i8 = (lambda n: int(n).to_bytes(4, "big", signed=True)), (lambda n: int(n).to_bytes(8, "big", signed=True))
    st = lambda x: i4(len(x)) + x
    out = (i8(tx["time"]) + i8(tx["expiration"]) + i8(tx["gas_ratio"] * 100) + i8(tx["gas_limit"] * 100) + i8(tx["delay"])
           + i4(tx["chain_id"]) + i4(0) + i4(len(tx["signers"])))
    out += b"".join(st(x.encode()) for x in tx["signers"]) + i4(len(tx["actions"]))
    for a in tx["actions"]:
        out += st(st(a["contract"].encode()) + st(a["action_name"].encode()) + st(a["data"].encode()))
    out += i4(len(tx["amount_limit"]))
    for a in tx["amount_limit"]:
        out += st(st(a["token"].encode()) + st(a["value"].encode()))
    return out + i4(len(sigs or [])) + b"".join(st(x) for x in sigs or [])


def iost_transfer_tx(to, amount, memo="", now_ns=None):
    """Подписанный перевод IOST: тело для /sendTx."""
    now, me = now_ns or time.time_ns(), IOST["name"]
    data = json.dumps(["iost", me, to, amount, memo or ""], separators=(",", ":"), ensure_ascii=False)
    tx = {"time": now, "expiration": now + 90 * 10 ** 9, "gas_ratio": 1, "gas_limit": IOST_GAS_LIMIT, "delay": 0, "chain_id": 1024,
          "signers": [], "actions": [{"contract": "token.iost", "action_name": "transfer", "data": data}],
          "amount_limit": [{"token": "iost", "value": amount}], "signatures": []}
    sig = IOST["priv"].sign(hashlib.sha3_256(_iost_bytes(tx)).digest())
    b64 = lambda b: base64.b64encode(b).decode()
    return dict(tx, publisher=me, publisher_sigs=[{"algorithm": "ED25519", "public_key": b64(IOST["pub"]), "signature": b64(sig)}])


_iost_lock = asyncio.Lock()


async def iost_send_all(to, memo=None):
    """Пересылает все IOST аккаунта бота на to с memo. (хэш, отправлено в 10^-8)."""
    to, name = str(to).strip(), iost_account_name()
    if not IOST_NAME.fullmatch(to):
        raise ExchangeError(f"IOST: это не имя аккаунта: {to}")
    if to == name:
        raise ExchangeError("IOST: адрес биржи совпал с кошельком бота — не отправляю")
    async with _iost_lock:
        await iost_account(to)  # нет такого аккаунта — ошибка до отправки
        acc = await iost_account(name)
        raw = iost_raw(acc)
        if raw <= 0:
            raise ExchangeError(f"IOST: на кошельке {name} нет IOST для пересылки")
        if float((acc.get("gas_info") or {}).get("current_total") or 0) < IOST_GAS_MIN:
            raise ExchangeError(f"IOST: на кошельке {name} не хватает газа — внеси в залог на газ ещё 10 IOST")
        amount = format((D(raw) / D(10) ** 8).quantize(D("0.00000001")), "f").rstrip("0").rstrip(".")
        tx_hash = (await iost_req("/sendTx", iost_transfer_tx(to, amount, memo))).get("hash")
        if not tx_hash:
            raise ExchangeError("IOST: нода не вернула хэш перевода")
        deadline = time.time() + 150  # перевод действует 90 сек.: позже он уже не пройдёт
        while time.time() < deadline:
            await asyncio.sleep(3)
            try:
                r = await iost_req(f"/getTxReceiptByTxHash/{tx_hash}")
            except (ExchangeError, aiohttp.ClientError, asyncio.TimeoutError):
                continue  # ещё не в блоке
            if r.get("status_code") == "SUCCESS":
                return tx_hash, raw
            if r.get("status_code"):
                raise ExchangeError(f"IOST: перевод {tx_hash} не прошёл: {r['status_code']} {str(r.get('message') or '')[:120]}")
        raise ExchangeError(f"IOST: перевод {tx_hash} не подтвердился за 2,5 мин — проверь в iostscan.com")


# ---------- Telos: HTX (Telos Zero) → мост → Telos EVM → BingX ----------
# HTX выводит TLOS в Telos Zero на аккаунт человека (имя из 12 букв), BingX принимает в Telos EVM. Мост — перевод TLOS на
# eosio.evm с адресом 0x… в memo: монеты сразу появляются на этом адресе в EVM. Дальше — с промежуточного кошелька на BingX.
# Аккаунт — человека, поэтому: ключ бота отдельный (право htxbot, разрешён только eosio.token::transfer, заводится в Anchor),
# и отправляем только то, что сами вывели с HTX: приход ищем в истории по сумме вывода, остальные TLOS на аккаунте не наши.
# Перевод идёт двумя шагами; где остановились — в arb["telos"]["leg"], чтобы перезапуск ничего не потерял и не удвоил.
TELOS_CHAIN = "4667b205c6838ef70ff7988f6e8257e8be0e1284a2f59699054a018f743b1d11"
TELOS_NODES = [RPC_URLS["telos"], "https://telos.greymass.com", "https://telos.eu.eosamsterdam.net"]
TELOS_PERM = "htxbot"
TELOS_EVM_ID = 40
TELOS_NAME = re.compile(r"[a-z1-5.]{1,12}\Z")
_telos_ok = {"t": 0.0}


def _telos_name(s):
    """Имя аккаунта Telos → 8 байт (как в eosio: 12 символов по 5 бит + 13-й 4 бита)."""
    val = lambda c: ord(c) - 97 + 6 if "a" <= c <= "z" else ord(c) - 49 + 1 if "1" <= c <= "5" else 0
    n = 0
    for i in range(13):
        c = val(s[i]) if i < len(s) else 0
        n |= (c & 31) << (64 - 5 * (i + 1)) if i < 12 else c & 15
    return n.to_bytes(8, "little")


def _telos_str(b):
    b = b.encode() if isinstance(b, str) else b
    return _uleb(len(b)) + b


def _telos_asset(q):
    """q — в 0.0001 TLOS."""
    return int(q).to_bytes(8, "little") + b"\x04TLOS\0\0\0"


def _telos_action(code, name, actor, perm, data):
    return (_telos_name(code) + _telos_name(name) + _uleb(1) + _telos_name(actor) + _telos_name(perm) + _telos_str(data))


def telos_key():
    """(ключ eth_keys, сжатый pubkey): свой ключ бота для Telos — из его EVM-ключа, сам EVM-ключ в Telos не светим."""
    from eth_keys import keys
    evm = (EVM_PRIVATE_KEY or "").strip()
    if not evm:
        raise ExchangeError("не задан EVM_PRIVATE_KEY для Telos")
    pk = keys.PrivateKey(hashlib.sha256(b"htx-mexc telos v1:" + bytes.fromhex(evm[2:] if evm.startswith("0x") else evm)).digest())
    return pk, pk.public_key.to_compressed_bytes()


def telos_pub():
    pub = telos_key()[1]
    return "EOS" + _b58e(pub + _ripemd160(pub)[:4])


def telos_sign(packed):
    """Подпись SIG_K1_… или None, если она вышла не «канонической» — тогда транзакцию надо чуть изменить."""
    sig = telos_key()[0].sign_msg_hash(hashlib.sha256(bytes.fromhex(TELOS_CHAIN) + packed + bytes(32)).digest())
    r, s = sig.r.to_bytes(32, "big"), sig.s.to_bytes(32, "big")
    if r[0] & 0x80 or (r[0] == 0 and not r[1] & 0x80) or s[0] & 0x80 or (s[0] == 0 and not s[1] & 0x80):
        return None
    raw = bytes([sig.v + 31]) + r + s
    return "SIG_K1_" + _b58e(raw + _ripemd160(raw + b"K1")[:4])


def telos_transfer_tx(info, acct, to, q, memo):
    """Подписанный перевод TLOS: (байты, подпись, id, когда истекает)."""
    head = datetime.datetime.fromisoformat(info["head_block_time"]).replace(tzinfo=datetime.timezone.utc).timestamp()
    ref = bytes.fromhex(info["last_irreversible_block_id"])
    data = _telos_name(acct) + _telos_name(to) + _telos_asset(q) + _telos_str(memo)
    action = _telos_action("eosio.token", "transfer", acct, TELOS_PERM, data)
    for i in range(100):
        exp = int(head) + 90 + i
        packed = (exp.to_bytes(4, "little") + (int(info["last_irreversible_block_num"]) & 0xFFFF).to_bytes(2, "little") + ref[8:12]
                  + b"\0\0\0" + b"\0" + _uleb(1) + action + b"\0")
        sig = telos_sign(packed)
        if sig:
            return packed, sig, hashlib.sha256(packed).hexdigest(), exp
    raise ExchangeError("Telos: не вышло подписать перевод")


def telos_link(acct):
    """Ссылка для Anchor: добавить аккаунту право htxbot с ключом бота и разрешить ему только переводы TLOS (формат ESR, версия 2)."""
    auth = ((1).to_bytes(4, "little") + _uleb(1) + b"\0" + telos_key()[1] + (1).to_bytes(2, "little") + _uleb(0) + _uleb(0))
    a1 = _telos_action("eosio", "updateauth", acct, "active", _telos_name(acct) + _telos_name(TELOS_PERM) + _telos_name("active") + auth)
    a2 = _telos_action("eosio", "linkauth", acct, "active", _telos_name(acct) + _telos_name("eosio.token") + _telos_name("transfer") + _telos_name(TELOS_PERM))
    req = b"\x02" + b"\x01" + bytes.fromhex(TELOS_CHAIN) + b"\x01" + _uleb(2) + a1 + a2 + b"\x01" + _telos_str("") + _uleb(0)
    return base64.urlsafe_b64encode(req).decode().rstrip("=")


async def telos_req(path, body=None):
    """Запрос к сети Telos; нода не ответила — следующая. История (/v2/) есть только у первой."""
    last = None
    for base in TELOS_NODES if path.startswith("/v1/") else TELOS_NODES[:1]:
        try:
            async with (http().post(base + path, json=body, timeout=TIMEOUT) if body is not None else http().get(base + path, timeout=TIMEOUT)) as r:
                data = json.loads(await r.text())
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            last = e
            continue
        if isinstance(data, dict) and data.get("error"):
            err = data["error"]
            det = "; ".join(str(x.get("message")) for x in err.get("details") or []) if isinstance(err, dict) else str(err)
            raise ExchangeError(f"Telos: {(det or str(data.get('message')))[:250]}")
        return data
    raise aiohttp.ClientError(f"Telos: ноды не ответили ({type(last).__name__})")


def telos_account():
    acct = (arb.get("telos") or {}).get("acct")
    if not acct:
        raise ExchangeError("не подключён аккаунт Telos — /arb_telos ИМЯ_АККАУНТА")
    return acct


async def telos_check(acct):
    """Почему бот пока не может переводить с этого аккаунта ('' — может)."""
    if not RELAY["acct"]:
        return "не задан промежуточный кошелёк (/arb_key relay) — TLOS из моста принимает он"
    a = await telos_req("/v1/chain/get_account", {"account_name": acct})
    pub = telos_pub()
    perm = next((p for p in a.get("permissions") or [] if p.get("perm_name") == TELOS_PERM), None)
    if not perm or not any(k.get("key") == pub and int(k.get("weight") or 0) >= int(perm["required_auth"].get("threshold") or 1)
                           for k in perm["required_auth"].get("keys") or []):
        return "ключ бота ещё не добавлен к аккаунту (право htxbot)"
    if not any(x.get("account") == "eosio.token" and x.get("action") == "transfer" for x in perm.get("linked_actions") or []):
        return "ключу бота ещё не разрешены переводы TLOS"
    if int((a.get("cpu_limit") or {}).get("available") or 0) < 3000 or int((a.get("net_limit") or {}).get("available") or 0) < 500:
        return "на аккаунте кончились ресурсы сети (CPU/NET) — обычно восстанавливаются за сутки"
    return ""


async def telos_ready():
    acct = telos_account()
    if (VENUE.get() or "gate") != "bingx":
        raise ExchangeError("TLOS через мост вожу только на BingX")
    if time.time() - _telos_ok["t"] < 300:
        return
    why = await telos_check(acct)
    if why:
        raise ExchangeError(f"Telos, аккаунт {acct}: {why}")
    _telos_ok["t"] = time.time()


async def telos_arrived():
    """Наши TLOS, пришедшие с HTX и ещё не отправленные: (сколько в 0.0001 TLOS, [транзакции]). Сверяем с суммами выводов сделки."""
    acct, d = telos_account(), deals.get("TLOS")
    want = [b for b in (d or {}).get("batches") or [] if not b.get("tz")]  # tz — приход этой партии уже отправлен
    if not want or (d["cfg"].get("net") != "telos"):
        return 0, []
    after = datetime.datetime.fromtimestamp(min(b["at"] for b in want) - 60, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    r = await telos_req(f"/v2/history/get_actions?account={acct}&filter=eosio.token:transfer&after={after}&limit=100&sort=asc")
    used, total, ids = set(arb["telos"].get("used") or []), 0, []
    for b in sorted(want, key=lambda b: b["at"]):
        for a in r.get("actions") or []:
            x = (a.get("act") or {}).get("data") or {}
            if x.get("to") != acct or x.get("from") in (acct, "eosio.evm") or a["trx_id"] in used:
                continue
            q = D(str(x.get("quantity") or "0 TLOS").split()[0]) if str(x.get("quantity") or "").endswith(" TLOS") else D(str(x.get("amount") or 0))
            if abs(q - D(b["amount"])) <= D("0.01"):
                used.add(a["trx_id"])
                ids.append((a["trx_id"], b))
                total += int(q * 10000)
                break
    return total, ids


async def telos_balance():
    leg = (arb.get("telos") or {}).get("leg")
    return leg["q"] if leg else (await telos_arrived())[0]


_telos_lock = asyncio.Lock()


# 29.12 в 22:57 бот купил TLOS, а запись о покупке не сохранилась (Upstash закрылся) и сервер перезагрузился: монеты пришли на
# аккаунт Telos, сделки по ним нет. Забираем этот один приход: мост → BingX → «остатки», их продаёт left_step. Дальше выключено.
LOST_FROM, LOST_TO, LOST_COST = "2026-12-29T22:57:00", "2026-12-29T23:00:00", D("10.9403")


async def telos_lost_step():
    """True — закончено (или нечего забирать). Состояние в arb["telos"]["lost"]: перезапуск продолжит с того же места."""
    st = arb.get("telos") or {}
    x = st.get("lost") or {}
    if x.get("st") == "done" or not st.get("acct"):
        return True
    if not x:
        if "TLOS" in deals or "TLOS" in _fix_busy or st.get("leg") or halted() or arb["dry_run"] or _stopping["on"] or "TLOS" not in arb["coins"]:
            return False
        _fix_busy.add("TLOS")  # пока монеты едут, новую сделку TLOS не начинаем: приняла бы их за свои
        try:
            r = await telos_req(f"/v2/history/get_actions?account={st['acct']}&filter=eosio.token:transfer&after={LOST_FROM}.000Z&before={LOST_TO}.000Z&limit=20&sort=asc")
            got = {a["trx_id"]: a["act"]["data"] for a in r.get("actions") or [] if a["act"]["data"].get("to") == st["acct"]
                   and str(a["act"]["data"].get("from")).startswith("htx") and a["trx_id"] not in (st.get("used") or [])}
            bal = D(str((await telos_req("/v1/chain/get_account", {"account_name": st["acct"]})).get("core_liquid_balance") or "0 TLOS").split()[0])
            q = D(str(next((v.get("quantity") or v.get("amount") or 0 for v in got.values()))).split()[0]) if len(got) == 1 else D(0)
            if q <= 0 or bal < q:
                print(f"[arb] TLOS без сделки: приходов {len(got)}, на аккаунте {fmt(bal)} — забирать нечего", flush=True)
                st["lost"] = {"st": "done"}
                await save()
                _fix_busy.discard("TLOS")
                return True
            with in_venue("bingx"):
                res = await resolve_coin("TLOS", arb["coins"]["TLOS"])
                to, memo = await gate_deposit_address("TLOS", res["gate_net"])
                base = await gate_total("TLOS")
            if memo or not re.fullmatch(r"0x[0-9a-fA-F]{40}", str(to)):
                raise ExchangeError("BingX дал неожиданный адрес TLOS")
            if "TLOS" in deals or st.get("leg") or halted() or _stopping["on"]:
                raise ExchangeError("пока проверял, стало занято — повторю")
            x = st["lost"] = {"st": "send", "q": str(q), "base": str(base), "t": time.time()}
            st["leg"] = {"q": int(q * 10000), "ids": list(got), "to": to, "st": 1, "t": time.time()}
            await save()
        except BaseException:
            _fix_busy.discard("TLOS")
            raise
    _fix_busy.add("TLOS")
    if x["st"] == "send":
        if halted() or _stopping["on"]:
            return False
        if st.get("leg"):
            with sending("застрявшие TLOS"):
                tx, _ = await telos_send_all(st["leg"]["to"])
            print(f"[arb] TLOS без сделки: {x['q']} шт. отправлены на BingX, tx {tx}", flush=True)
        x.update(st="wait", t=time.time())
        await save()
    with in_venue("bingx"):
        came = await gate_total("TLOS") - D(x["base"])
    q = D(x["q"])
    if came < q * D("0.9"):
        if time.time() - x["t"] > 3600 and not x.get("warned"):
            x["warned"] = True
            await save()
            await notify(f"⏳ <b>TLOS</b>: застрявшие {fmt(q)} шт. отправил на BingX, но час прошёл, а он их не зачислил. Жду дальше, новых сделок TLOS пока не начинаю.")
        return False
    q = min(q, came)
    left = arb.setdefault("left", {}).setdefault("bingx:TLOS", {"q": "0", "cost": "0"})
    left["q"], left["cost"] = str(D(left["q"]) + q), str(D(left["cost"]) + LOST_COST)
    x["st"] = "done"
    await save()
    _fix_busy.discard("TLOS")
    await notify(f"✅ <b>TLOS</b>: застрявшие {fmt(q)} шт. дошли до BingX, ставлю на продажу.")
    return True


async def telos_lost_loop():
    while True:
        await asyncio.sleep(20)
        try:
            if store["loaded"] and await telos_lost_step():
                return
        except Exception as e:
            print(f"[arb] TLOS без сделки: {type(e).__name__} {_err(e)[:200]}", flush=True)


async def telos_send_all(to):
    """Наши TLOS с аккаунта → мост → промежуточный кошелёк → to (0x…). (хэш в Telos EVM, отправлено в 0.0001 TLOS)."""
    st = arb.setdefault("telos", {})
    async with _telos_lock:
        acct, relay = telos_account(), RELAY["acct"]
        if not relay:
            raise ExchangeError("Telos: не задан промежуточный кошелёк (/arb_key relay)")
        leg = st.get("leg")
        if not leg:
            if not re.fullmatch(r"0x[0-9a-fA-F]{40}", str(to)):
                raise ExchangeError(f"Telos: адрес биржи не похож на адрес Telos EVM: {to}")
            q, ids = await telos_arrived()
            if q <= 0:
                raise ExchangeError(f"Telos: на кошельке {acct} нет пришедших с HTX монет")
            for i, b in ids:
                b["tz"] = i
            leg = st["leg"] = {"q": q, "ids": [i for i, _ in ids], "to": to, "st": 1, "t": time.time()}
            await save()
        net = await _evm_net_by_chain_id(TELOS_EVM_ID, "Telos EVM")
        if leg["st"] == 1:
            await _telos_bridge(acct, relay.address, leg)
        tx = await _telos_out(net, relay, leg)
        st["used"] = ((st.get("used") or []) + leg["ids"])[-300:]
        st.pop("leg")
        await save()
        return tx, leg["sent"]


async def _telos_bridge(acct, evm, leg):
    """Шаг 1: перевод на eosio.evm. Номер транзакции запоминаем до отправки: ответ мог потеряться, а перевод — пройти."""
    for _ in range(60):
        if leg.get("trx"):
            r = await telos_req(f"/v2/history/get_transaction?id={leg['trx']}")
            if r.get("executed"):
                leg["st"] = 2
                await save()
                return
            seen = datetime.datetime.fromisoformat(r["last_indexed_block_time"]).replace(tzinfo=datetime.timezone.utc).timestamp()
            if seen < leg["exp"] + 30:  # история ещё не дошла до срока перевода — он мог пройти
                await asyncio.sleep(3)
                continue
            leg.pop("trx")  # истекла и в сеть не попала — подписываем заново
        a = await telos_req("/v1/chain/get_account", {"account_name": acct})
        if int(D(str(a.get("core_liquid_balance") or "0 TLOS").split()[0]) * 10000) < leg["q"]:
            raise ExchangeError(f"Telos: на аккаунте {acct} меньше TLOS, чем пришло с HTX ({fmt(D(leg['q']) / 10000)}) — их кто-то перевёл")
        packed, sig, trx, exp = telos_transfer_tx(await telos_req("/v1/chain/get_info"), acct, "eosio.evm", leg["q"], evm.lower())
        leg.update(trx=trx, exp=exp)
        await save()
        try:
            await telos_req("/v1/chain/send_transaction", {"signatures": [sig], "compression": "none", "packed_context_free_data": "",
                                                           "packed_trx": packed.hex()})
        except ExchangeError as e:
            if "duplicate" not in str(e).lower():
                leg.pop("trx")  # сеть явно отказала — перевода нет
                await save()
                raise
        await asyncio.sleep(3)
    raise ExchangeError("Telos: мост не подтвердил перевод за 3 минуты — проверяю дальше")


async def _telos_out(net, relay, leg):
    """Шаг 2: Telos EVM → биржа. Номер очередной отправки (nonce) запоминаем до неё — по нему видно, ушла ли она до сбоя."""
    want = leg["q"] * 10 ** 14
    if "nonce" in leg and int(await rpc(net, "eth_getTransactionCount", [relay.address, "latest"]), 16) > leg["nonce"]:
        leg.setdefault("sent", leg["q"])
        return leg.get("tx") or ""
    if "nonce" in leg and int(await rpc(net, "eth_getTransactionCount", [relay.address, "pending"]), 16) > leg["nonce"]:
        raise ExchangeError("Telos: отправка на биржу ещё не подтвердилась в Telos EVM — жду")
    for _ in range(40):
        if await evm_balance(net, None, relay) >= want:
            break
        await asyncio.sleep(3)
    else:
        raise ExchangeError("Telos: мост перевёл, а в Telos EVM монет пока не видно — проверяю дальше")
    leg["nonce"] = int(await rpc(net, "eth_getTransactionCount", [relay.address, "pending"]), 16)
    await save()
    tx, wei = await evm_send_all(net, None, leg["to"], want, relay)
    leg.update(tx=tx, sent=wei // 10 ** 14)
    return tx


def is_theta_net(net):
    return (arb.get("networks", {}).get(net) or {}).get("chain_id") == THETA_CHAIN_ID


def theta_native(net, coin):
    """THETA в сети Theta — родная монета (не EVM-токен)."""
    return is_theta_net(net) and str(coin).upper() == "THETA"


async def theta_rpc(method, params):
    body = {"jsonrpc": "2.0", "method": method, "params": [params], "id": 1}
    async with http().post(THETA_RPC, json=body, timeout=aiohttp.ClientTimeout(total=20)) as r:
        data = await r.json(content_type=None)
    if data.get("error"):
        raise ExchangeError(f"Theta {method}: {data['error'].get('message') or data['error']}")
    return data.get("result") or {}


async def theta_account(address):
    """(theta_wei, tfuel_wei, sequence) аккаунта в сети Theta; аккаунта ещё нет — нули."""
    try:
        r = await theta_rpc("theta.GetAccount", {"address": address})
    except ExchangeError as e:
        if "not found" in str(e).lower():
            return 0, 0, 0
        raise
    c = r.get("coins") or {}
    return int(c.get("thetawei") or 0), int(c.get("tfuelwei") or 0), int(r.get("sequence") or 0)


def _theta_send_tx(sender, to, theta_wei, sequence, sig):
    """Тело SendTx Theta (RLP): [комиссия, [вход], [выход]]; монеты — [THETA wei, TFUEL wei]."""
    return [[0, THETA_FEE_WEI],
            [[bytes.fromhex(sender[2:]), [theta_wei, THETA_FEE_WEI], sequence, sig]],
            [[bytes.fromhex(to[2:]), [theta_wei, 0]]]]


def theta_sign_send(acct, to, theta_wei, sequence, chain="mainnet"):
    """Подписанный перевод THETA (hex для theta.BroadcastRawTransaction) и его хэш.
    Подписывается «пустая» Ethereum-транзакция, у которой в поле данных — сама транзакция Theta
    (так Theta совместима с кошельками Ethereum): keccak(rlp([0,0,0,0x00…,0, sign_bytes])), подпись r|s|v, v=0/1.
    Формат сверен с настоящим переводом THETA с кошелька бота (тот же хэш и адрес из подписи)."""
    import rlp
    from eth_utils import keccak
    from eth_keys import keys as eth_keys
    sender = acct.address.lower()
    sign_bytes = rlp.encode(chain.encode()) + rlp.encode(2) + rlp.encode(
        _theta_send_tx(sender, to.lower(), theta_wei, sequence, b""))
    h = keccak(rlp.encode([0, 0, 0, b"\x00" * 20, 0, sign_bytes]))
    sig = eth_keys.PrivateKey(bytes(acct.key)).sign_msg_hash(h)
    sig_b = sig.r.to_bytes(32, "big") + sig.s.to_bytes(32, "big") + bytes([sig.v])
    raw = rlp.encode(2) + rlp.encode(_theta_send_tx(sender, to.lower(), theta_wei, sequence, sig_b))
    return raw.hex(), "0x" + keccak(raw).hex()


_theta_lock = asyncio.Lock()


async def theta_send_all(net, to, amount=None, acct=None):
    """Пересылает THETA с кошелька бота (или acct) на to: всю или не больше amount (wei). Комиссия — 0.3 TFUEL с того же кошелька.
    Возвращает (tx_hash, отправлено THETA wei)."""
    from eth_utils import is_address
    if not is_address(to):
        raise ExchangeError(f"Theta: адрес получателя не похож на адрес Theta: {to}")
    acct = acct or evm_account(net)
    async with _theta_lock:
        theta_wei, tfuel_wei, seq = await theta_account(acct.address)
        if amount is not None:
            theta_wei = min(theta_wei, int(amount))
        if theta_wei <= 0:
            raise ExchangeError("Theta: на кошельке нет THETA для пересылки")
        if tfuel_wei < THETA_FEE_WEI:
            raise ExchangeError(f"Theta: на кошельке {acct.address} нет 0.3 TFUEL на комиссию перевода — пополни TFUEL")
        raw, tx_hash = theta_sign_send(acct, to, theta_wei, seq + 1)
        await theta_rpc("theta.BroadcastRawTransactionAsync", {"tx_bytes": raw})
        deadline = time.time() + 300
        while time.time() < deadline:
            await asyncio.sleep(4)
            try:
                st = await theta_rpc("theta.GetTransaction", {"hash": tx_hash})
            except ExchangeError:
                continue
            if st.get("status") == "finalized":
                return tx_hash, theta_wei
        raise ExchangeError(f"Theta: перевод {tx_hash} не подтвердился за 5 мин — проверь в эксплорере")


# ---------- Waves ----------
# Кошелёк бота в Waves — его EVM-ключ: адрес 3P… — те же 20 байт, что 0x… (Waves поддерживает
# кошельки MetaMask). Принимаем WAVES с HTX на 3P…, пересылаем на Gate «Ethereum-подобной» транзакцией
# через шлюз ноды (/eth). Всё сверено с нодой mainnet: chain id 87; сумма value = вейвлеты × 10^10;
# gasPrice строго 10 gwei; gasLimit = комиссия в вейвлетах (0.001 WAVES = 100000); nonce = время в мс;
# id транзакции = base58(keccak(raw)); адрес отправителя нода выводит из подписи — совпадает с нашим 3P.
WAVES_CHAIN = 87
WAVES_GAS_PRICE = 10 ** 10
WAVES_SCALE = 10 ** 10          # value в шлюзе = вейвлеты × 10^10
WAVES_FEE = 100000              # 0.001 WAVES — минимальная комиссия перевода
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _b58e(b):
    n, out = int.from_bytes(b, "big"), ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + out


def _b58d(s):
    n = 0
    for c in s:
        n = n * 58 + _B58.index(c)
    b = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return b"\0" * (len(s) - len(s.lstrip("1"))) + b


def _waves_checksum(b):
    from eth_utils import keccak
    return keccak(hashlib.blake2b(b, digest_size=32).digest())[:4]


def eth_to_waves(addr):
    """0x… → 3P… (тот же аккаунт в Waves)."""
    body = bytes([1, WAVES_CHAIN]) + bytes.fromhex(addr[2:].lower())
    return _b58e(body + _waves_checksum(body))


def waves_to_eth(addr):
    """3P… → 0x…; адрес чужой сети или с неверной контрольной суммой — ошибка."""
    try:
        raw = _b58d(str(addr).strip())
    except ValueError:
        raw = b""
    if len(raw) != 26 or raw[0] != 1 or raw[1] != WAVES_CHAIN or _waves_checksum(raw[:22]) != raw[22:]:
        raise ExchangeError(f"Waves: это не адрес основной сети Waves: {addr}")
    return "0x" + raw[2:22].hex()


async def waves_get(path):
    # Нода отвечает 403 на клиентов, которые представляются Python — ходим как браузер.
    async with http().get(RPC_URLS["waves"] + path, headers=HTX_HEADERS, timeout=TIMEOUT) as r:
        if r.status == 404:
            return None
        data = await r.json(content_type=None)
    if isinstance(data, dict) and data.get("error") and r.status >= 400:
        raise ExchangeError(f"Waves {path}: {data.get('message') or data.get('error')}")
    return data


async def waves_eth(method, params):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    async with http().post(RPC_URLS["waves"] + "/eth", json=body, headers=HTX_HEADERS, timeout=TIMEOUT) as r:
        data = await r.json(content_type=None)
    res = data.get("result") if isinstance(data, dict) else None
    if isinstance(data, dict) and data.get("error"):
        raise ExchangeError(f"Waves {method}: {data['error'].get('message') or data['error']}")
    if isinstance(res, dict) and res.get("error"):
        raise ExchangeError(f"Waves {method}: {res.get('message') or res.get('error')}")
    return res


async def waves_balance(address):
    """Доступные WAVES (вейвлеты) на адресе 3P…."""
    d = await waves_get(f"/addresses/balance/details/{address}")
    return int((d or {}).get("available") or 0)


_waves_lock = asyncio.Lock()


async def waves_send_all(to):
    """Пересылает все доступные WAVES кошелька бота на 3P-адрес to (комиссия 0.001 WAVES из них же).
    Возвращает (id транзакции, отправлено вейвлетов)."""
    from eth_utils import keccak, to_checksum_address
    to_eth = to_checksum_address(waves_to_eth(to))  # заодно проверка адреса Gate (сеть W, контрольная сумма)
    acct = evm_account("waves")
    me = eth_to_waves(acct.address)
    async with _waves_lock:
        avail = await waves_balance(me)
        amount = avail - WAVES_FEE
        if amount <= 0:
            raise ExchangeError(f"Waves: на кошельке {me} нет WAVES для пересылки (доступно {avail / 1e8:g})")
        tx = {"to": to_eth, "value": amount * WAVES_SCALE, "gas": WAVES_FEE, "gasPrice": WAVES_GAS_PRICE,
              "nonce": int(time.time() * 1000), "chainId": WAVES_CHAIN, "data": b""}
        signed = acct.sign_transaction(tx)
        raw = bytes(getattr(signed, "raw_transaction", None) or getattr(signed, "rawTransaction"))
        tx_id = _b58e(keccak(raw))
        await waves_eth("eth_sendRawTransaction", ["0x" + raw.hex()])
        deadline = time.time() + 300
        while time.time() < deadline:
            await asyncio.sleep(4)
            try:
                info = await waves_get(f"/transactions/info/{tx_id}")
            except ExchangeError:
                continue
            if info and info.get("height"):
                if info.get("applicationStatus") not in (None, "succeeded"):
                    raise ExchangeError(f"Waves: перевод {tx_id} не прошёл ({info.get('applicationStatus')})")
                return tx_id, amount
        raise ExchangeError(f"Waves: перевод {tx_id} не подтвердился за 5 мин — проверь в wavesexplorer.com")


# ---------- MultiversX (EGLD) ----------
# Ключ ed25519 (не EVM): EGLD_PRIVATE_KEY (hex, 32 байта или 64 — секрет+публичный), а если не задан —
# детерминированно из EVM-ключа бота (sha256 с меткой), так кошелёк всегда восстановим из того же ключа.
# Адрес erd1… = bech32 публичного ключа. Перевод: JSON с полями строго в порядке nonce, value, receiver,
# sender, gasPrice, gasLimit, chainID, version (options = 0 не пишется), подпись ed25519 этих байт.
# Сверено: подпись настоящего перевода EGLD проверяется ровно по этим байтам; шлюз mainnet принимает
# подпись бота (отказ только «insufficient funds» у пустого кошелька, испорченная — «invalid signature»).
EGLD_PRIVATE_KEY = os.environ.get("EGLD_PRIVATE_KEY", "")
EGLD_GAS_LIMIT = 50000
_egld_keys = None


def egld_keys():
    """(приватный ключ ed25519, публичный ключ bytes, адрес erd1…)."""
    global _egld_keys
    if _egld_keys is None:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        raw = EGLD_PRIVATE_KEY.strip()
        if raw:
            b = bytes.fromhex(raw[2:] if raw.startswith("0x") else raw)
            seed = b[:32]
        else:
            evm = (EVM_PRIVATE_KEY or "").strip()
            if not evm:
                raise ExchangeError("не задан EVM_PRIVATE_KEY (или EGLD_PRIVATE_KEY) для MultiversX")
            seed = hashlib.sha256(b"htx-mexc egld v1:" + bytes.fromhex(evm[2:] if evm.startswith("0x") else evm)).digest()
        priv = Ed25519PrivateKey.from_private_bytes(seed)
        pub = priv.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        _egld_keys = (priv, pub, _bech32_encode("erd", pub))
    return _egld_keys


def egld_check_address(addr):
    try:
        hrp, data = bech32_decode(str(addr).strip())
    except (ValueError, IndexError):
        hrp, data = "", b""
    if hrp != "erd" or len(data) != 32:
        raise ExchangeError(f"MultiversX: это не адрес erd1…: {addr}")
    return str(addr).strip().lower()


async def egld_gw(path, body=None):
    url = RPC_URLS["egld"] + path
    kw = {"headers": HTX_HEADERS, "timeout": TIMEOUT}
    async with (http().post(url, json=body, **kw) if body is not None else http().get(url, **kw)) as r:
        data = await r.json(content_type=None)
    if not isinstance(data, dict) or data.get("error"):
        raise ExchangeError(f"MultiversX {path}: {(data or {}).get('error') if isinstance(data, dict) else data}")
    return data.get("data") or {}


async def egld_account(addr):
    """(баланс в 10^-18 EGLD, nonce)."""
    a = (await egld_gw(f"/address/{addr}")).get("account") or {}
    return int(a.get("balance") or 0), int(a.get("nonce") or 0)


_egld_lock = asyncio.Lock()


async def egld_send_all(to):
    """Пересылает весь EGLD кошелька бота на to (за вычетом комиссии сети). (хэш, отправлено)."""
    to = egld_check_address(to)
    priv, _, me = egld_keys()
    async with _egld_lock:
        cfg = (await egld_gw("/network/config")).get("config") or {}
        gas_price = int(cfg.get("erd_min_gas_price") or 10 ** 9)
        chain = str(cfg.get("erd_chain_id") or "1")
        bal, nonce = await egld_account(me)
        amount = bal - EGLD_GAS_LIMIT * gas_price
        if amount <= 0:
            raise ExchangeError(f"MultiversX: на кошельке {me} нет EGLD для пересылки")
        tx = {"nonce": nonce, "value": str(amount), "receiver": to, "sender": me, "gasPrice": gas_price,
              "gasLimit": EGLD_GAS_LIMIT, "chainID": chain, "version": 2}
        tx["signature"] = priv.sign(json.dumps(tx, separators=(",", ":")).encode()).hex()
        tx_hash = (await egld_gw("/transaction/send", tx)).get("txHash")
        if not tx_hash:
            raise ExchangeError("MultiversX: шлюз не вернул хэш перевода")
        deadline = time.time() + 300
        while time.time() < deadline:
            await asyncio.sleep(6)
            try:
                st = (await egld_gw(f"/transaction/{tx_hash}/status")).get("status")
            except ExchangeError:
                continue
            if st == "success":
                return tx_hash, amount
            if st in ("fail", "invalid"):
                raise ExchangeError(f"MultiversX: перевод {tx_hash} не прошёл ({st})")
        raise ExchangeError(f"MultiversX: перевод {tx_hash} не подтвердился за 5 мин — проверь в explorer.multiversx.com")


# ---------- Mina (MINA) ----------
# Подпись, адреса и GraphQL — в mina.py. Ключ свой, выводится из EVM-ключа бота (как у MultiversX).
MINA_NODES = list(dict.fromkeys([RPC_URLS["mina"], "https://api.minascan.io/node/mainnet/v1/graphql",
                                 "https://mina-mainnet-graphql.aurowallet.com/graphql"]))
_mina_keys = None
_mina_lock = asyncio.Lock()


def mina_keys():
    """(секретное число, точка, адрес B62…)."""
    global _mina_keys
    if _mina_keys is None:
        evm = (EVM_PRIVATE_KEY or "").strip()
        if not evm:
            raise ExchangeError("не задан EVM_PRIVATE_KEY для Mina")
        _mina_keys = mina.keys(bytes.fromhex(evm[2:] if evm.startswith("0x") else evm))
    return _mina_keys


async def mina_balance():
    try:
        acc = await mina.account(http(), MINA_NODES, mina_keys()[2])
    except mina.MinaError as e:
        raise ExchangeError(str(e)) from None
    return acc[0] if acc else 0


async def mina_send_all(to, memo=None, only=None):
    async with _mina_lock:
        try:
            return await mina.send_all(http(), MINA_NODES, mina_keys(), to, memo, only)
        except mina.MinaError as e:
            raise ExchangeError(str(e)) from None


MINA_PROBE = D(5)  # на адрес биржи, которого ещё нет в сети: 1 MINA сеть заберёт за открытие счёта


async def _venue_deposits(coin, since):
    """Депозиты монеты на бирже продажи, вместе с ещё не зачисленными: [(статус, сумма, tx, отклонён ли)]."""
    where, ms = VENUE.get() or "gate", int(since * 1000)
    if where == "bybit":
        rows = (await by_req("/v5/asset/deposit/query-record", {"coin": coin.upper(), "startTime": ms, "limit": 50})).get("rows") or []
        return [(str(x.get("status")), str(x.get("amount")), str(x.get("txID") or ""), str(x.get("status")) == "4") for x in rows]
    if where == "bingx":
        r = await bx_req("/openApi/api/v3/capital/deposit/hisrec", {"coin": coin.upper(), "startTime": ms, "limit": 100})
        rows = (r.get("data") or r.get("list") or []) if isinstance(r, dict) else r or []
        return [(str(x.get("status")), str(x.get("amount")), str(x.get("txId") or ""), str(x.get("status")) not in ("0", "1", "6")) for x in rows]
    rows = await gate_req("GET", "/wallet/deposits", {"currency": coin.upper(), "from": int(since), "to": int(time.time()), "limit": 50}) or []
    return [(str(x.get("status")), str(x.get("amount")), str(x.get("txid") or ""),
             str(x.get("status")).upper() in ("CANCEL", "FAIL", "INVALID")) for x in rows]


async def mina_probe_seen(coin, p):
    """Биржа показала пробный перевод в твоих депозитах — адрес твой, подтверждений можно не ждать."""
    if p["tx"] == "?":
        return False
    there = venue_title(VENUE.get())
    try:
        rows = await _venue_deposits(coin, p["t"] - 600)
    except Exception as e:  # список не прочитался — дождёмся зачисления на баланс, как обычно
        print(f"[arb] {coin}: депозиты {there} не прочитал: {_err(e)[:150]}", flush=True)
        return False
    seen = [[st, amount, tx[:12]] for st, amount, tx, _ in rows]
    if seen != p.get("seen"):
        p["seen"] = seen
        print(f"[arb] {coin}: депозиты на {there} после пробы: {seen}", flush=True)
    return any(tx.strip() == p["tx"] and not bad for _, _, tx, bad in rows)


async def mina_probe_ok(coin, address, memo):
    """Можно ли отправлять всё на этот адрес биржи. Адрес уже есть в сети — да. Ещё нет — сначала пробная сумма (одна на
    адрес, запись — до отправки), и только когда биржа её зачислит, остальное."""
    book = arb.setdefault("mina_probe", {})
    p = book.get(address)
    if p and p.get("ok"):
        return True
    there = venue_title(VENUE.get())
    if not p or not p.get("tx"):
        try:
            exists = await mina.account(http(), MINA_NODES, address)
        except mina.MinaError as e:
            raise ExchangeError(str(e)) from None
        if not p and exists:
            return True
        if not p:
            p = book[address] = {"t": time.time(), "base": str(await gate_total(coin))}
            await save()
        if exists:
            p["tx"] = "?"  # проба дошла, а бот перезапустился, не записав хэш
        else:
            with sending(f"пробный перевод {coin}"):
                p["tx"], sent = await mina_send_all(address, memo, int(MINA_PROBE * D(10) ** 9))
            await save()
            await notify(f"🧪 <b>{coin}</b>: адреса {there} ещё нет в сети Mina, поэтому сначала отправил пробные {fmt(D(sent) / D(10) ** 9)} шт."
                         + (f" (memo <code>{html.escape(str(memo))}</code>)" if memo else " (без memo)")
                         + f"\nОстальное — когда биржа их зачислит.\ntx: <code>{p['tx']}</code>")
        await save()
    if await gate_total(coin) - D(p["base"]) >= MINA_PROBE * D("0.5") or await mina_probe_seen(coin, p):
        p["ok"] = True
        await save()
        await notify(f"✅ <b>{coin}</b>: {there} увидел пробный перевод за {_dur(time.time() - p['t'])} — отправляю остальное.")
        return True
    if time.time() - p["t"] > 3 * 3600:
        await note_once(f"minaprobe:{address}", f"⚠️ <b>{coin}</b>: {there} за 3 часа не зачислил пробный перевод <code>{p['tx']}</code>. "
                                                f"Остальное лежит на кошельке бота, не отправляю.", every=DAILY)
    return False


# ---------- eCash (XEC) ----------
# Модель как у Bitcoin: на адресе «монетки» (UTXO), перевод собирается из них. Ключ — EVM-ключ бота
# (та же кривая secp256k1), адрес ecash:q… = cashaddr от hash160 сжатого публичного ключа (P2PKH).
# Подпись — ECDSA (low-S, DER) по правилам eCash: sighash 0x41 (ALL|FORKID), дайджест BIP143.
# Сверено на настоящей транзакции eCash: наши сериализация (тот же txid) и дайджест — подписи входов сходятся.
# Монетки и отправка — индексатор Chronik (официальный, им пользуется кошелёк Cashtab), ответы protobuf.
# 1 XEC = 100 сатоши.
XEC_FEE_PER_BYTE = 2   # минимум сети 1 сат/байт — берём с запасом (перевод стоит доли цента)
XEC_DUST = 546
_SECP_N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141


def _cashaddr_polymod(values):
    c = 1
    for d in values:
        c0 = c >> 35
        c = ((c & 0x07ffffffff) << 5) ^ d
        for i, g in enumerate((0x98f2bc8e61, 0x79b76d99e2, 0xf33e5fb3c4, 0xae2eabe2a8, 0x1e4f43e470)):
            if (c0 >> i) & 1:
                c ^= g
    return c ^ 1


def cashaddr_encode(prefix, ver, h):
    acc = bits = 0
    data = []
    for b in bytes([ver]) + h:
        acc = (acc << 8) | b
        bits += 8
        while bits >= 5:
            bits -= 5
            data.append((acc >> bits) & 31)
    if bits:
        data.append((acc << (5 - bits)) & 31)
    pm = _cashaddr_polymod([ord(c) & 31 for c in prefix] + [0] + data + [0] * 8)
    return prefix + ":" + "".join(_BECH32[x] for x in data + [(pm >> 5 * (7 - i)) & 31 for i in range(8)])


def xec_script_for(addr):
    """ecash:q…/p… → скрипт выхода (P2PKH / P2SH). Неверная контрольная сумма или чужая сеть — ошибка."""
    a = str(addr).strip().lower()
    prefix, _, rest = a.rpartition(":")
    prefix = prefix or "ecash"
    try:
        data = [_BECH32.index(c) for c in rest]
    except ValueError:
        data = []
    if prefix != "ecash" or len(data) < 9 or _cashaddr_polymod([ord(c) & 31 for c in prefix] + [0] + data) != 0:
        raise ExchangeError(f"eCash: это не адрес ecash:…: {addr}")
    acc = bits = 0
    raw = []
    for v in data[:-8]:
        acc = (acc << 5) | v
        bits += 5
        while bits >= 8:
            bits -= 8
            raw.append((acc >> bits) & 0xff)
    ver, h = raw[0], bytes(raw[1:21])
    if len(raw) < 21 or len(h) != 20:
        raise ExchangeError(f"eCash: неверная длина адреса: {addr}")
    if ver == 0:
        return b"\x76\xa9\x14" + h + b"\x88\xac"
    if ver == 8:
        return b"\xa9\x14" + h + b"\x87"
    raise ExchangeError(f"eCash: неизвестный тип адреса ({ver}): {addr}")


def xec_keys():
    """(приватный ключ eth_keys, сжатый публичный ключ, hash160, адрес ecash:q…)."""
    from eth_keys import keys as eth_keys
    pk = eth_keys.PrivateKey(bytes(evm_account("xec").key))
    pub = pk.public_key.to_compressed_bytes()
    h = _ripemd160(hashlib.sha256(pub).digest())
    return pk, pub, h, cashaddr_encode("ecash", 0, h)


def _pb_fields(b):
    """Простейший разбор protobuf: [(номер поля, значение)] — int или bytes."""
    i, out = 0, []
    while i < len(b):
        key, i = _pb_read_varint(b, i)
        f, t = key >> 3, key & 7
        if t == 0:
            v, i = _pb_read_varint(b, i)
        elif t == 2:
            ln, i = _pb_read_varint(b, i)
            v, i = b[i:i + ln], i + ln
        elif t == 1:
            v, i = b[i:i + 8], i + 8
        elif t == 5:
            v, i = b[i:i + 4], i + 4
        else:
            raise ExchangeError("eCash: не разобрал ответ Chronik")
        out.append((f, v))
    return out


def _pb_read_varint(b, i):
    x = shift = 0
    while True:
        c = b[i]
        i += 1
        x |= (c & 0x7f) << shift
        shift += 7
        if c < 0x80:
            return x, i


async def xec_chronik(path, body=None):
    url = RPC_URLS["xec"] + path
    kw = {"headers": HTX_HEADERS, "timeout": TIMEOUT}
    if body is not None:
        kw["headers"] = dict(HTX_HEADERS, **{"Content-Type": "application/x-protobuf"})
    async with (http().post(url, data=body, **kw) if body is not None else http().get(url, **kw)) as r:
        data = await r.read()
        if r.status >= 400:
            msg = next((v.decode(errors="replace") for f, v in _pb_fields(data) if f == 2 and isinstance(v, bytes)), "")
            raise ExchangeError(f"eCash Chronik {path.split('/')[1]}: HTTP {r.status} {msg or data[:120]!r}")
    return data


async def xec_utxos():
    """Монетки кошелька бота без токенов: [(txid в порядке байтов транзакции, номер выхода, сатоши)]."""
    h = xec_keys()[2]
    out = []
    for f, u in _pb_fields(await xec_chronik(f"/script/p2pkh/{h.hex()}/utxos")):
        if f != 2:
            continue
        fields = dict(_pb_fields(u))
        if 6 in fields:  # на монетке токен — плоский перевод его сжёг бы; не трогаем
            continue
        op = dict(_pb_fields(fields.get(1, b"")))
        txid, idx, sats = op.get(1, b""), int(op.get(2, 0)), int(fields.get(5, 0))
        if len(txid) == 32 and sats > 0:
            out.append((txid, idx, sats))
    return out


def _varint(n):
    import struct
    return bytes([n]) if n < 0xfd else (b"\xfd" + struct.pack("<H", n) if n <= 0xffff else b"\xfe" + struct.pack("<I", n))


def xec_build_tx(pk, pub, utxos, out_script, amount):
    """Подписанная транзакция: все монетки → один выход. (raw bytes, txid для показа)."""
    import struct
    dsha = lambda b: hashlib.sha256(hashlib.sha256(b).digest()).digest()
    my_script = b"\x76\xa9\x14" + _ripemd160(hashlib.sha256(pub).digest()) + b"\x88\xac"
    ver, lock, seq = struct.pack("<I", 2), struct.pack("<I", 0), b"\xff\xff\xff\xff"
    outs = struct.pack("<q", amount) + _varint(len(out_script)) + out_script
    prevs = [txid + struct.pack("<I", idx) for txid, idx, _ in utxos]
    hp, hs, ho = dsha(b"".join(prevs)), dsha(seq * len(utxos)), dsha(outs)
    ins = []
    for (txid, idx, sats), prev in zip(utxos, prevs):
        pre = (ver + hp + hs + prev + _varint(len(my_script)) + my_script + struct.pack("<q", sats) + seq + ho + lock
               + struct.pack("<I", 0x41))
        sig = pk.sign_msg_hash(dsha(pre))
        r, s_ = sig.r, sig.s
        if s_ > _SECP_N // 2:
            s_ = _SECP_N - s_  # low-S — иначе узел отклонит подпись
        def der_int(x):
            b = x.to_bytes((x.bit_length() + 7) // 8 or 1, "big")
            return b"\x00" + b if b[0] & 0x80 else b
        rb, sb = der_int(r), der_int(s_)
        der = b"\x30" + bytes([4 + len(rb) + len(sb)]) + b"\x02" + bytes([len(rb)]) + rb + b"\x02" + bytes([len(sb)]) + sb
        sig_push = der + b"\x41"
        script_sig = bytes([len(sig_push)]) + sig_push + bytes([len(pub)]) + pub
        ins.append(prev + _varint(len(script_sig)) + script_sig + seq)
    raw = ver + _varint(len(ins)) + b"".join(ins) + b"\x01" + outs + lock
    return raw, dsha(raw)[::-1].hex()


_xec_lock = asyncio.Lock()


async def xec_send_all(to):
    """Пересылает все XEC кошелька бота на адрес to. (txid, отправлено сатоши)."""
    out_script = xec_script_for(to)
    pk, pub, _, me = xec_keys()
    async with _xec_lock:
        utxos = await xec_utxos()
        total = sum(u[2] for u in utxos)
        size = 10 + 148 * len(utxos) + 34
        fee = size * XEC_FEE_PER_BYTE
        amount = total - fee
        if not utxos or amount < XEC_DUST:
            raise ExchangeError(f"eCash: на кошельке {me} нет XEC для пересылки")
        raw, txid = xec_build_tx(pk, pub, utxos, out_script, amount)
        body = b"\x0a" + _pb_varint(len(raw)) + raw  # BroadcastTxRequest{raw_tx = 1}
        await xec_chronik("/broadcast-tx", body)
        return txid, amount


def wallet_address(net):
    if net == "telos":
        return telos_account()
    if net == "iost":
        return iost_account_name()
    if net == "mina":
        return mina_keys()[2]
    if net == "ultima":
        return ultima_address()
    if net == "xec":
        return xec_keys()[3]
    if net == "egld":
        return egld_keys()[2]
    if net == "waves":
        return eth_to_waves(evm_account("waves").address)
    if net == "sol":
        return sol_keys()[2]
    if net == "trx":
        return tron_keys()[1]
    if net == "sui":
        return sui_keys()[2]
    if net in COSMOS_CHAINS:
        return cosmos_keys(net)[2]
    return evm_account(net).address


async def wallet_balance(net, token):
    if token == THETA_TOKEN:
        return (await theta_account(evm_account(net).address))[0]
    if net == "telos":
        return await telos_balance()
    if net == "iost":
        return iost_raw(await iost_account(iost_account_name()))
    if net == "waves":
        return await waves_balance(wallet_address("waves"))
    if net == "egld":
        return (await egld_account(wallet_address("egld")))[0]
    if net == "xec":
        return sum(u[2] for u in await xec_utxos())
    if net == "mina":
        return await mina_balance()
    if net == "ultima":
        return await ultima_balance()
    if net == "sol":
        return await sol_balance(token)
    if net == "trx":
        return await tron_balance(token)
    if net == "sui":
        return await sui_balance(token)
    if net in COSMOS_CHAINS:
        return await cosmos_balance(net)
    return await evm_balance(net, token)


async def wallet_decimals(net, token):
    if token == THETA_TOKEN:
        return 18
    if net in ("waves", "iost"):
        return 8
    if net == "telos":
        return 4
    if net == "egld":
        return 18
    if net == "xec":
        return 2  # 1 XEC = 100 сатоши
    if net == "mina":
        return 9
    if net == "ultima":
        return 6
    if net == "sol":
        return await sol_decimals(token)
    if net == "trx":
        return await tron_decimals(token)
    if net == "sui":
        return await sui_decimals(token)
    if net in COSMOS_CHAINS:
        return 6
    return await evm_decimals(net, token)


async def wallet_send_all(net, token, to, memo=None):
    if token == THETA_TOKEN:
        return await theta_send_all(net, to)
    if net == "telos":
        if memo:
            raise ExchangeError("Telos: биржа требует memo, а в Telos EVM его не передать")
        return await telos_send_all(to)
    if net == "iost":
        return await iost_send_all(to, memo)
    if net == "waves":
        if memo:
            raise ExchangeError("Waves: Gate требует memo — эта сеть в боте memo не передаёт")
        return await waves_send_all(to)
    if net == "egld":
        if memo:
            raise ExchangeError("MultiversX: Gate требует memo — эта сеть в боте memo не передаёт")
        return await egld_send_all(to)
    if net == "xec":
        if memo:
            raise ExchangeError("eCash: Gate требует memo — эта сеть в боте memo не передаёт")
        return await xec_send_all(to)
    if net == "mina":
        return await mina_send_all(to, memo)
    if net == "ultima":
        if memo:
            raise ExchangeError("Ultima: Gate требует memo — эта сеть в боте memo не передаёт")
        return await ultima_send_all(to)
    if net == "sol":
        return await sol_send_all(token, to)
    if net == "trx":
        return await tron_send_all(token, to)
    if net == "sui":
        return await sui_send_all(token, to)
    if net in COSMOS_CHAINS:
        return await cosmos_send_all(to, memo, net)
    return await evm_send_all(net, token, to)


async def tx_gas(net, token, tx):
    """Комиссия сети, фактически списанная с кошелька за перевод tx: (монета газа, сколько).
    Только для токенов: у родной монеты сети комиссия уже вычтена из пересланного количества."""
    if not token:
        return None
    if token == THETA_TOKEN:
        return "TFUEL", D(THETA_FEE_WEI) / D(10) ** 18
    if net == "trx":
        info = await tron_post("/wallet/gettransactioninfobyid", {"value": tx})
        if not info.get("id"):
            raise ExchangeError(f"Tron: нет данных о переводе {tx}")
        return "TRX", D(info.get("fee") or 0) / D(10) ** 6
    if net == "sol":
        r = await sol_rpc("getTransaction", [tx, {"encoding": "json", "maxSupportedTransactionVersion": 0,
                                                  "commitment": "confirmed"}])
        if not r:
            raise ExchangeError(f"Solana: нет данных о переводе {tx}")
        m = r["meta"]  # разница баланса — вместе с созданием счёта токена у получателя
        return "SOL", D(max(int(m["fee"]), int(m["preBalances"][0]) - int(m["postBalances"][0]))) / D(10) ** 9
    if net == "sui":
        r = await _sui_gql(f"{{ transaction(digest: {_gq(tx)}) {{ effects {{ gasEffects {{ gasSummary "
                           f"{{ computationCost storageCost storageRebate }} }} }} }} }}")
        g = r["transaction"]["effects"]["gasEffects"]["gasSummary"]
        return "SUI", D(int(g["computationCost"]) + int(g["storageCost"]) - int(g["storageRebate"])) / D(10) ** 9
    if net in COSMOS_CHAINS or net in ("waves", "egld", "xec", "ultima", "iost", "telos", "mina"):
        return None  # здесь бот пересылает только родную монету
    r = await rpc(net, "eth_getTransactionReceipt", [tx])
    if not r:
        raise ExchangeError(f"{NET_TITLES[net]}: нет данных о переводе {tx}")
    wei = int(r["gasUsed"], 16) * int(r.get("effectiveGasPrice") or "0x0", 16) + int(r.get("l1Fee") or "0x0", 16)
    return NATIVE_COIN[net], D(wei) / D(10) ** 18


# Комиссия сети за перевод токена, пока своего перевода этой монеты ещё не было (дальше — по факту прошлого).
GAS_DEFAULT = {"trx": D("6.5"), "sol": D("0.0021"), "sui": D("0.004")}
GAS_KNOWN = {"trx:TFczxzPhnThNSqr5by8tvxsdCFRRz6cPNq": D("2.9309")}  # NFT: перевод 22.12
EVM_TOKEN_GAS = 65000
_gas_est = {}


_gas_ok = {}  # (сеть, THETA ли, адрес) → (когда проверили, хватает ли газа на пересылку токена)


async def gas_short(net, token):
    """Адрес кошелька (бота или промежуточного), где в EVM-сети нечем заплатить за пересылку токена: купленное застряло бы
    на нём. Хватает или не узнали — ''."""
    if not token or not (net in ("eth", "bsc", "monad", "base") or net in arb.get("networks", {})):
        return ""
    accts = [evm_account(net)] if token != THETA_TOKEN else []  # TFUEL на кошельке бота проверяет try_open
    relay = relay_for(net)
    for acct in accts + ([relay] if relay else []):
        if await _acct_gas_short(net, token, acct):
            if acct is relay:
                try:
                    if await asyncio.wait_for(relay_gas_plan(net, token, relay), 8) > 0:
                        continue  # хватит газа кошелька бота: поделится, когда монеты придут
                except Exception:
                    continue  # не узнали
            return acct.address
    return ""


async def _acct_gas_short(net, token, acct):
    key = (net, token == THETA_TOKEN, acct.address)
    hit = _gas_ok.get(key)
    if hit and time.time() - hit[0] < (300 if hit[1] else 60):
        return not hit[1]
    try:
        if token == THETA_TOKEN:
            ok = (await asyncio.wait_for(theta_account(acct.address), 8))[1] >= relay_gas_need(net, token, 0)
        else:
            have, price = await asyncio.wait_for(asyncio.gather(evm_balance(net, None, acct), rpc(net, "eth_gasPrice", [])), 8)
            ok = have >= (relay_gas_need(net, token, int(price, 16)) if acct is RELAY["acct"] else int(price, 16) * EVM_TOKEN_GAS)
    except Exception:
        return False
    _gas_ok[key] = (time.time(), ok)
    return not ok


L2_GAS_MIN = 2 * 10 ** 13  # wei: в сетях поверх Ethereum к газу добавляется плата за запись в Ethereum, в цене газа её не видно
RELAY_GAS_TIMES = 5        # газа промежуточному кошельку даём сразу на столько пересылок
_relay_gas_locks = {}


def relay_gas_need(net, token, price):
    """Сколько газа (wei) нужно промежуточному кошельку на одну пересылку токена, с запасом на скачок цены."""
    if token == THETA_TOKEN:
        return THETA_FEE_WEI
    need = price * EVM_TOKEN_GAS * 2
    return max(need, L2_GAS_MIN) if NATIVE_COIN[net] == "ETH" and net != "eth" else need


async def relay_gas_plan(net, token, relay):
    """Сколько газа (wei) перевести с кошелька бота на промежуточный: 0 — там хватает, -1 — у бота самого мало
    (ему остаётся на свою пересылку и на этот перевод)."""
    bot = evm_account(net)
    price, have, mine = await asyncio.gather(rpc(net, "eth_gasPrice", []), evm_balance(net, None, relay), evm_balance(net, None, bot))
    price = int(price, 16)
    need = relay_gas_need(net, token, price)
    if have >= need:
        return 0
    amount = min(need * RELAY_GAS_TIMES - have, mine - need - 21000 * price * 3)
    return amount if amount > 0 and have + amount >= need else -1


async def relay_gas_fill(net, token, relay):
    """На промежуточном кошельке мало газа — переводит его с кошелька бота. True — газ там есть."""
    async with _relay_gas_locks.setdefault(net, asyncio.Lock()):  # две сделки в одной сети не переводят дважды
        amount = await relay_gas_plan(net, token, relay)
        if amount < 0:
            return False
        if amount:
            if _stopping["on"]:
                return False
            _not_halted()
            with sending("перевод газа"):
                tx, sent = await evm_send_all(net, None, relay.address, amount)
            await notify(f"⛽ Перевёл {fmt((D(sent) / D(10) ** 18).quantize(D('0.00000001')))} {NATIVE_COIN[net]} ({NET_TITLES[net]}) на газ с кошелька бота на "
                         f"промежуточный <code>{relay.address}</code>.\ntx: <code>{tx}</code>")
        _gas_ok.pop((net, token == THETA_TOKEN, relay.address), None)
        return True


@only_gate
async def est_gas_usd(net, token):
    """Сколько $ возьмёт сеть за пересылку токена с кошелька бота на Gate (кэш 5 мин.). Родная монета — 0:
    её комиссия — доли цента и вычитается из самих монет. Не узнали — прошлая оценка."""
    if not token or not net:
        return D(0)
    key = f"{net}:{token}"
    hops = 2 if relay_for(net) else 1  # через промежуточный кошелёк — два перевода
    hit = _gas_est.get(key)
    if hit and time.time() - hit[0] < 300:
        return hit[1] * hops
    usd = hit[1] if hit else D(0)
    try:
        if token == THETA_TOKEN:
            cur, q = "TFUEL", D(THETA_FEE_WEI) / D(10) ** 18
        elif net in GAS_DEFAULT:
            cur = NATIVE_COIN[net]
            q = D((arb.get("gas_seen") or {}).get(key) or GAS_KNOWN.get(key) or GAS_DEFAULT[net])
        else:
            cur = NATIVE_COIN[net]
            q = D(int(await rpc(net, "eth_gasPrice", []), 16) * EVM_TOKEN_GAS) / D(10) ** 18
        usd = q * (await gate_depth(gsym(cur)))[0][0][0]
    except Exception as e:
        print(f"[arb] оценка комиссии сети {key}: {_err(e)[:120]}", flush=True)
    _gas_est[key] = (time.time(), usd)
    return usd * hops


@only_gate
async def deal_gas(d):
    """Газ за пересылку монет сделки с кошелька бота на Gate: (сумма $, строка для итога). Каждый перевод
    оценивается один раз; что не прочиталось — так и пишем, итог сделки из-за этого не задерживаем."""
    usd, coins, unknown = D(0), {}, 0
    for g in d.get("gas_tx") or []:
        if g.get("usd") is None:
            try:
                got = await asyncio.wait_for(tx_gas(g["net"], g["token"], g["tx"]), 30)
                cur, q = got or ("", D(0))
                price = (await gate_depth(gsym(cur)))[0][0][0] if q > 0 else D(0)
            except Exception as e:
                print(f"[arb] газ {d['coin']} {g['tx']}: {_err(e)[:120]}", flush=True)
                unknown += 1
                continue
            g.update(cur=cur, q=str(q), usd=str(q * price))
            if q > 0 and g["net"] in GAS_DEFAULT:
                arb.setdefault("gas_seen", {})[f"{g['net']}:{g['token']}"] = str(q)  # для расчёта следующих покупок
            if q > 0:  # для /arb_stats: в истории бирж этого расхода нет
                log = arb.setdefault("gas_log", [])
                log.append({"t": time.time(), "c": d["coin"], "usd": g["usd"]})
                del log[:-1000]
        usd += D(g["usd"])
        if D(g["q"]) > 0:
            coins[g["cur"]] = coins.get(g["cur"], D(0)) + D(g["q"])
    line = ""
    if coins:
        line = ("Комиссия сети за пересылку на Gate: " + ", ".join(f"{fmt(q)} {c}" for c, q in coins.items())
                + f" ({fmt(usd.quantize(D('0.0001')))}$)\n")
    if unknown:
        line += "⚠️ Комиссию сети за пересылку на Gate узнать не удалось — в итоге её нет\n"
    return usd, line


address_book_errors = {}


_book_cache = {}


async def htx_book_rows(currency):
    """Адресная книга вывода HTX по монете (кэш 60 сек.)."""
    cur = currency.lower()
    hit = _book_cache.get(cur)
    if hit and time.time() - hit[0] < 60:
        return hit[1]
    rows = await htx_req("GET", "/v2/account/withdraw/address", {"currency": cur}) or []
    _book_cache[cur] = (time.time(), rows)
    return rows


def _book_match(rows, chain, address, any_chain=False):
    """Адрес из книги в ТОМ ЖЕ написании, что сохранён на HTX (регистр букв важен:
    HTX сравнивает строки буква в букву), или None."""
    addr = address.lower()
    for r in rows or []:
        if str(r.get("address", "")).lower() == addr and (any_chain or not chain or r.get("chain") == chain):
            return str(r["address"])
    return None


def _is_evm_address(a):
    return bool(re.fullmatch(r"0x[0-9a-fA-F]{40}", str(a or "")))


async def htx_find_saved(currency, chain, address):
    """Ищет адрес в адресной книге HTX: сначала у самой монеты, а для EVM-адреса —
    ещё и среди адресов других монет (так HTX хранит общий адрес на всю сеть).
    Возвращает (написание_как_в_книге, «монета»/«общий») или (None, None).
    Бросает исключение, если книгу не удалось прочитать вовсе."""
    found = _book_match(await htx_book_rows(currency), chain, address)
    if found:
        return found, "монета"
    if _is_evm_address(address):
        for other in ("usdt", "eth", "usdc", "bnb"):
            if other == currency.lower():
                continue
            try:
                found = _book_match(await htx_book_rows(other), None, address, any_chain=True)
            except Exception:
                continue
            if found:
                return found, "общий"
    return None, None


async def htx_address_saved(currency, chain, address):
    """Есть ли адрес в адресной книге вывода HTX (у монеты или общий на сеть).
    Через API HTX выводит ТОЛЬКО на сохранённые адреса (иначе ошибка
    api-not-support-temp-addr). None — проверить не удалось (ключ/ошибка API)."""
    try:
        found, _ = await htx_find_saved(currency, chain, address)
    except Exception as e:
        print(f"[arb] адресная книга HTX {currency}: {e}", flush=True)
        address_book_errors[currency.upper()] = str(e)[:200]
        return None
    return found is not None


async def htx_book_address(currency, chain, address):
    """Написание адреса для заявки на вывод — как в адресной книге HTX. Если адрес
    не нашёлся, EVM-адрес отдаём маленькими буквами (так его хранит HTX)."""
    try:
        found, _ = await htx_find_saved(currency, chain, address)
    except Exception:
        found = None
    if found:
        return found
    return address.lower() if _is_evm_address(address) else address


def _addr_key(address):
    return address.lower() if _is_evm_address(address) else address


async def htx_address_status(currency, chain, address, fee=None):
    """(True/False/None, как проверено).
    True — адрес есть в книге HTX у монеты, или по нему уже прошёл вывод через API
    (для EVM-адреса это значит, что общий адрес работает для всех EVM-монет).
    False — HTX уже отклонял вывод на него как на временный (для этой монеты).
    None — не подтверждён: через API общий адрес не виден, проверкой станет первый вывод."""
    key = _addr_key(address)
    try:
        found, kind = await htx_find_saved(currency, chain, address)
        if found:
            return True, ("в адресной книге" if kind == "монета" else "общий адрес на сеть")
    except Exception as e:
        address_book_errors[currency.upper()] = str(e)[:200]
    # Отказ по самой монете важнее, чем удачные выводы других монет (CORE 25.12: по BNB/ETH адрес работал, а для CORE нет).
    if currency.upper() in arb.get("addr_bad", {}).get(key, []):
        return False, "HTX уже отклонял вывод на него как на временный"
    if arb.get("addr_ok", {}).get(key):
        return True, "по нему уже проходил вывод через API (если для этой сети адреса в книге HTX нет, HTX откажет — тогда скажу)"
    return None, "в книге через API не виден (общий адрес HTX не показывает) — проверкой станет первый вывод"


def remember_address(address, currency, ok):
    """Запоминает итог реального вывода на адрес: работает / HTX считает временным."""
    key = _addr_key(address)
    if ok:
        arb.setdefault("addr_ok", {})[key] = True
        bad = arb.setdefault("addr_bad", {}).get(key) or []
        if currency.upper() in bad:
            bad.remove(currency.upper())
    else:
        bad = arb.setdefault("addr_bad", {}).setdefault(key, [])
        if currency.upper() not in bad:
            bad.append(currency.upper())


def address_book_hint(coin_htx, chain, address):
    extra = (" Для EVM-адреса (0x…) можно один раз добавить его как общий адрес на сеть — бот его увидит."
             if _is_evm_address(address) else "")
    return (f"Добавь адрес бота в адресную книгу вывода HTX: монета <b>{coin_htx}</b>, сеть <code>{chain}</code>, "
            f"адрес <code>{address.lower() if _is_evm_address(address) else address}</code>. "
            f"Через API HTX выводит только на сохранённые адреса.{extra}")


# ================= СОПОСТАВЛЕНИЕ СЕТЕЙ =================

_htx_pairs = {"ts": 0.0, "by_base": {}}


_htx_pairs_lock = asyncio.Lock()


async def _htx_load_pairs():
    by_base = {}
    try:
        rows = await htx_req("GET", "/v1/settings/common/market-symbols", signed=False)
        for r in rows or []:
            if str(r.get("qc", "")).lower() == "usdt" and r.get("state", "online") == "online":
                by_base[str(r.get("bc", "")).lower()] = r.get("symbol")
    except (ExchangeError, asyncio.TimeoutError, aiohttp.ClientError):
        pass
    if not by_base:
        rows = await htx_req("GET", "/v1/common/symbols", signed=False)
        for r in rows or []:
            if str(r.get("quote-currency", "")).lower() == "usdt" and r.get("state", "online") == "online":
                by_base[str(r.get("base-currency", "")).lower()] = r.get("symbol")
    return by_base


async def htx_usdt_pair(currency):
    """Настоящее имя спотовой пары монеты к USDT на HTX (например «monadusdt»)
    по коду монеты — из общего списка пар HTX, а не склейкой строк. None, если
    такой пары нет. Список кэшируется на час и качается одним запросом, даже если
    спрашивают сразу много монет (иначе десятки одинаковых больших запросов разом
    падают по таймауту); не скачался — до 3 попыток."""
    fresh = lambda: _htx_pairs["by_base"] and time.time() - _htx_pairs["ts"] <= 3600
    if not fresh():
        async with _htx_pairs_lock:
            if not fresh():
                by_base = {}
                for attempt in range(3):
                    try:
                        by_base = await _htx_load_pairs()
                        if not by_base:
                            raise ExchangeError("HTX отдал пустой список пар")
                        break
                    except (ExchangeError, asyncio.TimeoutError, aiohttp.ClientError):
                        if attempt == 2:
                            if _htx_pairs["by_base"]:
                                break  # старый список лучше, чем никакого
                            raise
                        await asyncio.sleep(3 * (attempt + 1))
                if by_base:
                    _htx_pairs.update(ts=time.time(), by_base=by_base)
    return _htx_pairs["by_base"].get(currency.lower())


def hsym(coin, cfg):
    """Имя пары на HTX для запросов стакана/ордеров: найденное и сохранённое при
    сверке монеты (cfg["htx_symbol"]), иначе — по тикеру."""
    return (cfg.get("htx_symbol") or f"{hcoin(coin, cfg)}usdt").lower()


def hcoin(coin, cfg):
    """Тикер монеты на HTX. Обычно совпадает с Gate, но не всегда: Monad на HTX —
    MONAD, на Gate — MON (а MON на HTX — вообще другая монета, PixelMon)."""
    return (cfg.get("htx_coin") or coin).upper()


_htx_all_v1 = {"ts": 0.0, "rows": []}


async def htx_all_v1_rows():
    """Все сети всех монет HTX из /v1/settings/common/chains (с контрактами, ca).
    Нужен, чтобы найти монету на HTX по адресу контракта. Кэш 10 минут."""
    if time.time() - _htx_all_v1["ts"] > 600:
        rows = await htx_req("GET", "/v1/settings/common/chains", signed=False)
        _htx_all_v1.update(ts=time.time(), rows=rows or [])
    return _htx_all_v1["rows"]


def _net_chains(chains, net, cfg):
    if cfg.get("htx_chain"):
        return [c for c in chains if c.get("chain") == cfg["htx_chain"]]
    return [c for c in chains if matches_net(
        net, c.get("baseChain"), c.get("baseChainProtocol"), c.get("displayName"), c.get("chain"))]


async def find_htx_ticker(coin, net, token, cfg):
    """Как эта монета называется на HTX, если тикер отличается от Gate.
    Токен ищем по адресу контракта среди ВСЕХ монет HTX; нативную монету сети
    (контракта у неё нет) — по названию сети (Monad: Gate «MON», HTX «MONAD»).
    Возвращает (тикер, как_нашли) или (None, None)."""
    if token:
        want = norm_contract(token)
        hits = sorted({str(r.get("currency", "")).upper() for r in await htx_all_v1_rows()
                       if r.get("ca") and norm_contract(r.get("ca")) == want})
        for t in hits:
            if t != coin.upper() and _net_chains(await htx_chains(t), net, cfg):
                return t, "по адресу контракта"
        return None, None
    candidates = [net.upper(), NATIVE_COIN[net], re.sub(r"[^A-Z0-9]", "", NET_TITLES[net].upper())]
    for t in dict.fromkeys(candidates):
        if t != coin.upper() and _net_chains(await htx_chains(t), net, cfg):
            return t, f"нативная монета сети {NET_TITLES[net]}"
    return None, None


def _is_evm_net(net):
    return net in ("eth", "bsc", "monad") or net in arb.get("networks", {})


async def _gate_net_by_contract(coin, net, nets):
    """Сеть Gate, когда по названию не совпала (Gate: «SCROLLETH», у нас «scroll»):
      * родная монета сети — единственная её сеть на Gate без контракта;
      * токен в EVM-сети — та сеть Gate, чей контракт реально есть в НАШЕЙ сети
        (eth_getCode через её ноду).
    Возвращает запись сети или None."""
    if coin.upper() == NATIVE_COIN[net]:
        native = [n for n in nets if not (n.get("contract") or "").strip()]
        return native[0] if len(native) == 1 else None
    if not _is_evm_net(net):
        return None
    hits = []
    for n in nets:
        ca = (n.get("contract") or "").strip()
        if not re.fullmatch(r"0x[0-9a-fA-F]{40}", ca):
            continue
        try:
            code = await rpc(net, "eth_getCode", [ca, "latest"])
        except Exception:
            continue
        if code and code not in ("0x", "0x0"):
            hits.append(n)
    return hits[0] if len(hits) == 1 else None


async def _htx_chain_by_contract(ticker, chains, token):
    """Сеть HTX, когда по названию не совпала: для токена — та, где контракт на
    HTX совпадает с контрактом Gate; для родной монеты — единственная без контракта."""
    rows = [r for r in await htx_all_v1_rows() if str(r.get("currency", "")).lower() == ticker.lower()]
    if token:
        want = norm_contract(token)
        codes = {r.get("chain") for r in rows if r.get("ca") and norm_contract(r.get("ca")) == want}
    else:
        codes = {r.get("chain") for r in rows if not str(r.get("ca") or "").strip()}
    cand = [c for c in chains if c.get("chain") in codes]
    return cand[0] if len(cand) == 1 else None


_URL_RE = re.compile(r"https?://[^\s\"'<>]+", re.I)


def _urls_in(obj):
    """Все ссылки в ответе биржи о сети монеты (эксплорер и т.п.), в любом поле."""
    if isinstance(obj, dict):
        return [u for v in obj.values() for u in _urls_in(v)]
    if isinstance(obj, list):
        return [u for v in obj for u in _urls_in(v)]
    return _URL_RE.findall(obj) if isinstance(obj, str) else []


def _host(url):
    h = urllib.parse.urlsplit(url).hostname or ""
    return h[4:] if h.startswith("www.") else h


async def explorer_check(net, *sources):
    """Сверка сети по эксплореру, который указала биржа: домен эксплорера ищем в
    реестре Chainlist (там у каждой сети список её эксплореров) и сравниваем
    chain id с сетью бота. Возвращает (True/False/None, пояснение)."""
    our_id = EVM_CHAIN_IDS.get(net) or arb.get("networks", {}).get(net, {}).get("chain_id")
    hosts = {_host(u) for src in sources for u in _urls_in(src)} - {""}
    if not our_id or not hosts:
        return None, "биржа не дала ссылку на эксплорер" if our_id else ""
    try:
        chains = await chainlist()
    except Exception:
        return None, "реестр сетей недоступен"
    hits = {}
    for c in chains:
        for e in c.get("explorers") or []:
            h = _host(str(e.get("url", "")))
            if h and h in hosts:
                hits[c.get("chainId")] = (c.get("name"), h)
    if not hits:
        return None, f"эксплорер {', '.join(sorted(hosts))} не найден в реестре сетей"
    if our_id in hits:
        return True, f"эксплорер {hits[our_id][1]} — сеть {hits[our_id][0]} (chain id {our_id})"
    cid, (name, h) = next(iter(hits.items()))
    return False, (f"по эксплореру биржи ({h}) монета в сети {name} (chain id {cid}), "
                   f"а у бота сеть {NET_TITLES[net]} (chain id {our_id})")


@by_coin
async def resolve_coin(coin, cfg):
    """Сети, комиссии и контракт монеты + оценка комиссии сети за пересылку на Gate (gas_usd)."""
    if cfg.get("net") == "iost":
        await iost_ready()
    if cfg.get("net") == "telos":
        await telos_ready()
    res = await _resolve_coin(coin, cfg)
    dep_min = D((res.get("gate_net") or {}).get("dep_min") or 0)
    if dep_min > 0:  # меньше минимума депозита Bybit не зачислит — считаем его минимумом вывода с HTX
        res["htx_min_withdraw"] = max(D(res["htx_min_withdraw"]), dep_min * D("1.05"))
    return dict(res, gas_usd=await est_gas_usd(cfg.get("net"), res.get("token")))


async def _resolve_coin(coin, cfg):
    """Находит монету и её сеть на обеих биржах и сверяет контракт.
    Тикер на HTX бот находит сам: если под тем же тикером на HTX другая монета
    (другой контракт или нет нужной сети), ищет её по контракту / по сети и
    запоминает найденный тикер в cfg["htx_coin"].
    Возвращает dict или бросает ExchangeError с понятной причиной."""
    net = cfg["net"]

    # ---- Gate: сеть и контракт — это «эталон», с которым сверяем HTX ----
    nets = await gate_networks(coin)
    if not nets:
        raise CoinNotOnGate(f"монеты {coin} нет на Gate — проверь тикер (как в паре {coin}/USDT на бирже)")
    sell_info = await gate_symbol(gsym(coin))  # пары к USDT нет — CoinNotOnGate
    nk = {"bybit": "bybit_net", "bingx": "bingx_net"}.get(VENUE.get(), "gate_net")
    if cfg.get(nk):
        mx = [n for n in nets if cfg[nk] in gate_net_names(n)]
    else:
        mx = [n for n in nets if matches_net(net, *gate_net_names(n))]
    found = ", ".join(n["chain"] for n in nets) or "нет ни одной"
    if not mx and not cfg.get(nk):
        hit = await _gate_net_by_contract(coin, net, nets)
        if hit:
            mx = [hit]
            cfg[nk] = hit["chain"]  # запоминаем сопоставление
    if not mx:
        raise NetworkMissing(f"на Gate у {coin} нет сети {NET_TITLES[net]} (есть: {found})")
    if len(mx) > 1:
        raise ExchangeError(
            f"Gate: не удалось однозначно найти сеть {NET_TITLES[net]} для {coin} "
            f"(сети на Gate: {found}). Укажи вручную: /arb_add {coin} {cfg['pct']} {net} gate=<имя>")
    mx = mx[0]

    token = None
    if coin.upper() != NATIVE_COIN[net] and not theta_native(net, coin):
        token = mx["contract"]
        if not token:
            raise ExchangeError(f"Gate не отдал контракт {coin} в сети {NET_TITLES[net]}")

    # ---- HTX: та же монета? ----
    async def check_htx(ticker):
        """(chains, htx_chain, htx_ca, problem) для тикера на HTX."""
        chains = await htx_chains(ticker)
        if not chains:
            return chains, None, None, "нет"
        if not await htx_usdt_pair(ticker):  # есть ли у этой монеты спотовая пара с USDT
            return chains, None, None, "нет пары"
        cand = _net_chains(chains, net, cfg)
        if not cand and not cfg.get("htx_chain"):
            hit = await _htx_chain_by_contract(ticker, chains, token)
            if hit:
                matched_chain[ticker] = hit["chain"]
                cand = [hit]
        if not cand:
            return chains, None, None, "нет сети"
        if len(cand) > 1:
            return chains, None, None, "много сетей"
        ca = await htx_contract(ticker, cand[0]) if token else None
        if token and ca and norm_contract(ca) != norm_contract(token):
            return chains, cand[0], ca, "другой контракт"
        return chains, cand[0], ca, None

    matched_chain = {}  # тикер HTX → сеть, найденная по контракту, а не по названию
    auto_how = None
    hc = hcoin(coin, cfg)
    chains, htx, htx_ca, problem = await check_htx(hc)
    if problem and problem not in ("много сетей",) and not cfg.get("htx_coin_manual"):
        alt, how = await find_htx_ticker(coin, net, token, cfg)
        if alt:
            alt_res = await check_htx(alt)
            if not alt_res[3]:
                hc, (chains, htx, htx_ca, problem) = alt, alt_res
                auto_how = how
                cfg["htx_coin"] = alt  # запоминаем — дальше все запросы к HTX идут по нему

    found = ", ".join(c.get("chain", "?") for c in chains) or "нет ни одной"
    if problem == "нет":
        raise NetworkMissing(f"монеты {coin} нет на HTX (ни под этим тикером, ни по контракту/сети)")
    if problem == "нет пары":
        raise NetworkMissing(f"на HTX нет торговой пары {hc}/USDT (монета {hc} есть, но торговать её там нельзя)")
    if problem == "нет сети":
        raise NetworkMissing(f"на HTX у {hc} нет сети {NET_TITLES[net]} (есть: {found}), "
                             f"и по {'контракту' if token else 'названию сети'} другой тикер не нашёлся")
    if problem == "много сетей":
        raise ExchangeError(
            f"HTX: не удалось однозначно найти сеть {NET_TITLES[net]} для {hc} "
            f"(сети на HTX: {found}). Укажи вручную: /arb_add {coin} {cfg['pct']} {net} htx=<код>")
    if problem == "другой контракт":
        raise ContractMismatch(
            f"контракты разные — это РАЗНЫЕ монеты, а монеты с контрактом Gate на HTX не нашлось.\n"
            f"HTX ({hc}): <code>{htx_ca}</code>\nGate ({coin}): <code>{token}</code>")

    if hc in matched_chain:
        cfg["htx_chain"] = matched_chain[hc]  # запоминаем сопоставление по контракту
    # Запоминаем найденную монету и НАСТОЯЩЕЕ имя пары на HTX — дальше стакан и
    # ордера идут строго по ним, а не по тикеру с Gate.
    pair = await htx_usdt_pair(hc)
    if cfg.get("htx_symbol") != pair or (hc != coin.upper() and cfg.get("htx_coin") != hc):
        cfg["htx_symbol"] = pair
        if hc != coin.upper():
            cfg["htx_coin"] = hc
        auto_how = auto_how or "обновлена пара"

    # Сверка сети по эксплореру, который биржи указали для монеты.
    explorer_ok, explorer_note = await explorer_check(net, mx, htx, await htx_v1_row(hc, htx))
    if explorer_ok is False:
        raise ContractMismatch(explorer_note)

    if token:
        contract_status = "ok" if htx_ca else "unknown"
    else:
        contract_status = "native"
        if net == "sui":
            token = SUI_NATIVE_TYPE
        elif theta_native(net, coin):
            token = THETA_TOKEN  # родная THETA сети Theta: баланс и перевод — через ноду Theta

    return {
        "htx_ticker": hc,
        "htx_pair": pair,
        "htx_ticker_auto": auto_how,
        "htx_chain": htx.get("chain"),
        # Вывод «открыт», только если ни один из двух источников HTX не говорит обратное.
        "htx_withdraw_ok": htx.get("withdrawStatus") == "allowed" and not v1_closed((await htx_v1_row(hc, htx)).get("we")),
        "htx_withdraw_status": htx.get("withdrawStatus"),
        "htx_fee": htx_chain_fee(htx),
        "htx_min_withdraw": D(htx.get("minWithdrawAmt") or 0),
        "htx_withdraw_step": step_of(htx.get("withdrawPrecision", 8)),
        "gate_net": mx,
        "sell_min": sell_info["min_value"],  # меньше биржа продажи ордер не примет
        "gate_deposit_ok": mx["deposit_ok"],
        "token": token,
        "htx_contract": htx_ca,
        # ok — совпал с HTX; native — нативная монета сети, контракта нет;
        # unknown — HTX контракт не отдал, нужна ручная сверка (/arb_confirm).
        "contract_status": contract_status,
        "explorer": (explorer_ok, explorer_note),
    }


def contract_confirmed(cfg, res):
    return res["contract_status"] in ("ok", "native") or \
        (cfg.get("confirmed_contract") and norm_contract(cfg["confirmed_contract"]) == norm_contract(res["token"]))


def contract_line(coin, cfg, res):
    ok, note = res.get("explorer") or (None, "")
    ex = (f"\n✅ Сеть по эксплореру биржи: {note}" if ok else f"\n❔ Сеть по эксплореру: {note}" if note else "")
    return _contract_line(coin, cfg, res) + ex


def _contract_line(coin, cfg, res):
    st = res["contract_status"]
    if st == "native":
        return "Контракт: нативная монета сети (контракта нет)"
    line = f"Контракт Gate: <code>{res['token']}</code>"
    if st == "ok":
        return line + "\n✅ Совпадает с контрактом на HTX"
    if contract_confirmed(cfg, res):
        return line + "\n✅ Подтверждён вручную (/arb_confirm)"
    return (line + "\n⚠️ HTX не отдал контракт — сверь его на странице депозита HTX в этой сети и, "
            f"если совпадает, подтверди: /arb_confirm {coin}. До этого реальных сделок по монете не будет.")


# ================= TELEGRAM: уведомления и спам =================

# Сообщения уходят через очередь отдельной задачей: если Telegram включил флуд-лимит
# («retry after 283»), ждёт только отправка, а покупка/вывод/продажа идут дальше.
_notify_q = None
_notify_busy = {"on": False}  # сообщение взято из очереди и ещё отправляется
_tg_flood = {"until": 0.0}  # до какого времени Telegram просил не слать (общий и для спама)


async def notify(text, kb=None):
    global _notify_q
    text = venue_text(text)
    _dl_add("msg", lambda: {"text": _html_to_text(text)[:1500]})
    if _notify_q is None:
        _notify_q = asyncio.Queue()
        spawn(_notify_worker())
    _notify_q.put_nowait((text, kb, None if "сделка завершена" in text else _px_snap(text)))


# ---------- цены покупки и продажи в каждом уведомлении о монете ----------

_EX_TITLE = {"htx": "HTX", "bingx": "BingX", "gate": "Gate", "bybit": "Bybit"}


def _px_snap(text):
    """О какой монете сообщение и почём по ней куплено / продано — на момент сообщения (сделка может закончиться
    раньше, чем оно уйдёт). None — сообщение не о монете."""
    for coin in re.findall(r"<b>([A-Z0-9]{1,20})</b>", text):
        d, cfg = deals.get(coin), arb["coins"].get(coin)
        carry = arb.get("carry", {}).get(coin)
        res = next((x for x in rescues if (x.get("sell_coin") or x.get("mexc_coin") or x.get("coin")) == coin), None)
        if not (d or cfg or carry or res) or (coin in hold_coins() and not d):
            continue  # монету «купить и не выводить» продают на BingX, а не на Gate — цены пишет само сообщение
        c = d["cfg"] if d else cfg or {}
        venue = (d.get("venue") if d else None) or venue_of(coin)
        x = {"coin": coin, "buy": None, "sell": None, "sold": False,
             "buy_at": ("bingx", coin.upper()) if is_bx(d) else ("htx", hsym(coin, c)), "sell_at": (venue, coin.upper() if venue == "bingx" else gsym(coin))}
        if res:
            x["buy"] = D(str(res.get("breakeven") or 0)) or None
            sold, cash = D(str(res.get("sold") or 0)), D(str(res.get("sold_cash") or 0))
            x["sell_at"] = ("htx", hsym(coin, c) if c else f"{res['coin']}usdt".lower())
            if sold > 0 and cash > 0:
                x["sell"], x["sold"] = cash / sold, True
            elif res.get("price"):
                x["sell"] = D(str(res["price"]))
        elif d and _dd(d, "bought_qty") > 0:
            x["buy"] = _dd(d, "bought_cost") / _dd(d, "bought_qty")
        elif d and _dd(d, "unw_qty") > 0:
            x["buy"] = _dd(d, "unw_cost") / _dd(d, "unw_qty")
        elif d and sum(D(b.get("bought") or b["qty"]) for b in d.get("batches") or []) > 0:
            # Вывод накопленного: в этой сделке не покупали — закупка записана в отправленной партии.
            x["buy"] = sum(D(b["cost"]) for b in d["batches"]) / sum(D(b.get("bought") or b["qty"]) for b in d["batches"])
        elif d and _dd(d, "qty") > 0:
            x["buy"] = _dd(d, "cost") / _dd(d, "qty")
        elif carry and D(carry["qty"]) > 0:
            x["buy"] = D(carry["cost"]) / D(carry["qty"])
        if d and _dd(d, "sold_qty") > 0:
            x["sell"], x["sold"] = _dd(d, "proceeds") / _dd(d, "sold_qty"), True
        return x
    return None


def _px_line(x):
    """«💱 Покупка HTX 0.3126 (куплено) → продажа Gate 0.287 (сейчас): -8.19%». Чего не знаем — «?»."""
    buy, sell = x["buy"], x["sell"]
    if buy is None:
        buy = (_seen_px.get(x["buy_at"]) or (0, None, None))[2]
    if sell is None:
        sell = (_seen_px.get(x["sell_at"]) or (0, None, None))[1]
    if buy is None and sell is None:
        return ""
    return (f"\n💱 Покупка {_EX_TITLE[x['buy_at'][0]]} <b>{_px(buy, 1) if buy else '?'}</b>"
            f" ({'куплено' if x['buy'] is not None else 'сейчас'}) → продажа {_EX_TITLE[x['sell_at'][0]]} "
            f"<b>{_px(sell, 1) if sell else '?'}</b> ({'продано' if x['sold'] else 'сейчас'})"
            + (f": {(sell / buy - 1) * 100:+.2f}%" if buy and sell else ""))


async def _px_fresh(x):
    """Обновить цены, которых в сообщении ещё нет, если виденные старше 10 сек. Не вышло — покажем последние."""
    async def ask(ex, pair):
        if time.time() - (_seen_px.get((ex, pair)) or (0,))[0] < 10:
            return
        if ex == "htx":
            await htx_depth(pair)
        elif ex == "bingx":
            await bx_depth(pair)
        elif ex == "bybit":
            await by_depth(pair)
        else:
            await gate_depth(pair)
    todo = ([x["buy_at"]] if x["buy"] is None else []) + ([x["sell_at"]] if x["sell"] is None else [])
    try:
        await asyncio.wait_for(asyncio.gather(*[ask(*t) for t in todo], return_exceptions=True), 4)
    except Exception:
        pass


async def price_text(coin):
    """Строка с ценами по монете для ответов на кнопки."""
    x = _px_snap(f"<b>{coin}</b>")
    if not x:
        return ""
    await _px_fresh(x)
    return _px_line(x)


def _with_px(text):
    """Для спама об аварии: цены по последним стаканам, без запросов (их обновляет сама сделка)."""
    x = _px_snap(text)
    return text + (_px_line(x) if x else "")


async def _notify_worker():
    while True:
        _notify_busy["on"] = False
        text, kb, px = await _notify_q.get()
        _notify_busy["on"] = True
        if px:
            try:
                await _px_fresh(px)
                text += _px_line(px)
            except Exception as e:  # без цен, но сообщение уйти должно
                print(f"[arb] цены в сообщении: {type(e).__name__} {e}", flush=True)
        # Чат не известен (настройки сканера не прочитались) — пишем админу напрямую.
        chat = ctx.chat_get() or next(iter(ADMIN_IDS), None)
        if not chat:
            print(f"[arb] нет chat_id, сообщение: {text}", flush=True)
            continue
        for _ in range(5):
            wait = _tg_flood["until"] - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                await ctx.bot.send_message(chat, text, parse_mode="HTML", reply_markup=kb)
                break
            except TelegramRetryAfter as e:
                _tg_flood["until"] = time.time() + e.retry_after
            except Exception as e:
                print(f"[arb] ошибка отправки: {e}", flush=True)
                break


# ---------- одна сделка — одно сообщение ----------
#
# Шаги сделки (покупки, вывод, пересылка, продажа) не шлём отдельными сообщениями: у сделки одна карточка, она обновляется.
# В конце карточка убирается, вместо неё приходит итог 🏁.

CARD_EDIT_SEC = 4     # чаще одну карточку не правим
CARD_PX_SEC = 60      # ничего не изменилось — раз в столько освежаем цену


NOTE_MIN_USD = D(1)   # о сделках, где прибыль (или убыток) меньше, в чат не пишем — они только в отчёте. О сбоях пишем всегда


def deal_estimate(d):
    """Сколько $ сделка принесёт, если непроданное продать по нынешней цене. None — цены пока не видели."""
    out, sold = d.get("batches") or [], _dd(d, "sold_qty")
    unw = max(_dd(d, "unw_qty") - D(d.get("wd_fee") or 0), D(0))
    left = max(unw + sum((D(b["amount"]) for b in out), D(0)) - sold, D(0))
    x = _px_snap(f"<b>{d['coin']}</b>")
    bid = (_seen_px.get(x["sell_at"]) or (0, None, None))[1] if x else None
    if bid is None and left > 0:
        return None
    return _dd(d, "proceeds") + left * D(str(bid or 0)) - _dd(d, "unw_cost") - sum((D(b["cost"]) for b in out), D(0))


def deal_shown(d):
    """Сделку в чате уже видели или начали сами: карточка показана, кнопка «⚡», проверка биржи, продаёшь сам."""
    return bool(d.get("card_id") or d.get("loud") or d.get("buy_pct") or d.get("by_test") or d.get("sell_manual"))


def deal_loud(d):
    """Писать ли о сделке в чат: её уже видели или речь хотя бы об 1$."""
    if deal_shown(d):
        return True
    est = deal_estimate(d)
    return est is not None and abs(est) >= NOTE_MIN_USD


async def deal_note(d, text, kb=None):
    """Шаг сделки: попадёт в её карточку. Не идущая сделка — обычное сообщение."""
    if getattr(ctx, "bot", None) is None or deals.get(d["coin"]) is not d:
        await notify(text, kb=kb)


def deal_card(d):
    """Карточка сделки: что сделано и что сейчас. '' — показывать ещё нечего."""
    q, c = _dd(d, "bought_qty"), _dd(d, "bought_cost")
    out = d.get("batches") or []
    if q <= 0 and not out and _dd(d, "unw_qty") <= 0:
        return ""
    src, dst = buy_ex_title(d), "\u2060" + venue_title(d.get("venue"))
    lines = [f"🔄 <b>{d['coin']}</b> · {src} → {dst}"]
    if q > 0:
        lines.append(f"🟢 Купил {fmt(q)} шт. на {fmt(c.quantize(D('0.01')))}$" + ("" if not d.get("buying") else f". Жду ещё продавцов до {IDLE_SEC} сек., потом выведу"
                                                                                     if d.get("idle_since") and d.get("buy_until", 0) < time.time() else ", ещё покупаю"))
    else:
        cost = _dd(d, "unw_cost") + sum((D(b["cost"]) for b in out), D(0))
        lines.append(f"📦 Накопленное на {fmt(cost.quantize(D('0.01')))}$")
    total = lambda rows: fmt(sum((D(b["amount"]) for b in rows), D(0)))
    if _dd(d, "unw_qty") > 0 and not d.get("buying"):
        n = fmt(_dd(d, "unw_qty"))
        lines.append(f"⏳ {src} пока не даёт вывести {n} шт.: на счёт пришёл депозит и ещё не подтверждён. Пробую снова сам" if d.get("wd_wait_since")
                     else f"⏳ {src} не ответил на вывод {n} шт. — проверяю, ушёл ли он" if d.get("wd_try") and d.get("wd_retry_at")
                     else f"📤 Покупка закончена, отправляю заявку на вывод с {src}: {n} шт.")
    going, wallet = [b for b in out if not b.get("ok")], [b for b in out if b.get("ok") and not b.get("fwd")]
    if going:
        lines.append(f"📤 Вывожу с {src}: {total(going)} шт. — заявка принята, жду на кошельке бота" if not is_bx(d)
                     else f"📤 Вывожу с {src}: {total(going)} шт. — заявка принята")
    if d.get("hop"):
        lines.append(f"🔁 Ушло с {src}, пересылаю через промежуточный кошелёк …{d['hop']['addr'][-4:]}: {total(wallet)} шт.")
    elif wallet:
        lines.append(f"✅ Ушло с {src}, жду на кошельке: {total(wallet)} шт.")
    if _dd(d, "forwarded") > 0:
        lines.append(f"🚚 Отправил на {dst}: {fmt(_dd(d, 'forwarded'))} шт."
                     + (f"\n     tx: <code>{html.escape(d['card_tx'])}</code>" if d.get("card_tx") else ""))
        if d.get("card_why"):
            lines.append(f"🏦 Почему {dst}: {d['card_why']}")
    if d.get("credit_at"):
        lines.append(f"📥 {dst} зачислил")
    if _dd(d, "sold_qty") > 0:
        lines.append(f"💰 Продал {fmt(_dd(d, 'sold_qty'))} шт. на {fmt(_dd(d, 'proceeds').quantize(D('0.01')))}$")
    if d.get("sell"):
        lines.append(f"🏷 Стоит ордер: {fmt(D(d['sell']['qty']))} шт. по {fmt(D(d['sell']['price']))}")
    if d.get("sell_manual"):
        lines.append("✋ Продаёшь сам")
    if halted():
        lines.append("🛑 Остановлено, продолжить: /arb_on")
    return "\n".join(lines)


async def _card_step(d):
    text, now = deal_card(d), time.time()
    if not text or now - d.get("card_t", 0) < CARD_EDIT_SEC or now < _tg_flood["until"] or d.get("card_done"):
        return
    if text == d.get("card_key") and now - d.get("card_t", 0) < CARD_PX_SEC:
        return
    if not deal_shown(d):
        x = _px_snap(f"<b>{d['coin']}</b>")  # пока молчим, цену проверяем сами: подешевело на 1$ и больше — покажем
        if x and now - (_seen_px.get(x["sell_at"]) or (0,))[0] > 20:
            await _px_fresh(dict(x, buy=x["buy"] or D(1), sell=None))
        if not deal_loud(d):
            return
    chat = ctx.chat_get() or next(iter(ADMIN_IDS), None)
    if not chat:
        return
    x = _px_snap(f"<b>{d['coin']}</b>")
    if x:
        await _px_fresh(x)
    kb = None if d.get("sell_manual") or _dd(d, "forwarded") <= 0 else InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text=f"✋ Не продавать на {venue_title(d.get('venue'))} — продам сам", callback_data=f"arbmanual:{d['id']}")]])
    full, first = text + (_px_line(x) if x else ""), not d.get("card_id")
    d["card_t"] = now
    try:
        if first:
            m = await ctx.bot.send_message(chat, full, parse_mode="HTML", reply_markup=kb)
            d["card_id"], d["card_chat"] = m.message_id, chat
        else:
            await ctx.bot.edit_message_text(full, chat_id=d["card_chat"], message_id=d["card_id"], parse_mode="HTML", reply_markup=kb)
    except TelegramRetryAfter as e:
        _tg_flood["until"] = time.time() + e.retry_after
        return
    except Exception as e:
        t = str(e).lower()
        if "not modified" not in t:
            if "not found" in t or "can't be edited" in t:
                d.pop("card_id", None)  # сообщение удалили — пришлём новое
            else:
                print(f"[arb] {d['coin']}: карточка сделки: {_err(e)[:120]}", flush=True)
            return
    changed, d["card_key"] = text != d.get("card_key"), text
    if d.get("card_done"):  # пока отправляли, сделка закончилась
        await _card_delete(d)
    elif first or changed:
        await save()


async def _card_delete(d):
    mid = d.pop("card_id", None)
    if mid:
        try:
            await ctx.bot.delete_message(d["card_chat"], mid)
        except Exception as e:
            try:  # старше 48 ч Telegram удалять не даёт — тогда хотя бы не выглядит идущей
                await ctx.bot.edit_message_text(f"☑️ <b>{d['coin']}</b>: сделка закончена, итог ниже.", chat_id=d["card_chat"],
                                                message_id=mid, parse_mode="HTML")
            except Exception:
                pass
            print(f"[arb] {d['coin']}: карточку не убрал: {_err(e)[:100]}", flush=True)


async def card_close(d):
    """Сделка закончилась: итог пришёл отдельным сообщением, карточка больше не нужна."""
    d["card_done"] = True
    if getattr(ctx, "bot", None) is not None:
        await _card_delete(d)


async def card_loop():
    while True:
        await asyncio.sleep(1.5)
        for d in list(deals.values()):
            try:
                await _card_step(d)
            except Exception as e:
                print(f"[arb] карточка сделки: {type(e).__name__} {_err(e)[:120]}", flush=True)


STOP_KB = InlineKeyboardMarkup(inline_keyboard=[[
    InlineKeyboardButton(text="🛑 Остановить спам", callback_data="arb_stop_spam")]])


def alarm_start(text, pause_coin=None, deal=None):
    """pause_coin — монета, на которую бот «забивает», если спам остановили. deal — сделка, о продаже которой спам:
    в ней помним, что его остановили (иначе перезапуск бота начинал бы его заново)."""
    aid = uuid.uuid4().hex[:8]
    alarms[aid] = {"text": _with_px(venue_text(text)), "acked": bool(deal and deal.get("spam_off")),
                   "pause_coin": pause_coin, "deal": deal and deal["coin"]}
    return aid


def alarm_update(aid, text):
    if aid in alarms:
        alarms[aid]["text"] = _with_px(venue_text(text))


def alarm_end(aid):
    alarms.pop(aid, None)


async def spam_loop():
    while True:
        active = [a["text"] for a in alarms.values() if not a["acked"]] if not halted() else []
        chat = ctx.chat_get()
        if active and chat:
            if time.time() < _tg_flood["until"]:  # Telegram попросил подождать — не долбим
                await asyncio.sleep(1)
                continue
            text = "🚨🚨🚨 <b>ТРЕБУЕТСЯ ВНИМАНИЕ</b>\n\n" + "\n\n".join(active) + \
                   "\n\n<i>Остановить: кнопка ниже или /stop</i>"
            try:
                await ctx.bot.send_message(chat, text, parse_mode="HTML", reply_markup=_alarm_kb())
            except TelegramRetryAfter as e:
                _tg_flood["until"] = time.time() + e.retry_after
            except Exception as e:
                print(f"[arb] спам: {e}", flush=True)
            await asyncio.sleep(arb["spam_sec"])
        else:
            await asyncio.sleep(0.5)


# ================= ПЕРСИСТЕНТНОСТЬ =================

def _json_default(o):
    if isinstance(o, Decimal):
        return str(o)
    raise TypeError(type(o))


# Прочитано ли состояние из Upstash. Пока нет — ничего не пишем и новых сделок не
# начинаем: пустой список монет затёр бы настоящий, а сделка без сохранения
# потерялась бы при перезапуске.
store = {"loaded": False, "err": None}
_saved = {}  # ключ Upstash → что в нём сейчас лежит (одно и то же не переписываем)
# «Когда последний раз смотрели» меняется каждые несколько секунд; ради одного этого
# в Upstash не пишем — после перезапуска проверка просто случится сразу.
_VOLATILE = ("last_wallet_check", "last_gate_check", "card_t")


_save_lock = {"loop": None, "lock": None}


async def save():
    """Записи — строго по очереди: две одновременные могли дойти до Upstash в обратном порядке, и старое состояние
    легло бы поверх нового."""
    if not ctx.redis or not store["loaded"]:
        return
    loop = asyncio.get_running_loop()
    if _save_lock["loop"] is not loop:
        _save_lock.update(loop=loop, lock=asyncio.Lock())
    async with _save_lock["lock"]:
        await _save_now()


async def _save_now():
    sig = {
        "arb:config": json.dumps(arb),
        "arb:deals": json.dumps({c: {k: v for k, v in d.items() if k not in _VOLATILE}
                                 for c, d in deals.items()}, default=_json_default),
        "arb:rescues": json.dumps(rescues, default=_json_default),
    }
    todo = [k for k, s in sig.items() if _saved.get(k) != s]
    if not todo:
        return
    full = dict(sig, **{"arb:deals": json.dumps(deals, default=_json_default)})
    res = await asyncio.gather(*[ctx.redis("SET", k, full[k]) for k in todo], return_exceptions=True)
    for k, r in zip(todo, res):
        if not isinstance(r, Exception):
            _saved[k] = sig[k]


async def load():
    """Читает состояние из Upstash. False — Upstash не ответил, состояние не прочитано."""
    global deals, rescues
    if not ctx.redis:
        store["loaded"] = True
        return True
    raw = await asyncio.gather(
        ctx.redis("GET", "arb:config"), ctx.redis("GET", "arb:deals"),
        ctx.redis("GET", "arb:rescues"), ctx.redis("GET", "arb:gate_key"), ctx.redis("GET", "arb:aptos_key"),
        ctx.redis("GET", "arb:evm_keys"), ctx.redis("GET", "arb:bingx_key"), ctx.redis("GET", "arb:relay_key"),
        ctx.redis("GET", "arb:bybit_key"), ctx.redis("GET", "arb:iost_key"),
        return_exceptions=True)
    err = next((r for r in raw if isinstance(r, Exception)), None)
    if err is not None:
        store["err"] = str(err)[:200] or type(err).__name__
        print(f"[arb] состояние не прочитано: {store['err']}", flush=True)
        return False
    raw_cfg, raw_deal, raw_resc, raw_key, raw_apt, raw_evm, raw_bx, raw_relay, raw_by, raw_iost = raw
    try:
        if isinstance(raw_iost, str) and len(raw_iost.split()) == 2:
            set_iost_key(*raw_iost.split())
    except Exception as e:
        print(f"[arb] ключ IOST из Upstash не разобран: {type(e).__name__}", flush=True)
    try:
        k = json.loads(raw_by) if isinstance(raw_by, str) else None
        if k and k.get("key") and k.get("secret"):
            exchanges.set_bybit_key(k["key"], k["secret"])
    except Exception as e:
        print(f"[arb] ключ Bybit из Upstash не разобран: {type(e).__name__}", flush=True)
    try:
        if isinstance(raw_relay, str) and raw_relay.strip():
            set_relay_key(raw_relay.strip())
    except Exception as e:
        print(f"[arb] ключ промежуточного кошелька из Upstash не разобран: {type(e).__name__}", flush=True)
    try:
        k = json.loads(raw_bx) if isinstance(raw_bx, str) else None
        if k and k.get("key") and k.get("secret"):
            exchanges.set_bingx_key(k["key"], k["secret"], "upstash")
    except Exception as e:
        print(f"[arb] ключ BingX из Upstash не разобран: {type(e).__name__}", flush=True)
    try:
        for n, k in (json.loads(raw_evm) if isinstance(raw_evm, str) else {}).items():
            set_evm_net_key(n, k)
    except Exception as e:
        print(f"[arb] ключи EVM-сетей из Upstash не разобраны: {type(e).__name__}", flush=True)
    if isinstance(raw_apt, str) and raw_apt.strip():
        set_aptos_key(raw_apt.strip(), "upstash")
    try:
        k = json.loads(raw_key) if isinstance(raw_key, str) else None
        if k and k.get("key") and k.get("secret"):
            set_gate_key(k["key"], k["secret"], "upstash")
    except Exception as e:
        print(f"[arb] ключ Gate из Upstash не разобран: {type(e).__name__}", flush=True)
    try:
        if isinstance(raw_cfg, str):
            # Монеты, добавленные, пока Upstash не отвечал, не теряем.
            added = arb["coins"]
            arb.update(json.loads(raw_cfg))
            arb["coins"].update(added)
            if "riseslow_share" not in json.loads(raw_cfg) and arb.get("rise_share") == 35:
                arb["rise_share"] = 30.0  # 31.12: доля за час для быстрых сетей 35 → 30, у медленных теперь своя
            # Переезд с MEXC на Gate: сети MEXC к Gate не подходят — бот подберёт сети Gate заново.
            if "mexc_depth" in arb:
                arb["book_depth"] = arb.pop("mexc_depth")
            for cfg in arb["coins"].values():
                cfg.pop("mexc_net", None)
                cfg.setdefault("gate_net", None)
            for name, n in arb.get("networks", {}).items():
                register_net(name, n["rpc"], n["native"], n.get("aliases", []))
            add_presets()
            for name, url in arb.get("rpc_override", {}).items():
                if name in RPC_URLS:
                    RPC_URLS[name] = url
        if isinstance(raw_deal, str):
            deals = json.loads(raw_deal) or {}
        if isinstance(raw_resc, str):
            rescues = json.loads(raw_resc) or []
        if not deals:
            old = await ctx.redis("GET", "arb:deal")  # формат прошлой версии: одна сделка
            if isinstance(old, str) and old not in ("null", ""):
                od = json.loads(old)
                if od and od.get("coin"):
                    deals[od["coin"]] = od
                await ctx.redis("SET", "arb:deal", "null")
    except Exception as e:
        print(f"[arb] не удалось восстановить состояние: {e}", flush=True)
    store["loaded"], store["err"] = True, None
    return True


# ================= ПОИСК ВОЗМОЖНОСТИ =================

def _dl_add(kind, build):
    """Строка в данные для анализа. build() собирает её; любой сбой только в лог — сделке не мешает."""
    try:
        datalog.log.add(kind, build())
    except Exception as e:
        print(f"[datalog] {kind}: {type(e).__name__} {e}", flush=True)


def _dl_book(coin, pct, hasks, hbids, gasks, gbids, deal=""):
    """Снимок стаканов монеты в данные для анализа (сбой записи сделке не мешает)."""
    try:
        datalog.log.book_tick(coin, float(pct), hasks, hbids, gasks, gbids, deal=deal)
    except Exception as e:
        print(f"[datalog] {coin}: {type(e).__name__} {e}", flush=True)


# ---------- рывки цены на Gate («палки») ----------
#
# Монеты идут до Gate ~12 мин., и после резкого рывка цена за это время часто падает обратно. Поэтому после рывка
# нужен спред, который переживёт откат. Рывок — рост на spike_pct % и больше за ОДНУ минуту; плавный рост — не рывок.
# Числа — из проверки 442 рывков на минутных свечах Gate (примерно 8–9 сделок из 10 выходят в плюс):
#   до рывка             первые 5 мин.                      ещё 25 мин.
#   стояла ровно         рывок                              половина рывка
#   упала за сутки ≥5%   3/4 рывка                          половина рывка   (рывок — отскок)
#   росла раньше ≥5%     рывок                              3/4 рывка        (за сутки, но не прямо перед рывком)
#   росла прямо перед    рывок + рост за 30 мин. до него    половина этого   (рост ≥5%: это та же палка)
#
# Размах цены за час (от минимума до максимума) — памп, дамп или «пила», даже если за минуту рывка не было. Проверка на
# 21 тыс. случаев со спредом за 35 дней (510 монет HTX/Gate): чем шире размах, тем глубже откат, пока едут монеты.
#   нужно чистыми = 20% × (размах − 2.5%):  размах 10% → 1.5%, 20% → 3.5%, 50% → 9.5%; в медленных сетях — вдвое больше.
# На данных, которых формула не видела, вместе с рывками отсеивает 76% крупных минусов (одни рывки — 37%).
# Рост за час (от минимума до более позднего максимума) от 5% — по просьбе владельца строже: чистыми от 30% роста (20% → 6%), в медленных сетях от 50%.
# Рост за 4 часа от 10% — чистыми от 25% роста (20% → 5%), в медленных сетях от 30%.
# За 8 часов (от 15%) — от 15% / 20% роста, за сутки (от 20%) — от 5% / 10%: чем старше памп, тем меньше откат.
# Рывков несколько — берём самый строгий. Сети, где доставка идёт около часа и дольше, на рывках не берём.

SPIKE_FIRST_SEC = 5 * 60
SPIKE_SEC = 30 * 60
SPIKE_TREND = 5.0         # % — с какого изменения считаем, что монета росла / упала
SPIKE_CAP = 25.0          # больше такого спреда не требуем никогда
SPIKE_FEES = 0.4          # торговые комиссии HTX и Gate: проценты правила — чистые
SPIKE_MIN_USD = 300       # меньше наторговали на Gate за 15 мин. — это не рывок, а одна случайная сделка
SPIKE_SLOW_NETS = ("waves", "trx", "mina")
RANGE_SEC = 3600
RANGE_FREE = 2.5          # % — обычное движение цены за час
RISE_MIN = {1: 5.0, 4: 10.0, 8: 15.0, 24: 20.0, 48: 30.0, 72: 30.0, 96: 30.0, 120: 50.0, 144: 50.0, 168: 50.0}  # часы → с какого роста (%) за это время действует правило роста
RISE_NAME = {1: "час", 4: "4 часа", 8: "8 часов", 24: "сутки", 48: "2 дня", 72: "3 дня", 96: "4 дня", 120: "5 дней", 144: "6 дней", 168: "неделю"}
RISE_OLD_CAP = (3.0, 5.0)  # памп старше суток требует не больше этого, %: быстрые / медленные сети
_spike_week = {}          # монета → (когда спросили, часовые свечи за неделю)
RANGE_MIN_NEED = 1.0      # меньше этого не требуем: на спокойных монетах правило молчит
SPIKE_NO = D(999)         # «не брать ни при каком спреде»
_spike = {}               # монета → (когда спросили, [рывки])
_spike_day = {}           # монета → (когда спросили, пятиминутные свечи за сутки)


def spike_calc(m1, k5, now, th, step=60):
    """Рывки за последние 30 мин. m1 — свечи по step сек. [(начало, цена закрытия, оборот $)], рост считаем за скользящую
    минуту (на стыке двух минутных свечей рывок «разрезался» бы пополам). k5 — функция, отдающая пятиминутные
    [(начало, цена закрытия)] (спрашиваем, только если рывок есть). Время без сделок — по прошлой цене."""
    if not m1 or th <= 0:
        return []
    rows = {int(t): (float(c), float(v)) for t, c, v in m1}
    t, end = min(rows), int(now // step * step)
    close, vol, last = {}, {}, None
    while t <= end:
        if t in rows:
            last = rows[t][0]
        close[t], vol[t] = last, rows.get(t, (0, 0.0))[1]
        t += step
    hits, back = [], 60 if step >= 60 else 60 + step  # до начала минуты: внутри свечи её первую сделку не видно
    for t in close:
        pre = close.get(t - back)
        if pre and now - min(now, t + step) <= SPIKE_SEC and (close[t] / pre - 1) * 100 >= th - 1e-9:
            hits.append(((close[t] / pre - 1) * 100, t, pre))
    out, day = [], None
    for j, t, pre in sorted(hits, reverse=True):
        if any(abs(t - x["t"]) < 60 for x in out):
            continue  # тот же рывок, сдвинутый на несколько секунд, — самый большой уже взяли
        if sum(v for x, v in vol.items() if x > t - 15 * 60) < SPIKE_MIN_USD:
            continue
        before = close.get(t - back - 30 * 60) or close[min(close)]
        climb = (pre / before - 1) * 100
        if day is None:
            day = k5()
        w = sorted(c for x, c in day if t - 60 - 86400 <= x <= t - 60 - 300)
        rel = (pre / w[len(w) // 2] - 1) * 100 if w else 0.0
        if climb >= SPIKE_TREND:
            kind, first = "росла прямо перед рывком", ((1 + j / 100) * (1 + climb / 100) - 1) * 100
            later = first / 2
        elif rel >= SPIKE_TREND:
            kind, first, later = "росла в течение дня", j, j * 0.75
        elif rel <= -SPIKE_TREND:
            kind, first, later = "отскок после падения", j * 0.75, j / 2
        else:
            kind, first, later = "до рывка стояла ровно", j, j / 2
        out.append({"end": min(now, t + step), "t": t, "j": j, "kind": kind,
                    "first": min(first, SPIKE_CAP), "later": min(later, SPIKE_CAP)})
    return sorted(out, key=lambda x: x["t"])


def range_calc(m1, now, share, rise=0):
    """Размах цены и рост за час как записи для _spike: [{…, "wide": True}] или [], если всё обычно. Свечи — как в spike_calc.
    share — доля размаха, rise — доля роста (от минимума до более позднего максимума), % ; 0 — правило выключено."""
    if not m1 or (share <= 0 and rise <= 0):
        return []
    rows = sorted((int(t), float(c), float(v)) for t, c, v in m1)
    hour = [x for x in rows if x[0] > now - RANGE_SEC]
    before = [x for x in rows if x[0] <= now - RANGE_SEC][-1:]  # с какой цены час начался
    px = [c for _, c, _ in before + hour if c > 0]
    if not px or sum(v for _, _, v in hour) < SPIKE_MIN_USD:
        return []
    out, up = [], _climb(px)
    if rise > 0 and up >= RISE_MIN[1]:
        need = rise / 100 * up
        out.append({"end": now, "t": now, "j": up, "kind": "рост за час", "wide": True, "rise": 1, "first": need, "later": need})
    size = (max(px) / min(px) - 1) * 100
    need = share / 100 * (size - RANGE_FREE)
    if share > 0 and need * 2 >= RANGE_MIN_NEED:  # ×2 — для медленных сетей
        out.append({"end": now, "t": now, "j": size, "kind": "размах за час", "wide": True, "first": need, "later": need})
    return out


def _climb(px):
    """Самый большой рост внутри ряда цен: от минимума до более позднего максимума, %."""
    low, up = px[0] if px else 0, 0.0
    for c in px:
        low = min(low, c)
        up = max(up, (c / low - 1) * 100)
    return up


def rise_need(hours, up, share, slow):
    """Какой чистый спред (%) требует рост up % за hours часов."""
    need = share / 100 * up
    return min(need, RISE_OLD_CAP[slow]) if hours > 24 else need


def long_rise_calc(m1, k5, now, shares):
    """Рост за 4 часа … неделю как записи для _spike. k5 — давние свечи [(начало, закрытие, оборот $)],
    m1 — свежие свечи; shares — {часы: доля роста, %; 0 — правило выключено}."""
    if not m1:
        return []
    first, out = min(int(t) for t, _, _ in m1), []
    rows = sorted([(int(t), float(c), float(v)) for t, c, v in k5 if t < first]
                  + [(int(t), float(c), float(v)) for t, c, v in m1])
    for hours, share in shares.items():
        part = [x for x in rows if x[0] > now - hours * 3600 and x[1] > 0]
        up = _climb([c for _, c, _ in part])
        if share <= 0 or up < RISE_MIN[hours] or sum(v for _, _, v in part) < SPIKE_MIN_USD:
            continue
        need = rise_need(hours, up, share, True)
        out.append({"end": now, "t": now, "j": up, "kind": f"рост за {RISE_NAME[hours]}", "wide": True, "rise": hours,
                    "first": need, "later": need})
    return out


def _candle_name(sec):
    return f"{sec // 3600}h" if sec >= 3600 else f"{sec // 60}m"


async def _candles(coin, sec, limit):
    """Свечи Gate по sec сек. (10 / 60 / 300 / 3600): (шаг, свечи). Пары на Gate нет (монета только на Bybit) — свечи Bybit,
    короче минуты у неё нет. Свеча — (начало, закрытие, оборот $)."""
    sym = gsym(coin)
    where = VENUE.get() or venue_of(coin)  # рывок ищем там, где будем продавать
    if where == "bingx":
        sec = max(sec, 60)
        async with http().get(f"https://open-api.bingx.com/openApi/spot/v1/market/kline?symbol={coin.upper()}-USDT&interval={_candle_name(sec)}"
                              f"&limit={limit}&timestamp={int(time.time() * 1000)}", timeout=aiohttp.ClientTimeout(total=10)) as resp:
            data = json.loads(await resp.text())
        if data.get("code") not in (0, None) or not data.get("data"):
            raise ExchangeError(f"BingX: свечи {coin} — {str(data.get('msg') or 'пусто')[:100]}")
        return sec, sorted((int(x[0]) // 1000, float(x[4]), float(x[7])) for x in data["data"])
    try:
        if where == "bybit":
            raise ExchangeError("INVALID_CURRENCY")  # продаём на Bybit — свечи ниже
        rows = await gate_req("GET", "/spot/candlesticks", {"currency_pair": sym, "interval": f"{sec}s" if sec < 60 else _candle_name(sec),
                                                            "limit": limit}, signed=False)
        return sec, [(int(x[0]), float(x[2]), float(x[1])) for x in rows or []]
    except ExchangeError as e:
        if "INVALID_CURRENCY" not in str(e):
            raise
    sec = max(sec, 60)
    res = await by_public("/v5/market/kline", {"category": "spot", "symbol": bysym(sym), "interval": str(sec // 60),
                                               "limit": limit})
    return sec, [(int(x[0]) // 1000, float(x[4]), float(x[6])) for x in reversed(res.get("list") or [])]


_range_said = {}           # монета → когда писали в журнал о размахе


def _range_share():
    v = arb.get("range_share", 20)
    return float(20 if v is None else v)


RISE_BASE = {"rise": 30.0, "rise4": 25.0, "rise8": 15.0, "rise24": 5.0,
             "riseslow": 50.0, "rise4slow": 30.0, "rise8slow": 20.0, "rise24slow": 10.0,
             "rise48": 4.0, "rise72": 3.0, "rise96": 2.0, "rise120": 2.0, "rise144": 1.0, "rise168": 1.0,
             "rise48slow": 10.0, "rise72slow": 7.0, "rise96slow": 5.0, "rise120slow": 3.0, "rise144slow": 3.0, "rise168slow": 3.0}


def _rise_share(hours=1, slow=False):
    """Какую долю роста за hours часов (RISE_MIN) требуем чистым спредом, %."""
    word = ("rise" if hours == 1 else f"rise{hours}") + ("slow" if slow else "")
    v = arb.get(word + "_share")
    return float(RISE_BASE[word] if v is None else v)


async def spike_refresh(coin, ttl=10):
    """Свежие рывки по монете (кэш ttl сек.). Биржа не ответила — годится ответ не старше 2 мин., иначе ошибка."""
    hit = _spike.get(coin)
    th, share, rise = float(arb.get("spike_pct", 6) or 0), _range_share(), max(_rise_share(), _rise_share(slow=True))
    longer = {h: max(_rise_share(h), _rise_share(h, True)) for h in RISE_MIN if h > 1}
    if th <= 0 and share <= 0 and rise <= 0 and max(longer.values()) <= 0:
        _spike.pop(coin, None)
        return []
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    try:
        step, m1 = await _candles(coin, 10, 480)  # 80 мин.: 30 — где ищем рывок, ещё 30 — что было до него
        now, day = time.time(), _spike_day.get(coin)
        found = spike_calc(m1, lambda: [(0, 0.0)], now, th, step)  # есть ли рывок вообще — без суточных свечей
        if (found or max(longer.values()) > 0) and (not day or now - day[0] > 600):
            day = _spike_day[coin] = (now, (await _candles(coin, 300, 320))[1])
        if found:
            found = spike_calc(m1, lambda: [(t, c) for t, c, _ in day[1]], now, th, step)
        week = _spike_week.get(coin)
        if max(v for h, v in longer.items() if h > 24) > 0 and (not week or now - week[0] > 1800):
            try:
                week = _spike_week[coin] = (now, (await _candles(coin, 3600, 170))[1])
            except Exception as e:  # пампы старше суток мешают слабо — из-за них остальные правила не бросаем
                print(f"[spike] {coin}: свечи за неделю не получил: {_err(e)[:120]}", flush=True)
                week = _spike_week[coin] = (now - 1500, week[1] if week else [])
        old = day[1] if day else []
        # Часовая свеча закрывается в конце часа: сдвигаем начало, чтобы цена не «случилась» раньше, чем была.
        edge = min((t for t, _, _ in old), default=now)
        hourly = [(t + 3300, c, v) for t, c, v in (week[1] if week else []) if t + 3600 <= edge]
        wide = range_calc(m1, now, share, rise) + long_rise_calc(m1, hourly + old, now, longer)
    except Exception:
        if hit and time.time() - hit[0] < 120:
            return hit[1]
        raise
    known = [x["t"] for x in hit[1] if not x.get("wide")] if hit else []
    top = max(wide, key=lambda x: x["first"], default=None)
    if top and top["first"] >= RANGE_MIN_NEED and time.time() - _range_said.get(coin, 0) > SPIKE_SEC:
        _range_said[coin] = time.time()
        print(f"[spike] {coin}: {top['kind']} {top['j']:.1f}%: нужно {top['first']:.1f}%", flush=True)
    for x in found:
        if all(abs(x["t"] - k) >= 60 for k in known):
            print(f"[spike] {coin}: +{x['j']:.1f}% за минуту, {x['kind']}: нужно {x['first']:.1f}% / {x['later']:.1f}%",
                  flush=True)
    found = found + wide
    _spike[coin] = (now, found)
    return found


SPIKE_IDLE_SEC = 60        # цена Gate стоит — свечи монеты для заявок освежаем раз в столько
_spike_bid = {}            # монета → (покупатель Gate, при котором смотрели свечи)


def _spike_known(coin, cfg):
    """Про рывки монеты знаем достаточно свежо, чтобы решать о заявке."""
    return (_spike_ok(cfg) or (float(arb.get("spike_pct", 6) or 0) <= 0 and _range_share() <= 0
                              and all(_rise_share(h, _spike_slow(cfg)) <= 0 for h in RISE_MIN))
            or time.time() - (_spike.get(coin) or (0,))[0] < 120)


async def spike_prefetch(coins):
    """Свечи для заявок: по всем монетам разом, а не по очереди внутри прохода (стаканы за это время устарели бы).
    Рывок двигает лучшего покупателя Gate, поэтому пока он не вырос на 2%, хватает свечей минутной давности."""
    gate = asyncio.Semaphore(8)

    async def one(coin, bid):
        async with gate:
            try:
                await spike_refresh(coin, ttl=3)
                _spike_bid[coin] = bid
            except Exception as e:
                print(f"[spike] {coin}: свечи не получил: {_err(e)[:120]}", flush=True)
    now, todo = time.time(), []
    for coin, bid in coins:
        age, was = now - (_spike.get(coin) or (0,))[0], _spike_bid.get(coin)
        if age >= SPIKE_IDLE_SEC or (age >= 3 and (was is None or bid > was * D("1.02"))):
            todo.append((-age, coin, bid))
    todo.sort(key=lambda x: x[0])  # давно не смотрели — первыми; остальные — в следующий проход
    if todo:
        await asyncio.wait([asyncio.ensure_future(one(c, b)) for _, c, b in todo[:40]], timeout=2.5)


def _spike_ok(cfg):
    """Покупка по ⚡: рывок ты видел в предупреждении, правило рывков не применяем."""
    return _forced(cfg) or bool(cfg.get("spike_ok")) or (cfg.get("spike_ok_until") or 0) > time.time()


def _spike_slow(cfg):
    return bool(cfg) and (cfg.get("net") in SPIKE_SLOW_NETS or bool(cfg.get("slow_net")))


def bx_slow_net(route):
    """Сделка BingX идёт по медленной сети (WAVES, TRON, MINA) — правило рывков там строже, как у покупок на HTX."""
    words = set(re.findall(r"[A-Z0-9]+", f"{route.get('net')} {route.get('title')} {route.get('gate_chain')}".upper()))
    return bool(words & {"WAVES", "TRX", "TRC20", "TRON", "MINA"})


def _spike_now(coin, cfg=None):
    """Самое строгое из того, что сейчас действует, — рывок или размах за час: (чистый %, запись) или None.
    В медленной сети рывок строже всего (не берём вовсе), а размах требует вдвое больше."""
    now, best, slow = time.time(), None, _spike_slow(cfg)
    jumps, wide = float(arb.get("spike_pct", 6) or 0) > 0, _range_share() > 0
    for x in (_spike.get(coin) or (0, []))[1]:
        age = now - x["end"]
        if age > SPIKE_SEC or not (_rise_share(x["rise"], slow) > 0 if x.get("rise") else wide if x.get("wide") else jumps):
            continue
        need = x["first"] if age <= SPIKE_FIRST_SEC else x["later"]
        if x.get("rise"):
            need = rise_need(x["rise"], x["j"], _rise_share(x["rise"], slow), slow)  # доля своя у быстрых и медленных сетей
        elif x.get("wide"):
            need = min(need * (2 if slow else 1), SPIKE_CAP)
            if need < RANGE_MIN_NEED:
                continue
        rank = float(SPIKE_NO) if slow and not x.get("wide") else need
        if best is None or rank > best[0]:
            best = (rank, need, x)
    return best and best[1:]


def spike_need(coin, cfg):
    """Какой спред (с торговыми комиссиями) нужен сейчас из-за рывка или размаха цены; 0 — всё спокойно или покупка по ⚡."""
    hit = None if _spike_ok(cfg) else _spike_now(coin, cfg)
    if not hit:
        return D(0)
    if _spike_slow(cfg) and not hit[1].get("wide"):
        return SPIKE_NO
    return D(str(round(hit[0] + SPIKE_FEES, 2)))


def spike_text(coin, cfg=None):
    """«рост на Gate +8.1% за минуту 3 мин. назад (…)»; '' — всё спокойно."""
    hit = _spike_now(coin, cfg)
    if not hit:
        return ""
    need, x = hit
    if x.get("rise"):
        return (f"за {RISE_NAME[x['rise']]} на Gate выросла на {x['j']:.1f}% — сейчас нужен спред от {need:.1f}% чистыми "
                f"({_rise_share(x['rise'], _spike_slow(cfg)):g}% от роста)")
    if x.get("wide"):
        return f"цена на Gate скачет: за час размах {x['j']:.1f}% — сейчас нужен спред от {need:.1f}% чистыми"
    return (f"рывок на Gate: +{x['j']:.1f}% за минуту, {_ago(x['end'])} назад ({x['kind']}) — "
            + ("в этой сети монеты идут слишком долго, на рывках не беру" if _spike_slow(cfg) else
               f"сейчас нужен спред от {need:.1f}% чистыми"))


async def spike_floor(coin, cfg, pct, ttl=10):
    """Процент покупки с учётом рывка. Узнать про рывки не вышло — не покупаем (следующий шаг спросит снова)."""
    if _spike_ok(cfg):
        return pct
    try:
        await spike_refresh(coin, ttl)
    except Exception as e:
        print(f"[spike] {coin}: свечи не получил, не покупаю: {_err(e)[:120]}", flush=True)
        return SPIKE_NO
    return max(pct, spike_need(coin, cfg))


async def spike_warn(coin):
    """К ответу на ⚡: цены покупки и продажи и предупреждение, если был рывок."""
    px = await price_text(coin)
    try:
        await asyncio.wait_for(spike_refresh(coin), 4)
    except Exception:
        return px
    t = spike_text(coin)
    return px + (f"\n⚠️ {t}. По ⚡ покупаю всё равно." if t else "")


@by_coin
async def check_opportunity(coin, cfg, live=None):
    """Спред HTX→Gate по лучшим ценам. None, если ниже минимума. live: (покупатели Gate, продавцы HTX) из потока — без запросов."""
    sym = gsym(coin)
    hpair = hsym(coin, cfg)
    ttl = HOT_TTL if live else 0  # что для частых монет обновляется постоянно, заново не спрашиваем
    try:
        (gbids, gasks), (hbids, hasks) = ((live[0], []), ([], live[1])) if live else \
            await asyncio.gather(gate_depth(sym), htx_depth(hpair))
    except ExchangeError as e:
        # Чтобы из ошибки было видно, по какой именно паре спрашивали каждую биржу.
        raise ExchangeError(f"Gate {sym} / HTX {hpair}: {e}")
    if not gbids or not hasks:
        return None
    if not live:
        _dl_book(coin, coin_pct(cfg), hasks, hbids, gasks, gbids)
    gbids = bids_after(gbids, held_qty(deals.get(coin)))
    if not gbids:
        return None  # наши же едущие монеты заберут весь стакан
    if not live:  # в потоке нет покупателей HTX, а заявкам они нужны
        _books[coin] = {"t": time.time(), "hasks": hasks, "hbids": hbids, "gbids": gbids, "hpair": hpair}
    gate_bid = gbids[0][0]
    pct = coin_pct(cfg)
    max_price = gate_bid * _ref_ratio(cfg) / (1 + pct / 100)
    cap = exact_cap(hpair)  # названный HTX или заведомо недостижимая цена; по мягкой оценке (+15%) не отсекаем
    if cap is not None and hasks[0][0] > cap:
        # HTX не даст купить у этих продавцов (потолок цены) — ордер «купить сразу» уйдёт впустую.
        # Такие монеты ловит заявка первыми среди покупателей (ambush).
        return None
    if hasks[0][0] <= max_price:
        # Продавец по нужной цене есть — проверяем, не наш ли это ордер.
        hasks = await without_my_asks(hpair, hasks, ttl or 3)
        if not hasks:
            return None
    if hasks[0][0] <= max_price:
        # Был рывок на Gate — нужен спред больше обычного.
        need = await spike_floor(coin, cfg, pct, ttl or 10)
        if need > pct:
            top = gate_bid * _ref_ratio(cfg) / (1 + need / 100)
            if hasks[0][0] > top:
                await _spike_note(coin, cfg, hasks, gbids, max_price, pct)
                return None
            pct, max_price = need, top
    base = {"gate_bid": gate_bid, "max_price": max_price, "asks": hasks, "bids": gbids, "pct": pct}
    if hasks[0][0] <= max_price:
        # Продавцы в пределах процента — можно выкупать сразу.
        return dict(base, mode="taker", spread=(gate_bid - hasks[0][0]) / hasks[0][0] * 100)
    # Своих ордеров на покупку в стакане не держим: покупаем только у продавцов.
    return None


async def _spike_note(coin, cfg, hasks, gbids, max_price, pct):
    """Спред монеты есть, но после рывка его мало: причина — в /arb, а если было что покупать — и в чат."""
    spread = (gbids[0][0] / hasks[0][0] - 1) * 100
    why = spike_text(coin, cfg) or "не получил свечи Gate — не знаю, был ли рывок"
    why_not[coin] = (time.time(), f"спред {spread:.2f}%, но {why}")
    hit = _spike_now(coin, cfg)
    if not hit or plan_buy(hasks, max_price, D(10) ** 6, gbids, pct)[1] < 10:
        return
    await note_once(f"spike:{coin}", f"📈 <b>{coin}</b>: спред {spread:.2f}%, но {why}. Пока не покупаю.",
                    every=3 * 3600 if hit[1].get("wide") else SPIKE_SEC, kb=_force_kb(coin, pct))


def plan_buy(asks, max_price, budget, bids=None, pct=None):
    """Сколько монет купить по ордерам на продажу HTX не дороже max_price на
    сумму не больше budget. Если переданы bids (стакан покупателей Gate) и pct,
    каждая порция берётся, только если на Gate её прямо сейчас покупают с
    выгодой не ниже pct — чтобы не выкупить на HTX больше, чем Gate реально
    примет по нужной цене. Возвращает (кол-во, стоимость, последняя цена HTX)."""
    qty, cost, last = D(0), D(0), None
    bi = 0
    bid_left = bids[0][1] if bids else D(0)
    for price, level_qty in asks:
        if price > max_price:
            break
        avail = level_qty
        if bids is not None:
            need = price * (1 + pct / 100)
            matched = D(0)
            while bi < len(bids) and bids[bi][0] >= need and matched < avail:
                t = min(bid_left, avail - matched)
                if matched + t == matched:  # хвост за пределами точности — дальше не сдвинемся
                    break
                matched += t
                bid_left -= t
                if bid_left <= 0:
                    bi += 1
                    bid_left = bids[bi][1] if bi < len(bids) else D(0)
            avail = matched
        take = min(avail, (budget - cost) / price)
        if take <= 0:
            break
        qty += take
        cost += take * price
        last = price
        if take < level_qty:
            break
    return qty, cost, last


def ladder_price(breakeven, k, step_pct, floor_pct, best_other_ask, tick):
    """Цена лимитки на Gate на шаге k: безубыток минус k шагов, но не выше, чем
    на тик ниже ближайшего чужого ордера на продажу, и не ниже пола."""
    floor = round_up(breakeven * (1 - D(floor_pct) / 100), tick)
    # Своя ступень округляется вверх (чтобы «безубыток» не оказался на тик в
    # минусе), а цена под чужим продавцом — вниз (чтобы встать строго ниже него).
    price = round_up(breakeven * (1 - D(step_pct) * k / 100), tick)
    if best_other_ask is not None and best_other_ask - tick < price:
        price = round_down(best_other_ask - tick, tick)
    return max(price, floor), floor


_quiet_checks = contextvars.ContextVar("quiet_checks", default=False)
_skip_notes = {}
NOTE_KEEP_SEC = 300  # паузу сообщения от стольких секунд помним и после перезапуска


# Почему бот сейчас не покупает монету: {монета: (когда, текст)} — для /arb.
# В чат такие причины пишутся редко (note_once), а тут видна свежая.
class _WhyNot(dict):
    """Почему монета сейчас не торгуется: {монета: (время, текст)}. Каждую новую причину пишем
    в данные (одна и та же причина по монете — не чаще раза в 10 мин.)."""
    _seen = {}

    def __setitem__(self, coin, val):
        super().__setitem__(coin, val)
        try:
            text = str(val[1])
            key = (coin, re.sub(r"\d+(?:[.,]\d+)?", "#", text)[:120])
            now = time.time()
            if now - self._seen.get(key, 0) >= 600:
                if len(self._seen) > 5000:
                    self._seen.clear()
                self._seen[key] = now
                datalog.log.add("why", {"c": coin, "text": text[:400]})
        except Exception:
            pass


why_not = _WhyNot()
_INFO_KEYS = ("selllow", "addr1", "carrymsg", "ambhold", "bxwd", "dealerr", "auth", "forceok", "forceerr", "resume")  # это не отказ по монете, а пояснение


def _html_to_text(t):
    return re.sub(r"<[^>]+>", "", t)


DAILY = 24 * 3600  # отказы по монете — одно сообщение на монету в сутки
CHK_FAIL_SEC = 600  # спред не проверяется подряд столько — тогда уже сообщаем
# Пары нет на бирже (делистинг, пару убрали): такую монету не проверяем, раз в GONE_RECHECK смотрим снова.
_GONE_RE = re.compile(r"INVALID_CURRENCY|delisted|invalid symbol|invalid-parameter.*symbol|symbol.*not exist", re.I)
GONE_RECHECK = 6 * 3600
_gone = {}
_books = {}         # монета → последние стаканы из проверки спреда (для заявок)
_chk_fail = {}      # монета → с какого времени спред не проверяется подряд


def _err(e):
    return str(e) or type(e).__name__


def _is_net_error(e):
    """Обрыв связи / таймаут / 5xx биржи — пройдёт само, на следующем проходе."""
    return (isinstance(e, (asyncio.TimeoutError, aiohttp.ClientError, RpcUnavailable, json.JSONDecodeError))
            or bool(re.search(r"HTTP (5\d\d|429)|'code': 429|Too many requests|rate limit|credit rate exceeded|"
                              r"network issue, please retry|"  # BingX 100500: сбой у них самих
                              r"Gate создаёт адрес депозита",
                              str(e), re.I)))


async def note_once(key, text, every=1800, kb=None):
    """Сообщение не чаще раза в every секунд на ключ (чтобы не засыпать чат).
    Суточные отказы по монете — одно сообщение на монету, какой бы ни была причина.
    Время запоминаем в Upstash, чтобы перезапуск бота (обновление) не слал всё заново."""
    if _quiet_checks.get():
        return  # проверка впрок, настоящего спреда сейчас нет
    now = time.time()
    kind, _, coin = key.partition(":")
    if coin and kind not in _INFO_KEYS:
        why_not[coin] = (now, _html_to_text(text).split("\n")[0])
    elif key == "gate_perm":
        why_not["*"] = (now, _html_to_text(text).split("\n")[0])
    daily = every >= DAILY
    slot = f"day:{coin}" if daily and coin and kind not in _INFO_KEYS else key
    sent = arb.setdefault("notes_sent", {}) if every >= NOTE_KEEP_SEC else None
    last = max(_skip_notes.get(slot, 0), sent.get(slot, 0) if sent is not None else 0)
    if now - last >= every:
        _skip_notes[slot] = now
        if sent is not None:
            for k in [k for k, t in sent.items() if now - t >= DAILY]:
                sent.pop(k)
            sent[slot] = now
            await save()
        await notify(text, kb=kb) if kb is not None else await notify(text)


engine_state = {"last_pass": 0.0}
_pass_log = {"t": 0.0, "all": [], "amb": []}  # сколько секунд идёт проход движка — раз в 10 мин. в лог


def _note_pass(total, amb):
    p = _pass_log
    p["all"].append(total)
    p["amb"].append(amb)
    if not p["t"]:
        p["t"] = time.time()
    if time.time() - p["t"] >= 600 or (len(p["all"]) == 20 and not p.get("first")):
        p["first"] = True
        a, m = sorted(p["all"]), sorted(p["amb"])
        print(f"[arb] проход: обычно {a[len(a) // 2]:.1f} с, самый долгий {a[-1]:.1f} с; из них заявки — "
              f"{m[len(m) // 2]:.1f} / {m[-1]:.1f} с; проходов {len(a)}", flush=True)
        p.update(t=time.time(), all=[], amb=[])


# Ошибки ключа API: ключ удалён / истёк / нет прав / неверная подпись / IP не в белом
# списке. Повтор не поможет — нужен новый ключ (или права/IP).
_AUTH_MARKERS = ("bybit не пускает ключ", "(10003)", "(10004)", "(10005)", "(10010)", "(33004)", "api-signature-not-valid", "invalid-access-key", "login-required", "api-key-invalid",
                 "(invalid_key)", "(invalid_signature)", "(missing_required_header)", "(forbidden)",
                 "(read_only)", "(ip_forbidden)", "не заданы gate_api_key")


def is_auth_error(e):
    t = str(e).lower()
    return any(m in t for m in _AUTH_MARKERS)


async def notify_auth_error(e):
    """Один раз в час на биржу — вместо ошибки от каждой сделки каждые 5 минут."""
    t = str(e)
    if "Bybit" in t:
        await note_once("auth:Bybit", (
            f"⛔ <b>Bybit не принимает ключ</b>: <code>{html.escape(t[:200])}</code>\nСделки с продажей на Bybit стоят, "
            f"повторяю сам. Проверь на Bybit права ключа (спот-торговля, перевод между счетами) и IP сервера в белом "
            f"списке; новый ключ — /arb_key bybit КЛЮЧ СЕКРЕТ. Об этом — раз в час."), every=3600)
        return
    ex = "Gate" if "Gate" in t else "HTX" if "HTX" in t else "биржи"
    stuck = ", ".join(sorted(deals)) or "новые сделки не начинаются"
    ip = re.search(r"whitelist[^0-9]*(\d{1,3}(?:\.\d{1,3}){3})", t, re.I)
    if ip:
        # Ключ рабочий, просто сервер бота сменил IP (новый сервис / Render сменил адрес).
        await note_once(f"auth:{ex}", (
            f"⛔ <b>{ex} не пускает сервер бота</b>: IP <code>{ip.group(1)}</code> нет в белом списке ключа.\n"
            f"Сделки стоят, пока IP не добавят (повторяю сами, монеты никуда не деваются): {stuck}.\n"
            f"Что сделать: на {ex} → API-ключи → этот ключ → IP-адреса — добавь <code>{ip.group(1)}</code> "
            f"(все IP сервера показывает /arb_key). Новый ключ не нужен, перезапуск тоже.\n"
            f"Об этом — не чаще раза в час."), every=3600)
        return
    await note_once(f"auth:{ex}", (
        f"⛔ <b>Ключ API {ex} не принимается</b>: <code>{html.escape(t[:200])}</code>\n"
        f"Пока ключ не заменят, сделки стоят (повторяю сами, монеты никуда не деваются): {stuck}.\n"
        f"Что сделать: создай на {ex} новый API-ключ (права: просмотр аккаунта, спот-торговля, просмотр "
        f"депозитов{' и вывод' if ex == 'HTX' else ''}), впиши его в Render в "
        f"{'GATE_API_KEY / GATE_API_SECRET' if ex == 'Gate' else 'HTX_API_KEY / HTX_API_SECRET'} и перезапусти бота.\n"
        f"Если ключ привязан к IP — добавь IP сервера (Render → сервис → Connect → Outbound IP).\n"
        f"Об этом — не чаще раза в час."), every=3600)
PAUSE_SEC = 300
# Продажа по ордерам на покупку Gate (если цели нет, но покупателей много):
# лимитка по лучшему покупателю, ждём SELL_HOLD_SEC; потом по следующему
# покупателю не ниже −step_pct%; ждём; снимаем и ждём SELL_PAUSE_SEC новых.
SELL_MIN_BIDS = 5      # сколько ордеров на покупку выше пола считать «много»
SELL_HOLD_SEC = 90
SELL_PAUSE_SEC = 30


STOP_WHY = "остановлено командой /arb_stop"
HALT_WHY = "всё остановлено командой /arb_stop — продолжить: /arb_on"


class Halted(Exception):
    """/arb_stop без монеты: шаг сделки не начинаем, она замерла до /arb_on."""


def halted():
    """Остановлено всё, включая текущие сделки (/arb_stop без монеты), — до /arb on."""
    return bool(arb.get("halt"))


def _not_halted():
    if halted():
        raise Halted(HALT_WHY)


async def _halt_deal(d, alarm):
    """Сделка замирает: свои ордера на покупку и продажу снимаем, монеты остаются где есть."""
    if alarm["id"]:
        alarm_end(alarm["id"])
        alarm["id"] = None
    if d.get("order"):
        await _cancel_order(d)
    sym = gsym(d["coin"])
    if d.get("sell_try") and not await _sell_recover(d, sym):
        return
    if d.get("sell"):
        await _sell_cancel(d, sym)
    d["halted"] = True
    d["ladder_since"] = None  # продолжим — лесенка цен с начала
    await save()


def hold_coins():
    """Монеты «купить и не выводить» (/arb_hold): обычный арбитраж их не трогает — он бы их вывел."""
    return arb.get("hold") or {}


def coin_stopped(coin):
    """Покупку монеты остановили командой /arb_stop — до /arb_resume или ⚡."""
    return coin in (arb.get("stopped") or {})


def _unstop(coin):
    """⚡ или /arb_add после /arb_stop — покупать снова."""
    (arb.get("stopped") or {}).pop(coin, None)
    if coin in deals:
        deals[coin].pop("stop_req", None)


def coin_paused(coin):
    if coin_stopped(coin) or coin in hold_coins():
        return True
    until = arb.setdefault("paused", {}).get(coin)
    if until and time.time() < until:
        return True
    arb["paused"].pop(coin, None)
    return False

def _ago(ts):
    if not ts:
        return "—"
    sec = int(time.time() - ts)
    return f"{sec} сек" if sec < 120 else f"{sec // 60} мин"


async def engine_loop():
    while True:
        engine_state["last_pass"] = time.time()
        if arb.get("bx_no_transfer") and not arb["dry_run"]:
            spawn(bx_sell_blocked())  # право у ключа могли уже включить — не ждём подходящей монеты
        try:
            if not store["loaded"]:
                for c in arb["coins"]:
                    why_not[c] = (time.time(), "данные ещё не прочитаны — сделки не начинаю, пока не прочитаю состояние")
            elif arb["enabled"] and arb["coins"]:
                if auto_cleanup():
                    await save()
                # Все монеты списка проверяются ПАРАЛЛЕЛЬНО: время прохода = одному
                # запросу, а не сумме по монетам. Первой пробуем монету с большим спредом.
                # Сначала — монеты, для которых ещё не найдена настоящая пара на HTX:
                # без этого спред считался бы по чужой монете с тем же тикером.
                for coin, cfg in list(arb["coins"].items()):
                    if not cfg.get("htx_symbol") and coin not in hold_coins():
                        try:
                            res = await resolve_coin(coin, cfg)
                            await save()
                            await notify(f"🔎 <b>{coin}</b>: на HTX это <b>{res['htx_ticker']}</b>, пара "
                                         f"<code>{res['htx_pair']}</code> — дальше считаю спред по ней.")
                        except Exception as e:
                            if is_auth_error(e):
                                await notify_auth_error(e)
                                continue
                            if _is_net_error(e):
                                why_not[coin] = (time.time(), f"нет связи с биржей: {_err(e)}")
                                continue
                            await note_once(f"res:{coin}", f"⚠️ <b>{coin}</b>: не удалось найти монету на HTX: "
                                                           f"{html.escape(_err(e))}", every=DAILY)
                for c in list(arb.get("carry", {})):
                    # По монете стоит заявка — купленное копим до её конца (или до вывода при спреде ≥ 7%).
                    if c in arb["coins"] and c not in deals and (coin_stopped(c) or not coin_paused(c)) and c not in _amb_orders():
                        await flush_carry(c, arb["coins"][c])
                for c in arb["coins"]:
                    if coin_paused(c):
                        why_not[c] = (time.time(), f"{STOP_WHY} — /arb_resume {c}" if coin_stopped(c) else
                                      "покупаю отдельно и не вывожу (/arb_hold)" if c in hold_coins() else
                                      "на паузе после /stop аварии — /arb_resume")
                now = time.time()
                for c in arb["coins"]:
                    if _gone.get(c, 0) > now:
                        why_not[c] = (now, "пары нет на бирже (делистинг) — не проверяю, загляну через 6 ч")
                coins = [(c, cfg) for c, cfg in arb["coins"].items()
                         if cfg.get("htx_symbol") and not coin_paused(c) and not _in_rescue(c, cfg) and _gone.get(c, 0) <= now
                         and (c not in deals or (not is_bx(deals[c]) and deal_smooth(deals[c])))]
                opps = await asyncio.gather(*[_check_in(deals[c].get("venue") or "gate", c, cfg) if c in deals else check_opportunity(c, cfg)
                                              for c, cfg in coins], return_exceptions=True)
                found = []
                now = time.time()
                for (coin, cfg), opp in zip(coins, opps):
                    if isinstance(opp, Exception) and _GONE_RE.search(str(opp)):
                        # Пары больше нет на бирже (делистинг) — молча не проверяем, раз в 6 ч смотрим снова.
                        _gone[coin] = now + GONE_RECHECK
                        _chk_fail.pop(coin, None)
                        continue
                    if isinstance(opp, Exception):
                        # Разовый обрыв связи — не повод писать: через секунду проверим снова.
                        since = _chk_fail.setdefault(coin, now)
                        if now - since >= CHK_FAIL_SEC:
                            await note_once(f"chk:{coin}", f"⚠️ <b>{coin}</b>: спред не проверяется уже {_ago(since)}: "
                                                           f"<code>{html.escape(_err(opp))}</code>", every=DAILY)
                        else:
                            why_not[coin] = (now, f"не удалось проверить спред: {_err(opp)}")
                        continue
                    _chk_fail.pop(coin, None)
                    if opp:
                        _opp_since.setdefault(coin, now)  # с какого момента спред держится непрерывно
                        found.append((opp["spread"], coin, cfg, opp))
                    else:
                        _opp_since.pop(coin, None)
                # Первой — монета, где больше всего можно заработать в $ (сколько купить в пределах процента,
                # не больше денег, × спред), а не с самым большим %: 7% на 0.47$ — это 3 цента.
                try:
                    bank = (await htx_balance("usdt"))[0] + amb_locked_total()
                except Exception:
                    bank = D(10) ** 9
                found.sort(key=lambda x: _profit_est(x[3], bank), reverse=True)
                buyer = next((d for d in deals.values() if d.get("buying") and not is_bx(d)), None)
                if buyer is None:
                    for _, coin, cfg, opp in found:
                        if await (buy_more if coin in deals else try_start)(coin, cfg, opp):
                            break
                elif not buyer.get("preempt") and not buyer.get("ioc"):
                    # Покупатель занят другой монетой. Если у этой монеты сейчас реальный
                    # спред (есть продавцы) или он заметно лучше — перехватываем.
                    for spread, coin, cfg, opp in found:
                        if not should_preempt(buyer, opp, bank, coin):
                            continue
                        with in_venue((deals[coin].get("venue") or "gate") if coin in deals else VENUE.get()):
                            can = await try_start(coin, cfg, opp, check_only=True)
                        if can:
                            buyer["preempt"] = (f"переключаюсь на {coin}: спред {spread:.2f}%"
                                                + (" и есть продавцы по нужной цене" if opp["mode"] == "taker" else ""))
                            break
        except Exception as e:
            await note_once("engine_err", f"⚠️ Автоарбитраж: ошибка цикла: <code>{e}</code>", every=600)
            print(f"[arb] engine: {traceback.format_exc()}", flush=True)
        t_amb = time.time()
        try:
            await ambush_pass()
        except Exception as e:
            if is_auth_error(e):
                await notify_auth_error(e)
            elif not _is_net_error(e):
                await note_once("amb_err", f"⚠️ Заявки: ошибка: <code>{html.escape(_err(e))}</code>", every=1800)
                print(f"[amb] {traceback.format_exc()}", flush=True)
        _note_pass(time.time() - engine_state["last_pass"], time.time() - t_amb)
        await asyncio.sleep(arb["poll_sec"])



# ================= ЗАЯВКИ ПЕРВЫМИ СРЕДИ ПОКУПАТЕЛЕЙ (ambush) =================
#
# HTX не даёт купить дороже потолка (последняя цена + ~15%). Когда разрыв бид/аск большой, продавцы
# выше потолка и ордер «купить сразу» исполняется на 0. Тогда ставим свою заявку на покупку первыми
# среди покупателей — по самой высокой цене, при которой до Gate остаётся процент монеты (с комиссией
# вывода) и HTX её примет. Купленное уходит в отложенные (carry) и выводится, когда заявка закончилась
# (или сразу, если комиссия вывода ≤ amb_wd_share % прибыли купленного) — дальше обычные вывод и продажа.
#   * «пустые» монеты (разрыв бид/аск ≥ live_gap_pct) — заявки по amb_small_usd, до amb_small_max;
#   * «живые» — на сумму, которую Gate купит с процентом монеты, до amb_live_max;
#   * пока идёт покупка в сделке, новых заявок не ставим: деньги её;
#   * деньги из заявок снимаем, только когда их не хватает живым продавцам или живой заявке,
#     по которой идут исполнения (сначала маленькие, потом живые с меньшим спредом).
# Учёт надёжный: у заявки свой client-order-id ещё до отправки (ответ HTX мог не дойти), а из учёта
# она уходит, только когда HTX подтвердила, что заявка закрыта.

AMB_ELIG_TTL = 600      # проверки монеты (сети, MEXC, медиана…) для заявки — раз в 10 мин.
AMB_NEW_CHECKS = 2      # новых таких проверок за проход — не больше (они долгие, а стаканы стареют)
AMB_REPRICE_SEC = 5     # поднимать цену заявки не чаще (снижать — сразу)
AMB_SYNC_SEC = 3        # как часто смотреть исполнения заявок
AMB_ACTIVE_SEC = 600    # живая заявка «исполняется», если исполнения были за это время
AMB_BOOK_FRESH = 5      # стакан старше — заявку не ставим и не переставляем (и не снимаем из-за этого)
AMB_PENDING_SEC = 60    # заявку, которую HTX так и не показала, через столько перестаём ждать
_amb_elig = {}          # монета → (когда, можно ли, res монеты)
_amb_state = {"sync": 0.0, "boot": False}


def _amb_orders():
    return arb.setdefault("ambush", {})


def _in_rescue(coin, cfg):
    """Монету сейчас аварийно продаём на HTX (или «Исправил» забирает её остаток на вывод) — покупать её нельзя: выкупим
    свои же монеты, а новая сделка перехватит остаток."""
    hc = hcoin(coin, cfg)
    return coin in _fix_busy or (coin == "TLOS" and ((arb.get("telos") or {}).get("lost") or {}).get("st") in ("send", "wait")) or any(r.get("coin") == hc for r in rescues)


def _forced(cfg):
    """Идёт окно «⚡ Всё равно отработать» по монете."""
    return bool(cfg) and (cfg.get("force_until") or 0) > time.time() and bool(cfg.get("force_pct"))


def _ref_ratio(cfg):
    """Во сколько цена рынка (MEXC / медиана) ниже Gate — для ⚡ и сделки, начатой по ⚡. 1 — по Gate."""
    r = cfg.get("deal_ratio") or (cfg.get("force_ratio") if _forced(cfg) else None)
    try:
        r = D(str(r)) if r else D(1)
    except Exception:
        r = D(1)
    return r if D("0.5") < r <= 1 else D(1)


def _elig_key(coin, cfg):
    # В окне ⚡ проверки другие (процент с кнопки, без сверки с медианой) — и кэш свой.
    return coin + "!f" if _forced(cfg) else coin


async def _amb_res(coin, cfg):
    for k in (_elig_key(coin, cfg), coin, coin + "!f"):
        hit = _amb_elig.get(k)
        if hit and time.time() - hit[0] < AMB_ELIG_TTL and hit[2]:
            return hit[2]
    return None


AMB_RECHECK_UP = D("1.01")    # Gate подорожал с прошлой проверки больше чем на 1% — сверяем с рынком заново
AMB_RECHECK_DOWN = D("0.97")  # отказали на скачке, а цена вернулась — проверяем раньше, чем через 10 мин.


def _elig_hit(coin, cfg, gate_bid):
    """Прошлая проверка монеты, если она ещё годится: не старше 10 мин. и цена Gate с тех пор не ушла. Иначе бот
    поднимал бы заявку вслед за скачком одной Gate по старому «рынок подтвердил» (MLK: 0.026 → 0.053 → 0.028)."""
    hit = _amb_elig.get(_elig_key(coin, cfg))
    if not hit or time.time() - hit[0] >= AMB_ELIG_TTL:
        return None
    was = hit[3] if len(hit) > 3 else None
    if was and gate_bid and (gate_bid > was * AMB_RECHECK_UP if hit[1] else gate_bid < was * AMB_RECHECK_DOWN):
        return None
    return hit


async def _amb_eligible(coin, cfg, plan, gbids):
    """Те же проверки, что перед покупкой (сети, вывод/депозит, адрес, контракт, MEXC, медиана): раз в 10 мин. и при
    каждом подорожании Gate больше чем на 1%."""
    key = _elig_key(coin, cfg)
    hit = _elig_hit(coin, cfg, plan["gate_bid"])
    if hit:
        return hit[1]
    opp = {"gate_bid": plan["gate_bid"], "max_price": plan["price"], "asks": [(plan["price"], D(10) ** 9)],
           "bids": gbids, "pct": plan["pct"], "mode": "taker", "spread": plan["spread"]}
    try:
        ok = await try_start(coin, cfg, opp, check_only=True, ignore_funds=True)
        res = await resolve_coin(coin, cfg) if ok else None
    except Exception:
        ok, res = False, None
    _amb_elig[key] = (time.time(), bool(ok), res, plan["gate_bid"])
    return bool(ok)


def _gate_absorb_usd(gbids, price, pct):
    """Сколько $ (по цене заявки) Gate сейчас купит с процентом монеты."""
    lim = price * (1 + pct / 100)
    return sum((q for p, q in gbids if p >= lim), D(0)) * price


def _without_my_bid(coin, hbids):
    """Стакан покупателей HTX без нашей заявки: иначе «лучший покупатель» — мы сами."""
    o = _amb_orders().get(coin)
    if not o or o.get("pending"):
        return hbids
    # Вычитаем весь объём заявки, а не остаток: стакан снят раньше, чем мы узнали о свежих исполнениях,
    # и «лишний» кусок на нашей цене — это ещё мы, а не чужой покупатель.
    mp, mine = D(o["price"]), D(o["qty"])
    out = []
    for p, q in hbids:
        if p == mp:
            q = q - mine
            if q <= 0:
                continue
        out.append((p, q))
    return out


async def _amb_plan(coin, cfg, b):
    """Где и на сколько ставить заявку по монете. None — не ставить."""
    gbids, hpair = b["gbids"], b["hpair"]
    hasks, mine = b["hasks"], _csell().get(coin)
    if mine:  # наш ордер на продажу накопленного — не продавец
        hasks = [(p, q - _csell_left(coin) if p == D(mine["price"]) else q) for p, q in hasks]
        hasks = [(p, q) for p, q in hasks if q > 0]
    hbids = _without_my_bid(coin, b["hbids"])
    if not hasks or not gbids:
        return None
    if venue_of(coin) != "gate" and not by_ready(coin, venue_of(coin)):
        return None  # депозит на Bybit / BingX ещё не проверен — сначала маленькая сделка, заявок не ставим
    info = await htx_symbol(hpair)
    tick, step = info["tick"], info["step"]
    pct = coin_pct(cfg, coin)
    if pct >= SPIKE_NO:
        return None  # рывок, а сеть монеты медленная
    gate_bid = gbids[0][0]
    best_bid = hbids[0][0] if hbids else D(0)
    best_ask = hasks[0][0]
    gap = (best_ask - best_bid) / best_bid * 100 if best_bid > 0 else D(10) ** 6
    live = gap < D(str(arb.get("live_gap_pct", 15)))
    res = await _amb_res(coin, cfg)
    wd_fee = full_fee(res["htx_fee"], res.get("gas_usd"), gate_bid) if res else None  # вывод + сеть
    cap = band_cap(hpair)
    usd = D(str(arb.get("amb_small_usd", 45)))
    ref = gate_bid
    if _forced(cfg):
        # ⚡: процент с кнопки считается от цены рынка (MEXC / медиана на момент сообщения), а не от Gate.
        ref = gate_bid * _ref_ratio(cfg)
    price = None
    for _ in range(3):  # цена зависит от суммы (комиссия вывода), сумма у живых — от цены
        extra = fee_extra_pct(wd_fee, gate_bid, usd) if wd_fee is not None else D(0)
        price = round_down(ref / (1 + (pct + extra) / 100), tick)
        if cap is not None:
            price = min(price, round_down(cap, tick))
        if price <= 0:
            return None
        if live:
            # Сколько Gate купит с процентом, но не больше потолка живой заявки (по умолчанию 200$).
            usd = min(_gate_absorb_usd(gbids, price, pct), D(str(arb.get("amb_live_usd", 200))))
    if price <= best_bid:
        return None  # первыми среди покупателей не встать — не ставим
    if best_ask <= price and (cap is None or best_ask <= cap):
        # Продавцы по нужной цене есть и HTX даёт у них купить — это «купить сразу» (сделка), не заявка.
        # Но если их мало (пылинка на 0.47$, меньше минимума ордера HTX или одного вывода) — сделка их не
        # возьмёт, поэтому ставим заявку: она заберёт пылинку и встанет первой в покупателях на нормальную сумму.
        need_q = (D(res.get("htx_min_withdraw") or 0) + D(res.get("htx_fee") or 0)) if res else D(0)
        carry = arb.get("carry", {}).get(coin)
        tradable, _, _ = _sellers_tradable(hasks, gate_bid * _ref_ratio(cfg), pct, gbids, exact_cap(hpair),
                                           info["min_value"], need_q, D(carry["qty"]) if carry else D(0),
                                           fee=wd_fee, carry_cost=D(carry["cost"]) if carry else D(0),
                                           bank=await _bank(), accum=not cfg.get("probe") and not spike_need(coin, cfg),
                                           share=wd_share(cfg.get("net")), sell_min=D((res or {}).get("sell_min") or 0))
        if tradable:
            return None
    qty = clamp_qty(info, round_down(usd / price, step), price)  # больше лимита HTX на ордер не поставить
    if qty <= 0 or qty < info["min_qty"] or qty * price < info["min_value"]:
        return None
    if res and (qty - wd_fee) * gate_bid < D(res.get("sell_min") or 0) * SELL_MIN_X:
        return None  # купленное биржа продажи не примет: меньше её минимального ордера
    if res:
        carry = arb.get("carry", {}).get(coin) or {}
        if accum_small(D(carry.get("qty") or 0) + qty, D(carry.get("cost") or 0) + qty * price, gate_bid, pct, wd_fee,
                       D(res.get("htx_min_withdraw") or 0) + D(res.get("htx_fee") or 0), wd_share(cfg.get("net"))):
            return None  # вывод дорогой: даже полностью исполненная заявка — крошки
    return {"kind": "live" if live else "small", "pct": pct, "price": price, "qty": qty, "usd": qty * price,
            "spread": float((gate_bid / price - 1) * 100), "gate_bid": gate_bid, "hpair": hpair, "gap": float(gap),
            "info": info, "fee_known": wd_fee is not None}


def _mexc_bid(coin, gate_bid):
    """Лучший покупатель на MEXC из свежей сверки (≤ 5 с), если стакан там живой и монета та же."""
    hit = _mexc_xcheck.get(coin)
    if not hit or time.time() - hit[0] > 5 or not hit[1] or not hit[2]:
        return None
    mb, ma = hit[1], hit[2]
    mid = (mb + ma) / 2
    if (ma - mb) / mid > D("0.05") or not (D("0.67") < D(str(gate_bid)) / mid < D("1.5")):
        return None
    return mb


def _outbid(coin, cur):
    """Кто-то другой стоит в покупателях по нашей цене или выше."""
    b = _books.get(coin) or {}
    other = _without_my_bid(coin, b.get("hbids") or [])
    return bool(other) and other[0][0] >= cur


def _amb_locked(o):
    return max(D(o["qty"]) - D(o["filled"]), D(0)) * D(o["price"])


def amb_locked_total():
    return sum((_amb_locked(o) for o in _amb_orders().values()), D(0))


async def _amb_account(coin, o, filled, cash):
    """Новые исполнения заявки — в отложенные монеты (их выведет и продаст обычная сделка)."""
    dq, dc = filled - D(o["filled"]), cash - D(o["cash"])
    if dq <= 0:
        return
    o["filled"], o["cash"] = str(filled), str(cash)
    o["last_fill"] = _hot["spent"] = time.time()
    if o.get("kind") == "live":
        arb.setdefault("amb_active", {})[coin] = time.time()  # по живой монете идут исполнения — ей деньги первой
    c = arb.setdefault("carry", {}).setdefault(coin, {"qty": "0", "cost": "0"})
    gb = (_books.get(coin) or {}).get("gbids")
    if gb and dc > 0:
        c["ratio"] = _mix(c.get("ratio"), D(c["cost"]), str(gb[0][0] * dq / dc), dc)
    if coin in arb["coins"]:
        p_ = float(coin_pct(arb["coins"][coin]))
        c["pct"] = p_ if c.get("pct") is None else min(c["pct"], p_)
    c["qty"], c["cost"], c["t"] = str(D(c["qty"]) + dq), str(D(c["cost"]) + dc), time.time()
    spread = float((gb[0][0] * dq / dc - 1) * 100) if gb and dc > 0 else None
    _dl_add("fill", lambda: {"c": coin, "ev": "amb_fill", "kind": o["kind"], "q": float(dq), "usd": float(dc),
                             "price": float(dc / dq), "spread": spread})
    # Мелочь учитываем молча: сообщение — когда её набралось на 1$ прибыли (или убытка).
    mq, mc = D(o.get("quiet_q") or 0) + dq, D(o.get("quiet_c") or 0) + dc
    if mc < 1 or (gb and abs(gb[0][0] * mq - mc) < NOTE_MIN_USD):
        o["quiet_q"], o["quiet_c"] = str(mq), str(mc)
    else:
        o.pop("quiet_q", None)
        o.pop("quiet_c", None)
        planned = o.get("spread")
        now_ = float((gb[0][0] * mq / mc - 1) * 100) if gb else None
        await notify(f"🎣 <b>{coin}</b>: заявка купила на HTX {fmt(mq)} шт. на {fmt(mc)}$ (ср. {fmt(mc / mq)}"
                     + (f", до Gate сейчас {now_:+.2f}%" if now_ is not None else "")
                     + (f", при постановке было {planned:+.2f}%" if planned is not None and now_ is not None
                        and now_ < planned - 0.3 else "") + ").")
    if gb and time.time() - (_books.get(coin) or {}).get("t", 0) <= AMB_BOOK_FRESH:  # иначе решит синхронизация
        ok, why = await _amb_wd_now(coin, c, gb)
        if ok:
            o["fast_wd"] = True  # комиссия вывода мала против прибыли — выводим сразу, не дожидаясь конца заявки
        elif why and abs(gb[0][0] * D(c["qty"]) - D(c["cost"])) >= NOTE_MIN_USD:
            res = await _amb_res(coin, arb["coins"].get(coin) or {}) or {}
            closed = res.get("htx_withdraw_ok") is False or res.get("gate_deposit_ok") is False
            more, kb = await _carry_offer(coin, D(c["qty"]), D(c["cost"]), gb, None if closed else res.get("htx_fee"), res.get("gas_usd"))
            await note_once(f"ambhold:{coin}", f"⏸ <b>{coin}</b>: купленное заявкой пока не вывожу — {why}. "
                                               f"Коплю на HTX: выведу, как только накопится на выгодный вывод.{more}",
                            every=3600, kb=kb)


AMB_TRADE_FEE = D("0.002")  # торговая комиссия: HTX берёт с покупки монетами, Gate — с продажи (по 0.2%)


async def _amb_wd_now(coin, c, gbids):
    """Выводить ли купленное заявками (c — отложенные: qty, cost) сразу: вывод возможен (открыт, не меньше
    минимума HTX) и комиссия вывода не больше amb_wd_share % ЧИСТОЙ прибыли — продажа по стакану Gate
    (не только по лучшему покупателю) за вычетом торговых комиссий. (да/нет, почему нет — для сообщения)."""
    res = await _amb_res(coin, arb["coins"].get(coin) or {})
    if not res:
        try:
            res = await resolve_coin(coin, arb["coins"].get(coin) or {})
        except Exception as e:
            return False, f"сеть вывода не проверилась ({_err(e)[:80]})"
    fee = res.get("htx_fee")
    if fee is None:
        return False, "HTX не отдал комиссию вывода"
    if res.get("htx_withdraw_ok") is False or res.get("gate_deposit_ok") is False:
        return False, "вывод HTX или депозит Gate в этой сети сейчас закрыт"
    fee, qty, cost = D(fee), D(c["qty"]), D(c["cost"])
    net_q = qty * (1 - AMB_TRADE_FEE) - fee
    if net_q < D(res.get("htx_min_withdraw") or 0) or cost < 1:
        return False, ""  # меньше минимума вывода — копим молча, как раньше
    left, proceeds = net_q, D(0)
    for p, q in gbids:
        take = min(left, D(q))
        proceeds += take * D(p)
        left -= take
        if left <= 0:
            break
    if proceeds < D(res.get("sell_min") or 0) * SELL_MIN_X:
        return False, ""  # на бирже продажи такую мелочь продать не дадут — копим
    gas = D(res.get("gas_usd") or 0)
    profit = proceeds * (1 - AMB_TRADE_FEE) - cost - gas
    if profit <= 0:
        return False, ""  # по нынешнему стакану Gate прибыли нет — ждём
    fee_usd = fee * D(gbids[0][0]) + gas
    share = wd_share((arb["coins"].get(coin) or {}).get("net"))
    pct = c["pct"] if c.get("pct") is not None else (arb["coins"].get(coin) or {}).get("pct") or 10 ** 6
    keeps_pct = left <= 0 and (proceeds - gas - cost) / cost * 100 >= D(str(pct))  # процент монеты после комиссий
    if fee_usd > profit * share / 100 and not keeps_pct:
        return False, (f"комиссии вывода и сети ~{fmt(fee_usd)}$ больше {fmt(share)}% прибыли (~{fmt(profit)}$ "
                       f"после торговых комиссий)")
    return True, ""


def _amb_closed(coin, o):
    """Заявка закрыта на HTX: убираем из учёта; купленное по ней — выводить при первой возможности."""
    if _amb_orders().get(coin) is o:  # пока закрывали эту, могла встать новая — её не трогаем
        _amb_orders().pop(coin)
    if D(o["filled"]) > 0:
        _carry_tried[coin] = 0


# ---------- сторож заявок: цена Gate вживую ----------
#
# Проход движка — раз в ~5 сек., а пока идёт сверка с рынком (до 20+ сек.), стоящие заявки он не видит: MLK рухнула
# быстрее, и в заявку успели продать. Сторож отдельно от прохода получает лучшего покупателя Gate по WebSocket
# (доли секунды) и снимает заявку сразу, как только её цена перестаёт давать процент монеты.

GATE_WS = "wss://api.gateio.ws/ws/v4/"
GUARD_POLL_SEC = 2      # по монете, которой в потоке ещё не было (или продаём на Bybit), цену спрашиваем сами
_live_bid = {}          # монета → (когда, лучший покупатель, из потока ли)


def _live_too_dear(coin, price):
    """По живой цене Gate покупка по price уже не даёт процент монеты (False — даёт или живой цены нет)."""
    hit, cfg = _live_bid.get(coin), arb["coins"].get(coin)
    if not hit or not cfg or (not hit[2] and time.time() - hit[0] > GUARD_POLL_SEC * 2):
        return False
    return D(price) * (1 + coin_pct(cfg, coin) / 100) > hit[1] * _ref_ratio(cfg)


async def _guard_cancel(coin, o):
    try:
        await _amb_cancel(coin, "сторож: Gate подешевел или был рывок")
        await save()
    except Exception as e:
        print(f"[amb] сторож {coin}: не снял заявку: {_err(e)[:120]}", flush=True)
    finally:
        o.pop("guarding", None)


def _guard_check(coin):
    """Снять заявку по монете, если живая цена Gate уже не даёт процент."""
    o = _amb_orders().get(coin)
    if not o or o.get("pending") or o.get("guarding") or not _live_too_dear(coin, o["price"]):
        return
    if time.time() - (o.get("cancel_at") or 0) < 3:
        return  # уже снимается
    o["guarding"] = True
    spawn(_guard_cancel(coin, o))


async def _guard_stream():
    """Поток лучших цен Gate по монетам списка. Обрыв — переподключение; старые цены при этом забываем."""
    while True:
        try:
            want = {c for c in arb["coins"] if venue_of(c) == "gate"}
            if not want or not arb["enabled"]:
                await asyncio.sleep(5)
                continue
            async with http().ws_connect(GATE_WS, heartbeat=15, timeout=10) as ws:
                await ws.send_json({"time": int(time.time()), "channel": "spot.book_ticker", "event": "subscribe",
                                    "payload": sorted(gsym(c) for c in want)})
                while {c for c in arb["coins"] if venue_of(c) == "gate"} == want and arb["enabled"]:
                    try:
                        m = await ws.receive(timeout=20)
                    except asyncio.TimeoutError:
                        continue  # по этим монетам тихо; живость соединения проверяет heartbeat
                    if m.type != aiohttp.WSMsgType.TEXT:
                        break
                    r = json.loads(m.data)
                    if r.get("event") == "update" and (r.get("result") or {}).get("b"):
                        coin = r["result"]["s"].rsplit("_", 1)[0]
                        _live_bid[coin] = (time.time(), D(r["result"]["b"]), True)
                        _guard_check(coin)
                        fast_tick(coin)
        except Exception as e:
            print(f"[amb] поток цен Gate: {_err(e)[:120]}", flush=True)
        for c in [c for c, v in _live_bid.items() if v[2]]:
            _live_bid.pop(c)
        await asyncio.sleep(2)


async def _guard_poll():
    """Подстраховка: заявки по монетам без цены в потоке — опрос; и повторная проверка всех стоящих."""
    async def ask(coin):
        try:
            _live_bid[coin] = (time.time(), await _venue_bid(coin), False)
        except Exception:
            pass  # нет связи — спросим через GUARD_POLL_SEC
    while True:
        await asyncio.sleep(0.5)
        try:
            now = time.time()
            old = [c for c in _amb_orders() if not (_live_bid.get(c) or (0, 0, False))[2]
                   and now - (_live_bid.get(c) or (0,))[0] >= GUARD_POLL_SEC]
            if old:
                await asyncio.gather(*[ask(c) for c in old])
            for c in list(_amb_orders()):
                _guard_check(c)
        except Exception as e:
            print(f"[amb] сторож: {_err(e)[:120]}", flush=True)


async def amb_guard_loop():
    await asyncio.gather(_guard_stream(), _guard_poll(), _htx_stream(), _hot_loop())


# ================= БЫСТРЫЙ ПУТЬ: HTX сама присылает лучшую цену продавца =================
#
# Проход движка смотрит каждую монету раз в несколько секунд, а дешёвого продавца чужие боты забирают за секунду-две.
# Здесь HTX сразу присылает каждое изменение лучшей цены по всем монетам списка. Появился продавец с нужным процентом —
# монету проверяем и покупаем, не дожидаясь прохода. Правила те же: рывки, процент, комиссия вывода, объём Gate.
# Медленные проверки (сети, адрес, контракт, газ, рынок) у частых монет сделаны заранее и годятся, как у заявок, 10 минут
# и пока Gate не подорожал на 1%; у остальных монет проверяем всё сразу после сигнала. Проход движка остаётся подстраховкой.

HTX_WS = "wss://api.huobi.pro/ws"
HOT_MAX = 10            # столько самых частых монет держим проверенными заранее
HOT_DAYS = 14
FAST_MAX = 4            # одновременно проверяем не больше монет
PRE_FRESH = 3           # сек.: прочитанное быстрым путём годится первому шагу покупки
HOT_EVERY = 4           # как часто обновляем заранее всё, что нужно для покупки частых монет
HOT_TTL = 15            # сек.: старше — перед покупкой спрашиваем заново
_hot = {"bids": {}, "usdt": (0, D(0)), "gate": (0, {}), "spent": 0}  # монета → (когда, покупатели Gate); деньги HTX вместе с заявками; остатки Gate
_htx_top = {}           # монета → (лучшая цена продавца, сколько) из потока
_htx_asks = {}          # частая монета → 5 лучших продавцов из потока
_fast = {"busy": {}, "last": {}, "said": {}}
_pre = {}               # id сделки → (когда, стаканы, свободно USDT)
_wake = {}              # монета → событие: сделке пора сделать шаг, не досыпая
_seen_at = {}           # монета → когда появился продавец (для журнала)


async def _deal_nap(coin, sec):
    ev = _wake.setdefault(coin, asyncio.Event())
    try:
        await asyncio.wait_for(ev.wait(), sec)
    except asyncio.TimeoutError:
        pass
    ev.clear()


def _wake_deal(coin):
    if coin in _wake:
        _wake[coin].set()


def _fast_can(coin):
    """Монету сейчас вообще можно покупать (то же, что смотрит проход движка)."""
    cfg = arb["coins"].get(coin)
    if not cfg or not cfg.get("htx_symbol") or not arb.get("fast", True) or not arb["enabled"] or arb["dry_run"] or halted() \
            or not store["loaded"] or _stopping["on"]:
        return None
    if coin_paused(coin) or _in_rescue(coin, cfg) or _gone.get(coin, 0) > time.time() or coin_expired(cfg):
        return None
    d = deals.get(coin)
    return None if d and (is_bx(d) or not (d.get("buying") or deal_smooth(d))) else cfg


def fast_tick(coin):
    """Изменилась лучшая цена на HTX или на Gate: есть ли продавец с нужным процентом. Без запросов — вызывается очень часто."""
    top = _htx_top.get(coin)
    if not top:
        return
    now, live, book = time.time(), _live_bid.get(coin), _books.get(coin)
    if live and live[2]:
        bid = live[1]
    elif book and now - book["t"] <= 30 and book["gbids"]:
        bid = book["gbids"][0][0]
    else:
        return
    if top[0] >= bid:
        return  # чаще всего — сразу мимо
    cfg = _fast_can(coin)
    if not cfg or top[0] * (1 + coin_pct(cfg, coin) / 100) > bid * _ref_ratio(cfg):
        return
    d, last = deals.get(coin), _fast["last"].get(coin)
    if coin in _fast["busy"] or (last and now - last[0] < (1 if top[0] < last[1][0] or top[1] >= last[1][1] * 2 else 5)):
        return  # такого продавца только что проверили; дальше за ним смотрит проход движка
    if d and d.get("buying"):
        _fast["last"][coin] = (now, top)
        _wake_deal(coin)
        return
    if any(x.get("buying") and not is_bx(x) for x in deals.values()) or len(_fast["busy"]) >= FAST_MAX:
        return  # деньги заняты другой покупкой: перебивать ли её, решает проход движка
    _fast["last"][coin] = (now, top)
    _fast["busy"][coin] = spawn(_fast_try(coin, cfg, top, now))


async def _fast_try(coin, cfg, top, seen):
    how, done, d = "все проверки", None, deals.get(coin)
    _seen_at[coin] = seen
    try:
        hit = _amb_elig.get(coin) if not _forced(cfg) and not cfg.get("probe") else None
        res = hit[2] if hit and hit[1] and hit[2] else None
        if res:
            how, done = "проверена заранее", await _quick_start(coin, cfg, res)
        if done is None:
            how = "все проверки"
            opp = await (_check_in(d.get("venue") or "gate", coin, cfg) if d else check_opportunity(coin, cfg))
            done = bool(opp) and _fast_can(coin) is not None and await (buy_more if coin in deals else try_start)(coin, cfg, opp)
    except Exception as e:
        done, how = False, f"{how}: {_err(e)[:100]}"  # проход движка попробует сам и сообщит, если надо
    finally:
        _fast["busy"].pop(coin, None)
        if not done:
            _seen_at.pop(coin, None)
        if done or time.time() - _fast["said"].get(coin, 0) > 300:
            _fast["said"][coin] = time.time()
            why = "" if done else " · " + str((why_not.get(coin) or (0, "продавца уже нет или после комиссий невыгодно"))[1])[:150]
            print(f"[быстро] {coin}: продавец {fmt(top[0])} × {fmt(top[1])}, решил за {time.time() - seen:.2f} с ({how}): "
                  f"{'покупаю' if done else 'не беру'}{why}", flush=True)


async def _quick_worth(coin, cfg, opp, res, free=None):
    """Проверки, которые зависят от текущих цен и денег: объём продавцов, комиссия вывода. Остальные недавно пройдены."""
    if free is None:
        free = (await htx_balance("usdt"))[0]
    _bank_cache.update(v=(free + amb_locked_total()) * D("0.995"), t=time.time())
    if not _elig_hit(coin, cfg, opp["gate_bid"]) or not await _sellers_enough(coin, cfg, opp, res):
        return False
    carry = arb.get("carry", {}).get(coin)
    have = _bank_cache["v"] + (D(carry["cost"]) if carry else 0)
    extra = fee_extra_pct(full_fee(res["htx_fee"], res.get("gas_usd"), opp["gate_bid"]), opp["gate_bid"], have) if have >= 5 else 0
    return have >= 5 and D(str(opp["spread"])) >= coin_pct(cfg, coin) + extra


@by_coin
async def _quick_start(coin, cfg, res):
    """Покупка монеты, проверенной заранее. None — так нельзя, нужны все проверки; иначе началась ли покупка."""
    d = deals.get(coin)
    if (d.get("venue") or "gate") != VENUE.get() if d else VENUE.get() != "gate" and not by_ready(coin, VENUE.get()):
        return None
    ready = _hot_ready(coin)
    if ready:
        live, free, base = ready
        opp = await check_opportunity(coin, cfg, live)
        if opp and _elig_hit(coin, cfg, opp["gate_bid"]) and _fast_can(coin) is not None:
            pre = (time.time(), {"gbids": live[0], "hbids": [], "hasks": live[1]}, free)
            if d:
                return await buy_more(coin, cfg, opp, known=res, pre=pre)
            if await _quick_worth(coin, cfg, opp, res, free):
                return await _open_deal(coin, cfg, res, False, pre=pre + (base,))
            return False
    opp, base, bal, _ = await asyncio.gather(check_opportunity(coin, cfg), gate_free(coin), htx_balance("usdt"),
                                             htx_my_asks(hsym(coin, cfg)), return_exceptions=True)
    if any(isinstance(x, BaseException) for x in (opp, base, bal)):
        return None
    if not opp:
        return False
    if not _elig_hit(coin, cfg, opp["gate_bid"]):
        return None  # Gate подорожал или проверка устарела
    if _fast_can(coin) is None:
        return False
    if d:
        return await buy_more(coin, cfg, opp, known=res)
    if not await _quick_worth(coin, cfg, opp, res, bal[0]):
        return False
    return await _open_deal(coin, cfg, res, False, pre=(time.time(), _books[coin], bal[0], base))


def _hot_ready(coin):
    """Всё для покупки частой монеты уже известно: ((покупатели Gate, продавцы HTX), свободно USDT, остаток монеты на Gate) или None."""
    now, live, asks, bids = time.time(), _live_bid.get(coin), _htx_asks.get(coin), _hot["bids"].get(coin)
    if VENUE.get() != "gate" or not asks or not live or not live[2] or not bids or now - bids[0] > HOT_TTL \
            or now - _hot["usdt"][0] > HOT_TTL or _hot["usdt"][0] <= _hot["spent"] or now - _hot["gate"][0] > HOT_TTL:
        return None
    gbids = [(p, q) for p, q in bids[1] if p <= live[1]]  # Gate подешевел — кто стоял выше, того уже нет
    free = _hot["usdt"][1] - amb_locked_total()
    return ((gbids, asks), free, _hot["gate"][1].get(coin.upper(), D(0))) if gbids and free >= 20 else None


async def _hot_refresh(hot):
    """Обновить разом: покупателей Gate, свечи, свои ордера, деньги HTX и остатки Gate."""
    async def coin_data(c):
        cfg = arb["coins"][c]
        with in_venue("gate"):
            (bids, _), *_ = await asyncio.gather(gate_depth(gsym(c)), htx_my_asks(hsym(c, cfg), HOT_TTL / 2),
                                                 asyncio.sleep(0) if _spike_ok(cfg) else spike_refresh(c, HOT_EVERY * 2))
        _hot["bids"][c] = (time.time(), bids)

    async def usdt():
        t, locked = time.time(), amb_locked_total()
        free = (await htx_balance("usdt"))[0]
        _hot["usdt"] = (t, free + min(locked, amb_locked_total()))

    async def gate():
        t = time.time()
        _hot["gate"] = (t, {k: free for k, (free, _) in (await _gate_balances()).items()})
    await asyncio.gather(usdt(), gate(), *[coin_data(c) for c in hot if venue_of(c) == "gate"], return_exceptions=True)


def hot_coins(now=None):
    """Монеты списка, с которыми за две недели было больше всего сделок от 20$."""
    now, n = now or time.time(), {}
    for h in arb.get("history") or []:
        if now - h["t"] <= HOT_DAYS * 86400 and D(h["cost"]) >= 20 and h["coin"] in arb["coins"]:
            n[h["coin"]] = n.get(h["coin"], 0) + 1
    return sorted(n, key=lambda c: -n[c])[:HOT_MAX]


async def _hot_loop():
    """Держит частые монеты проверенными заранее: сети, адрес, контракт, газ, рынок — раз в 10 мин., свечи — постоянно."""
    _quiet_checks.set(True)  # контекст у этой задачи свой: сообщений о проверках впрок в чат нет
    while True:
        await asyncio.sleep(HOT_EVERY)
        try:
            hot = [c for c in hot_coins() if _fast_can(c) and not (deals.get(c) or {}).get("buying")]
            if hot:
                await asyncio.wait_for(_hot_refresh(hot), 10)
            for c in hot:
                cfg, b = arb["coins"][c], _books.get(c)
                if not b or not b["gbids"] or time.time() - b["t"] > 30 or _forced(cfg) or cfg.get("probe"):
                    continue
                bid = b["gbids"][0][0]
                if coin_pct(cfg, c) >= SPIKE_NO or _elig_hit(c, cfg, bid):
                    continue
                pct = coin_pct(cfg, c) + D("0.5")
                await _amb_eligible(c, cfg, {"gate_bid": bid, "price": bid * _ref_ratio(cfg) / (1 + pct / 100), "pct": coin_pct(cfg, c),
                                             "spread": pct}, b["gbids"])
                hit = _amb_elig.get(c)
                if hit and hit[1] and hit[2] and _is_evm_net(cfg["net"]):
                    try:
                        await wallet_decimals(cfg["net"], hit[2].get("token"))
                    except Exception:
                        pass  # спросит сама сделка
        except Exception as e:
            print(f"[быстро] подготовка монет: {_err(e)[:120]}", flush=True)


async def _htx_stream():
    """Поток лучших цен HTX по монетам списка. Обрыв — переподключение, старые цены при этом забываем."""
    said = 0
    while True:
        subs = {}  # канал → монета
        try:
            if not arb["enabled"] or not arb.get("fast", True) or not store["loaded"]:
                await asyncio.sleep(5)
                continue
            async with http().ws_connect(HTX_WS, timeout=10) as ws:
                checked, heard = 0.0, time.time()
                while arb["enabled"] and arb.get("fast", True):
                    if time.time() - checked > 2:
                        checked = time.time()
                        hot = set(hot_coins())
                        want = {f"market.{hsym(c, cfg).lower()}.{'mbp.refresh.5' if c in hot else 'bbo'}": c
                                for c, cfg in arb["coins"].items() if cfg.get("htx_symbol")}
                        for ch in [x for x in subs if want.get(x) != subs[x]]:
                            _htx_asks.pop(subs[ch], None)
                            _htx_top.pop(subs.pop(ch), None)
                            if ch not in want:
                                await ws.send_json({"unsub": ch, "id": ch})
                        for ch in [x for x in want if x not in subs]:
                            subs[ch] = want[ch]
                            await ws.send_json({"sub": ch, "id": ch})
                        if time.time() - said > 6 * 3600:
                            said = time.time()
                            print(f"[быстро] слежу за ценами HTX: {len(subs)} монет; заранее проверяю: {', '.join(hot_coins()) or '—'}", flush=True)
                    try:
                        m = await ws.receive(timeout=2)
                    except asyncio.TimeoutError:
                        if time.time() - heard > 20:
                            break  # HTX шлёт ping каждые 5 сек.: молчит — соединение мертво
                        continue
                    if m.type != aiohttp.WSMsgType.BINARY:
                        break
                    heard, r = time.time(), json.loads(gzip.decompress(m.data))
                    if "ping" in r:
                        await ws.send_json({"pong": r["ping"]})
                        continue
                    coin, t = subs.get(r.get("ch")), r.get("tick") or {}
                    if coin and t.get("asks"):
                        asks = _htx_asks[coin] = [(D(str(p)), D(str(q))) for p, q in t["asks"]]
                        _htx_top[coin] = (asks[0][0], sum(q for _, q in asks))
                        fast_tick(coin)
                    elif coin and t.get("ask"):
                        _htx_top[coin] = (D(str(t["ask"])), D(str(t.get("askSize") or 0)))
                        fast_tick(coin)
        except Exception as e:
            print(f"[быстро] поток цен HTX: {_err(e)[:120]}", flush=True)
        _htx_top.clear()
        _htx_asks.clear()
        await asyncio.sleep(2)


async def _amb_cancel(coin, why=""):
    """Снимает заявку. Возвращает освобождённые $, только если HTX подтвердила закрытие; иначе заявка
    остаётся в учёте (cancel_at) — её исполнения посчитаются, снятие повторится."""
    o = _amb_orders().get(coin)
    if not o:
        return D(0)
    if o.get("pending"):
        await _amb_resolve_pending(coin, o)
        o = _amb_orders().get(coin)
        if not o or o.get("pending"):
            return D(0)
    o["cancel_at"] = time.time()
    o["cancel_why"] = why[:80]
    await htx_cancel(o["id"])
    try:
        st = await htx_wait_final(o["id"], timeout=6)
    except Exception as e:
        print(f"[amb] {coin}: итог снятой заявки не узнал: {_err(e)}", flush=True)
        return D(0)
    await _amb_account(coin, o, st["filled"], st["cash"])
    if st["state"] not in ("filled", "canceled", "partial-canceled"):
        return D(0)  # HTX ещё не закрыла — следим дальше, снятие повторит синхронизация
    freed = _amb_locked(o)
    _amb_closed(coin, o)
    _dl_add("fill", lambda: {"c": coin, "ev": "amb_cancel", "kind": o["kind"], "why": why[:80]})
    return freed


async def _amb_resolve_pending(coin, o):
    """Ответ HTX на постановку не дошёл: ищем заявку по нашему client-order-id."""
    for cid in [o["cid"]] + ([o["cid2"]] if o.get("cid2") else []):
        try:
            r = await htx_req("GET", "/v1/order/orders/getClientOrder", {"clientOrderId": cid})
        except Exception as e:
            if _is_net_error(e) or not isinstance(e, ExchangeError):
                return  # HTX не ответила — ничего не знаем, ждём дальше
            r = None
        if r and r.get("id"):
            o["id"], o["pending"] = str(r["id"]), False
            if r.get("price"):
                o["price"] = str(D(str(r["price"])))
            return
    if time.time() - o["placed"] > AMB_PENDING_SEC:
        if _amb_orders().get(coin) is o:
            _amb_orders().pop(coin)  # HTX её так и не показала — значит, не поставилась


async def amb_release(need, keep=None):
    """Освобождает деньги из заявок, пока не наберётся need $: сначала маленькие, потом живые
    с меньшим спредом. Считаются только подтверждённо закрытые. Возвращает, сколько освободили."""
    orders = _amb_orders()
    order = sorted((c for c in orders if c != keep),
                   key=lambda c: (orders[c]["kind"] == "live", orders[c].get("spread", 0)))
    freed = D(0)
    for c in order:
        if freed >= need:
            break
        freed += await _amb_cancel(c, "деньги нужны живой сделке")
    if freed > 0:
        await save()
    return freed


async def _amb_sync():
    """Исполнения заявок: один запрос открытых ордеров на все пары, ушедшие — по одному."""
    orders = _amb_orders()
    if not orders or time.time() - _amb_state["sync"] < AMB_SYNC_SEC:
        return
    _amb_state["sync"] = time.time()
    for coin, o in list(orders.items()):
        if o.get("pending"):
            await _amb_resolve_pending(coin, o)
    open_rows, by_hand = None, []
    try:
        rows = await htx_req("GET", "/v1/order/openOrders", {
            "account-id": str(await htx_account_id()), "side": "buy", "size": 500}) or []
        open_rows = {str(r.get("id")): r for r in rows}
    except ExchangeError:
        open_rows = None
    for coin, o in list(orders.items()):
        if o.get("pending"):
            continue
        if open_rows is not None and o["id"] in open_rows:
            r = open_rows[o["id"]]
            filled = D(str(r.get("filled-amount", r.get("field-amount")) or 0))
            cash = D(str(r.get("filled-cash-amount", r.get("field-cash-amount")) or 0))
            final = False
        else:
            try:
                st = await htx_order(o["id"])
            except Exception as e:
                if not isinstance(e, ExchangeError) or _is_net_error(e):
                    continue  # нет связи — эту заявку проверим в следующий раз, остальные — сейчас
                if open_rows is not None and time.time() - o.get("placed", 0) > 60:
                    # Среди открытых её нет, а HTX её не знает (отменённые без исполнений HTX со временем
                    # забывает) — заявка закрыта; исполнения, что успели учесть, уже в отложенных.
                    print(f"[amb] {coin}: HTX не знает заявку {o['id']} ({_err(e)}) — считаю закрытой", flush=True)
                    _amb_closed(coin, o)
                continue
            filled, cash = st["filled"], st["cash"]
            final = st["state"] in ("filled", "canceled", "partial-canceled")
        await _amb_account(coin, o, filled, cash)
        if final:
            if st["state"] != "filled" and not o.get("cancel_at"):
                by_hand.append(coin)  # закрыта не исполнением и не нами
            _amb_closed(coin, o)
        elif o.get("cancel_at") and time.time() - o["cancel_at"] > 10:
            await _amb_cancel(coin, o.get("cancel_why") or "повтор снятия")  # прошлое снятие не подтвердилось
        elif o.get("fast_wd"):
            await _amb_cancel(coin, "комиссия вывода мала против прибыли — вывожу купленное сразу")
        elif D(o["filled"]) > 0 and coin in arb.get("carry", {}) and (_books.get(coin) or {}).get("gbids") \
                and time.time() - _books[coin]["t"] <= AMB_BOOK_FRESH \
                and (await _amb_wd_now(coin, arb["carry"][coin], _books[coin]["gbids"]))[0]:
            # купленное раньше (до этой версии / цена Gate выросла) — тоже сразу
            await _amb_cancel(coin, "комиссия вывода мала против прибыли — вывожу купленное сразу")
    if by_hand:
        await _hand_stop(by_hand)
    await save()


async def _hand_stop(coins):
    """Заявку на покупку сняли руками на HTX — деньги нужны самому: покупки выключаем до /arb on. Продажи идут дальше."""
    if not arb["enabled"]:
        return
    arb["enabled"] = False
    for d in deals.values():
        if d.get("buying"):
            d["stop_req"] = True  # купленное доведём, докупать не будем
    print(f"[amb] заявки сняты вручную ({', '.join(coins)}) — покупки выключены до /arb on", flush=True)
    await notify(f"✋ Заявка на покупку снята вручную: {', '.join(f'<b>{c}</b>' for c in coins)}. Больше ничего не покупаю, пока не включишь: "
                 f"/arb_on\nНакопленные монеты продаю дальше.", kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                     text="▶️ Снова покупать", callback_data="p:mode:on")]]))


async def _amb_place(coin, pl):
    """Ставит заявку. Сначала запись с нашим client-order-id — ответ HTX может не дойти."""
    if _live_too_dear(coin, pl["price"]):
        return False  # пока решали, Gate уже подешевел — по старому стакану не ставим
    cfg_ = arb["coins"].get(coin)
    if cfg_ and await spike_floor(coin, cfg_, D(pl["pct"])) > D(pl["pct"]):
        return False  # пока решали, на Gate случился рывок — цену посчитаем заново
    cid = "amb" + uuid.uuid4().hex[:20]
    now = time.time()
    orders = _amb_orders()
    orders[coin] = {"id": None, "cid": cid, "pending": True, "price": str(pl["price"]), "qty": str(pl["qty"]),
                    "filled": "0", "cash": "0", "kind": pl["kind"], "spread": pl["spread"], "placed": now,
                    "hpair": pl["hpair"]}
    await save()
    sent = {}
    try:
        oid = await htx_place(pl["hpair"], "buy-limit", pl["qty"], pl["price"], client_id=cid, out=sent)
    except Exception as e:
        o = orders.get(coin)
        mine = o is not None and o.get("cid") == cid
        if mine and sent.get("cid") and sent["cid"] != cid:
            o["cid2"] = sent["cid"]  # был повтор по потолку HTX — ищем и по второму id
        if isinstance(e, ExchangeError) and not _is_net_error(e):
            if mine:
                orders.pop(coin, None)  # биржа явно отказала — заявки нет
            _amb_elig.pop(coin, None)
            print(f"[amb] {coin}: заявку не поставил: {_err(e)}", flush=True)
            if _forced(arb["coins"].get(coin)):
                await note_once(f"forceerr:{coin}", f"⚠️ <b>{coin}</b> ⚡: HTX не принял заявку на покупку — "
                                                    f"<code>{html.escape(_err(e))}</code>", every=600)
            return False
        # Обрыв/таймаут/5xx: заявка могла встать — запись остаётся «pending», синхронизация найдёт её по cid.
        print(f"[amb] {coin}: ответ на постановку заявки не пришёл ({_err(e)}) — проверю по client-order-id", flush=True)
        return None
    o = orders.get(coin)
    if o is None or o.get("cid") != cid:
        # Пока ждали ответ, запись сняли/заменили (деньги понадобились сделке) — ордер на бирже есть: снимаем.
        print(f"[amb] {coin}: заявку {oid} убрали из учёта во время постановки — снимаю", flush=True)
        await htx_cancel(oid)
        return False
    o["id"], o["pending"] = str(oid), False
    if sent.get("price") is not None:
        o["price"] = str(sent["price"])  # HTX могла прижать цену к своему потолку
    if _forced(arb["coins"].get(coin)):
        await note_once(f"forceok:{coin}", f"⚡ <b>{coin}</b>: заявка на покупку на HTX — {fmt(D(o['qty']))} шт. по "
                                           f"{fmt(D(o['price']))} (~{fmt(D(o['qty']) * D(o['price']))}$), первой в "
                                           f"покупателях. Купленное выведу и продам на Gate.", every=600)
    _dl_add("fill", lambda: {"c": coin, "ev": "amb_place", "kind": pl["kind"], "price": float(D(o["price"])),
                             "usd": float(pl["usd"]), "spread": pl["spread"], "gap": pl["gap"]})
    return True


async def ambush_pass():
    """Раз за проход движка: учесть исполнения, решить, где стоять, переставить/снять/поставить."""
    orders = _amb_orders()
    forced = {c for c, cfg in arb["coins"].items() if _forced(cfg)}  # ⚡ — заявки и при выключенных заявках
    amb_on = bool(arb.get("ambush_on"))
    on = arb["enabled"] and (amb_on or forced) and not arb["dry_run"] and store["loaded"]
    if not _amb_state["boot"] and store["loaded"]:
        # После перезапуска заявки могли простоять без присмотра — снимаем и ставим заново по свежим ценам.
        _amb_state["boot"] = True
        for c in list(orders):
            await _amb_cancel(c, "перезапуск бота")
        await save()
    if not on:
        if orders:
            for c in list(orders):
                await _amb_cancel(c, "заявки выключены")
            await save()
        return
    await _amb_sync()
    if not arb["enabled"]:  # заявку сняли руками — покупки только что выключены: снимаем и остальные
        for c in list(orders):
            await _amb_cancel(c, "покупки выключены")
        await save()
        return
    buying = any(d.get("buying") and not is_bx(d) for d in deals.values())  # идёт покупка в сделке — деньги её
    await spike_prefetch([(c, _books[c]["gbids"][0][0]) for c, cfg in list(arb["coins"].items())
                          if c not in deals and not coin_paused(c) and not _spike_ok(cfg) and (amb_on or c in forced)
                          and time.time() - (_books.get(c) or {"t": 0})["t"] <= AMB_BOOK_FRESH and _books[c]["gbids"]])
    now = time.time()
    plans, seen = [], set()
    for coin, cfg in list(arb["coins"].items()):
        b = _books.get(coin)
        if coin in deals or coin_paused(coin) or _gone.get(coin, 0) > now or _in_rescue(coin, cfg) \
                or coin_expired(cfg, now):
            continue
        if not b or now - b["t"] > AMB_BOOK_FRESH:
            continue  # стакан устарел — решать по нему нельзя; стоящую заявку из-за этого не трогаем
        if coin not in orders and _carry_tried.get(coin, 1) == 0 and coin in arb.get("carry", {}):
            continue  # купленное прошлой заявкой сначала выводим (иначе вывод не начнётся), потом новая заявка
        if not amb_on and coin not in forced:
            continue
        if not _spike_known(coin, cfg):
            continue  # свечей Gate ещё нет — был ли рывок, не знаем; стоящую заявку не трогаем, новую не ставим
        seen.add(coin)
        try:
            pl = await _amb_plan(coin, cfg, b)
        except Exception:
            continue
        if pl:
            plans.append((coin, cfg, pl))
    def pick(kind, n):
        # Стоящая заявка держит своё место, пока её условия выполняются: иначе монеты с почти равным спредом
        # каждую секунду менялись местами, и заявки снимались/ставились заново (жили ~3 с, в очереди не стояли).
        # Новые монеты занимают только свободные места.
        mine = sorted((x for x in plans if x[2]["kind"] == kind and x[0] in orders), key=lambda x: -x[2]["spread"])
        rest = sorted((x for x in plans if x[2]["kind"] == kind and x[0] not in orders), key=lambda x: -x[2]["spread"])
        return (mine + rest)[:n]
    chosen, new_checks = {}, 0
    first = [x for x in plans if x[0] in forced]  # ⚡ — вне лимитов и первыми
    plans = [x for x in plans if x[0] not in forced]
    for coin, cfg, pl in first + pick("live", int(arb.get("amb_live_max", 4))) + pick("small", int(arb.get("amb_small_max", 6))):
        if not _elig_hit(coin, cfg, pl["gate_bid"]):
            if new_checks >= AMB_NEW_CHECKS:
                if coin in orders and pl["price"] >= D(orders[coin]["price"]):
                    seen.discard(coin)  # проверим на следующем проходе — пока не трогаем (ниже — снимаем сразу)
                continue
            new_checks += 1
        if not await _amb_eligible(coin, cfg, pl, _books[coin]["gbids"]):
            continue
        if not pl["fee_known"]:  # цену считали без комиссии вывода (её узнали только сейчас) — пересчитываем
            pl = await _amb_plan(coin, cfg, _books[coin])
            if not pl:
                continue
        chosen[coin] = (cfg, pl)
    for coin in list(orders):
        # Снимаем то, что по свежему стакану больше не подходит, и всё по монетам в сделке / на паузе.
        if coin not in chosen and (coin in seen or coin in deals or coin not in arb["coins"]
                                   or coin_paused(coin) or _gone.get(coin, 0) > now
                                   or (not amb_on and coin not in forced)
                                   or _in_rescue(coin, arb["coins"][coin]) or coin_expired(arb["coins"][coin], now)):
            await _amb_cancel(coin, "условия заявки больше не выполняются")
    free = None
    for coin, (cfg, pl) in sorted(chosen.items(), key=lambda x: (x[0] not in forced, x[1][1]["kind"] != "live",
                                                                 -x[1][1]["spread"])):
        if time.time() - _books[coin]["t"] > AMB_BOOK_FRESH:
            continue  # пока шли проверки, стакан устарел
        o = orders.get(coin)
        active = coin in forced or (pl["kind"] == "live"
                                    and now - (arb.setdefault("amb_active", {}).get(coin) or 0) < AMB_ACTIVE_SEC)
        if o:
            if o.get("pending") or o.get("cancel_at"):
                continue
            cur = D(o["price"])
            if pl["price"] < cur:
                await _amb_cancel(coin, "Gate подешевел — переставляю ниже")  # процент по старой цене не держится
                if buying:
                    continue
            elif buying:
                continue
            elif pl["price"] > cur and now - o["placed"] >= AMB_REPRICE_SEC and _outbid(coin, cur):
                # Выше — только если нас перебили: пока мы первые среди покупателей, дороже платить незачем.
                await _amb_cancel(coin, "перебили — переставляю выше")
            elif active and _amb_locked(o) < pl["usd"] * D("0.8"):
                await _amb_cancel(coin, "по живой монете идут исполнения — ставлю на большую сумму")
            else:
                continue
            if coin in orders:
                continue  # снятие ещё не подтвердилось — поставим, когда закроется
        elif buying:
            continue
        if free is None:
            free = (await htx_balance("usdt"))[0] * D("0.995")
        need = pl["usd"]
        info = pl["info"]
        if free < need:
            if active:
                free += await amb_release(need - free, keep=coin)
            if free < need:
                if pl["kind"] != "live":
                    continue
                # Живой — ставим на сколько есть (Gate купит больше, но денег меньше).
                qty = round_down(free / pl["price"], info["step"])
                if qty <= 0 or qty < info["min_qty"] or qty * pl["price"] < info["min_value"]:
                    continue
                pl = dict(pl, qty=qty, usd=qty * pl["price"])
                need = pl["usd"]
        if await _amb_place(coin, pl) is not False:
            free -= need  # поставлена или, может быть, поставлена (ответ не дошёл) — деньги считаем занятыми
    await save()

ZERO_BUY_SEC = 600   # ордер по монете исполнился на 0 — столько она не перебивает чужую покупку
_zero_buy = {}       # монета → когда ордер «купить сразу» исполнился на 0


def should_preempt(buyer, opp, bank=D(10) ** 9, coin=None):
    """Отдать деньги другой монете: у неё есть продавцы по нужной цене и заработать на ней сейчас можно больше,
    чем покупатель заработал своей последней покупкой за минуту (дольше IDLE_SEC без продавцов он и так кончает).
    Монета, чей ордер недавно исполнился на 0, никого не перебивает."""
    if buyer.get("ioc") or opp["mode"] != "taker" or time.time() - _zero_buy.get(coin, 0) < ZERO_BUY_SEC:
        return False
    t, usd = buyer.get("last_gain") or (0, "0")
    return _profit_est(opp, bank) > (D(usd) if time.time() - t < 60 else D(0))


_mexc_xcheck = {}  # монета → (время, лучший bid, лучший ask) с MEXC; кэш на несколько секунд
_mexc_spread = {}  # монета → последний спред HTX ask → MEXC bid, %
FORCE_NOTE_MIN_PCT = D("0.9")  # по умолчанию для arb["force_note_min_pct"] (/arb_set forcemin)


async def mexc_cross_check(coin, gate_bid, htx_ask, pct):
    """Сверка с MEXC (публичный стакан, ключ не нужен): заданный процент монеты должен быть И до Gate,
    И до MEXC — т.е. HTX дешевле обеих бирж хотя бы на pct%. Где спред больше, не важно. Если до MEXC
    процента нет, задрана одна Gate: пока монеты дойдут, цена там обычно вернётся — не покупаем.
    (True, None) — покупать можно (или сверить не с чем); (False, пояснение) — не покупать."""
    hit = _mexc_xcheck.get(coin)
    if hit and time.time() - hit[0] < 5:
        mb, ma = hit[1], hit[2]
    else:
        try:
            data = await mexc_req("GET", "/api/v3/depth", {"symbol": f"{coin.upper()}USDT", "limit": 5}, signed=False)
            mb = D(data["bids"][0][0]) if data.get("bids") else None
            ma = D(data["asks"][0][0]) if data.get("asks") else None
        except Exception:
            return True, None  # пары на MEXC нет / MEXC не ответил — сверить не с чем
        _mexc_xcheck[coin] = (time.time(), mb, ma)
    if not mb or not ma:
        return True, None
    mid = (mb + ma) / 2
    gate_bid, htx_ask = D(str(gate_bid)), D(str(htx_ask))
    if (ma - mb) / mid > D("0.05") or not (D("0.67") < gate_bid / mid < D("1.5")):
        return True, None  # на MEXC пустой стакан или под тем же тикером другая монета — не показатель
    # Спред HTX→MEXC по тем же исполнимым ценам, что и HTX→Gate: покупка по ask HTX, продажа по bid.
    to_mexc = (mb - htx_ask) / htx_ask * 100
    _mexc_spread[coin] = to_mexc  # для кнопки «⚡ Всё равно отработать» под отказом
    if to_mexc < D(str(pct)):
        return False, (f"на HTX продают по {fmt(htx_ask)}, на MEXC покупают по {fmt(mb)}: спред HTX→MEXC "
                       f"{to_mexc:.2f}% меньше заданных {fmt(D(str(pct)))}% — дорого только на Gate, не покупаю")
    return True, None


def _sellers_tradable(asks, ref_bid, base_pct, gbids, cap, min_value, need_qty, have_q=D(0),
                      fee=None, carry_cost=D(0), bank=D(10) ** 9, accum=True, share=D(15), sell_min=D(0)):
    """Хватает ли продавцов HTX на настоящую покупку — РОВНО по правилам покупки в сделке (buy_step):
    цена с процентом монеты И запасом на комиссии (fee_reserve_pct: малое копим), не больше денег; не меньше
    минимальной суммы ордера HTX; до минимума вывода можно докопить (accum). fee — все комиссии. Общая проверка для
    старта сделки и для заявки: что сделка считает «мало продавцов», то заявка — «продавцов нет» и ставится.
    Иначе сделка стартует, минуту ничего не находит, тихо кончается и стартует снова (PRO, DKA)."""
    if cap is not None:
        asks = [(p_, q_) for p_, q_ in asks if p_ <= cap]  # выше потолка HTX купить не даст
    cap_pct, qty, cost = D(base_pct), D(0), D(0)
    limit = accum_limit(carry_cost + bank, asks, gbids, base_pct) if accum else D(0)
    for _ in range(5):
        maxp = ref_bid / (1 + cap_pct / 100)
        qty, cost, _ = plan_buy(asks, maxp, bank, gbids if arb.get("book_depth", True) else None, cap_pct)
        need_pct = D(base_pct) + (fee_reserve_pct(D(fee), gbids[0][0], carry_cost + cost, base_pct, limit, share)
                                  if fee and carry_cost + cost > 0 else D(0))
        if need_pct <= cap_pct + D("0.0001"):
            break
        cap_pct = need_pct
    else:
        qty, cost = D(0), D(0)
    enough = have_q + qty * D("0.997") >= need_qty or need_qty * gbids[0][0] <= limit  # до минимума вывода докопим
    if (have_q + qty * D("0.997") - D(fee or 0)) * gbids[0][0] < D(sell_min) * SELL_MIN_X:
        enough = False  # столько биржа продажи потом продать не даст
    if limit > 0 and accum_small(have_q + qty, carry_cost + cost, gbids[0][0], base_pct, fee, need_qty, share):
        enough = False  # вывод дорогой, а это крошки
    return (cost > 0 and cost >= min_value and enough), qty, cost


_opp_since = {}  # монета → с какого момента у неё непрерывно есть спред (для «держится N сек», как /ss у сигналов)


def _stable_enough(coin):
    """Спред держится не меньше /ss секунд — как у сигналов сканера (иначе — мелькнул и пропал, не пишем)."""
    need = ctx.signal_stable() if getattr(ctx, "signal_stable", None) else 0
    return need <= 0 or time.time() - _opp_since.get(coin, time.time()) >= need


async def _refusal_note(key, coin, opp, res, ref, text):
    """Отказ «дорого только на Gate» с реальным спредом к рынку (ref — цена MEXC / медиана): кнопка
    «⚡ Всё равно отработать» на этот спред за вычетом комиссии вывода. Реальный спред чистыми от forcemin —
    сообщение как обычный сигнал (пауза /cd), меньше — в чат не пишем, причина видна в /arb."""
    if not _stable_enough(coin):
        return  # спред держится меньше /ss секунд — такой сигнал сканер тоже не прислал бы
    kb, every = None, DAILY
    try:
        ask = D(str(opp["asks"][0][0]))
        if ref and ask > 0:
            real = (D(str(ref)) - ask) / ask * 100
            free = (await htx_balance("usdt"))[0] + amb_locked_total()
            carry = arb.get("carry", {}).get(coin)
            have = free * D("0.995") + (D(carry["cost"]) if carry else 0)
            net = real - fee_extra_pct(full_fee(res["htx_fee"], res.get("gas_usd"), opp["gate_bid"]), opp["gate_bid"], have)
            ratio = min(D(str(ref)) / D(str(opp["gate_bid"])), D(1))
            kb = _force_kb(coin, net, ratio)
            if net >= D(str(arb.get("force_note_min_pct", FORCE_NOTE_MIN_PCT))):
                every = ctx.signal_cooldown() if getattr(ctx, "signal_cooldown", None) else 600
            else:
                why_not[coin] = (time.time(), _html_to_text(text).split("\n")[0])
                return
    except Exception:
        kb = None
    await note_once(key, text, every=every, kb=kb)


async def _median_note(coin, opp, res, why):
    """Отказ по медиане рынка: пишем реальный спред HTX → медиана и даём кнопку."""
    hit = _market_ref.get(coin)
    ref = hit[1] if hit and time.time() - hit[0] < 120 else None
    ask = D(str(opp["asks"][0][0]))
    real = f"реальный спред к медиане рынка {((D(str(ref)) - ask) / ask * 100):.2f}% (медиана {fmt(D(str(ref)))}, " \
           f"на HTX продают по {fmt(ask)})" if ref else "медиану рынка не разобрал"
    await _refusal_note(f"median:{coin}", coin, opp, res, ref,
                        f"⚠️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но {real} — {html.escape(why)}.")


def _profit_est(opp, bank):
    """Сколько $ можно заработать на возможности сейчас: объём у продавцов в пределах процента
    (с учётом стакана Gate), не больше денег, × спред."""
    try:
        _, cost, _ = plan_buy(opp["asks"], opp["max_price"], D(bank),
                              opp["bids"] if arb.get("book_depth", True) else None, opp["pct"])
        return cost * D(str(opp["spread"])) / 100
    except Exception:
        return D(0)


_bank_cache = {"t": 0.0, "v": D(0)}


async def _bank():
    """Деньги на покупку: свободные USDT на HTX + стоящие в наших заявках (кэш 10 с)."""
    if time.time() - _bank_cache["t"] > 10:
        try:
            _bank_cache["v"] = ((await htx_balance("usdt"))[0] + amb_locked_total()) * D("0.995")
            _bank_cache["t"] = time.time()
        except Exception:
            return _bank_cache["v"] or D(10) ** 9
    return _bank_cache["v"]


async def _sellers_enough(coin, cfg, opp, res):
    """Продавцов в пределах процента хватает хотя бы на один вывод с HTX (минимум вывода + комиссия) —
    то же условие, что у покупки в сделке. Иначе сделка начнётся, минуту прождёт и кончится ни с чем,
    а пока она «покупает», другие монеты и заявки ждут (так было с PRO: продавец на 2.5 шт. по 0.186)."""
    carry = arb.get("carry", {}).get(coin)
    have_q = D(carry["qty"]) if carry else D(0)
    need = D(res.get("htx_min_withdraw") or 0) + D(res.get("htx_fee") or 0)
    try:
        min_value = (await htx_symbol(hsym(coin, cfg)))["min_value"]  # меньше HTX ордер не примет
    except Exception:
        min_value = D(0)
    bank = await _bank()
    if cfg.get("probe"):
        bank = min(bank, D(str(cfg["probe"])))  # проба купит не больше суммы пробы
    ok, qty, cost = _sellers_tradable(opp["asks"], D(str(opp["gate_bid"])) * _ref_ratio(cfg), coin_pct(cfg, coin),
                                      opp["bids"], exact_cap(hsym(coin, cfg)), min_value, need, have_q,
                                      fee=full_fee(res.get("htx_fee"), res.get("gas_usd"), opp["gate_bid"]),
                                      carry_cost=D(carry["cost"]) if carry else D(0),
                                      bank=bank, accum=not cfg.get("probe") and not spike_need(coin, cfg),
                                      share=wd_share(cfg.get("net")), sell_min=D(res.get("sell_min") or 0))
    if ok:
        return True
    why_not[coin] = (time.time(), f"продавцов по цене с твоим % после всех комиссий мало: {fmt(qty)} шт. на "
                                  f"{fmt(cost)}$ (ордер HTX — от {fmt(min_value)}$, вывод — от {fmt(need)} шт., продажа — от {fmt(D(res.get('sell_min') or 0))}$) — "
                                  f"не начинаю")
    return False


@by_coin
async def try_start(coin, cfg, opp, check_only=False, ignore_funds=False):
    try:
        res = await resolve_coin(coin, cfg)
        wallet_address(cfg["net"])
    except ContractMismatch as e:
        await note_once(f"ca:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но {e}\nНе торгую.",
                        every=DAILY)
        return False
    except NetworkMissing as e:
        await note_once(f"nonet:{coin}", f"ℹ️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но {e} — пропускаю.",
                        every=DAILY)
        return False
    except Exception as e:
        if is_auth_error(e):
            await notify_auth_error(e)  # одно сообщение на все монеты, раз в час
            return False
        if _is_net_error(e):
            why_not[coin] = (time.time(), f"нет связи с биржей: {_err(e)}")  # следующий проход повторит
            return False
        await note_once(f"cfg:{coin}", f"⚠️ <b>{coin}</b>: спред {opp['spread']:.2f}% есть, но сделку начать нельзя:\n"
                                       f"{html.escape(_err(e))}", every=DAILY)
        return False
    if res["htx_ticker_auto"]:
        # Тикер на HTX только что найден — этот спред считался по ЧУЖОЙ монете
        # с тем же тикером. Сохраняем и пересчитываем на следующем проходе.
        await save()
        await notify(f"🔎 <b>{coin}</b>: на HTX это <b>{res['htx_ticker']}</b>, пара "
                     f"<code>{res['htx_pair']}</code> — пересчитаю спред по ней.")
        return False
    if opp.get("mode") == "taker" and not await _sellers_enough(coin, cfg, opp, res):
        return False
    if not res["htx_withdraw_ok"]:
        st = res.get("htx_withdraw_status")
        why = (f"HTX пишет, что вывод в сети {res['htx_chain']} закрыт" if st == "prohibited" or (st == "allowed") else
               f"статус вывода в сети {res['htx_chain']} неизвестен (HTX отдал: {st or 'ничего'})")
        await note_once(f"wd:{coin}", f"ℹ️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но {why} — не покупаю.",
                        every=DAILY)
        return False
    if not res["gate_deposit_ok"]:
        await note_once(f"dep:{coin}", f"ℹ️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но на Gate закрыт депозит в этой сети — пропускаю.",
                        every=DAILY)
        return False
    if VENUE.get() in ("bybit", "bingx") and not arb["dry_run"]:
        there = venue_title(VENUE.get())
        # Адрес и счёт проверяем до покупки: иначе монеты встали бы на кошельке бота.
        try:
            if VENUE.get() == "bingx" and await bx_sell_blocked():
                raise ExchangeError("у ключа BingX нет права Universal Transfer (переводы между счетами) — продать там не смогу")
            _a, memo = await gate_deposit_address(coin, res["gate_net"])
            await gate_free(coin)
            if memo and cfg["net"] not in MEMO_NETS:
                raise ExchangeError(f"{there} требует memo, а в сети {NET_TITLES[cfg['net']]} бот его не передаёт")
            if (await gate_symbol(gsym(coin)))["status"] != "tradable":
                raise ExchangeError(f"{there} не даёт продавать эту пару через API")
        except Exception as e:
            why_not[coin] = (time.time(), f"продажа на {there} не готова: {_err(e)[:150]}")
            if not _is_net_error(e):
                await note_once(f"bxs:{coin}", f"⛔ <b>{coin}</b>: не покупаю для продажи на {there} — {html.escape(_err(e)[:250])}", every=DAILY)
            return False
    if not arb["dry_run"]:
        addr = wallet_address(cfg["net"])
        saved, how = await htx_address_status(res["htx_ticker"], res["htx_chain"], addr)
        if saved is None:
            await note_once(f"addr1:{coin}", f"ℹ️ <b>{coin}</b>: адрес бота для вывода с HTX {how}. "
                                             f"Если вывод не пройдёт — продам на HTX по цене Gate и запомню.",
                            every=DAILY)
        if saved is False:
            why = f"адрес бота для вывода с HTX не принят ({how})"
            await note_once(f"book:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но не покупаю — {why}.\n"
                                            f"{address_book_hint(res['htx_ticker'], res['htx_chain'], addr)}\n"
                                            f"Добавишь — нажми «исправил», и снова буду покупать.",
                            every=DAILY, kb=InlineKeyboardMarkup(inline_keyboard=[[_fix_btn(coin)]]))
            return False
    if not arb["dry_run"] and cfg.get("net") == "trx" and res.get("token"):
        # TRC20: купленное пересылать с кошелька на Gate — без TRX на комиссию монеты застрянут на кошельке.
        try:
            trx = await tron_balance(None)
        except Exception:
            trx = None
        if trx is not None and trx < TRON_MIN_TRX:
            await note_once(f"trxgas:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но на кошельке бота "
                                              f"<code>{tron_keys()[1]}</code> в сети Tron {trx / 1e6:g} TRX — нечем "
                                              f"заплатить за пересылку на Gate. Пополни на {TRON_MIN_TRX // 1_000_000}+ TRX.",
                            every=DAILY)
            return False
    if not arb["dry_run"] and res.get("token") == THETA_TOKEN:
        # Купленное нужно будет переслать с кошелька на Gate — без TFUEL на комиссию монеты застрянут.
        try:
            tfuel = (await theta_account(wallet_address(cfg["net"])))[1]
        except Exception:
            tfuel = None
        if tfuel is not None and tfuel < THETA_FEE_WEI * 2:
            await note_once(f"thetagas:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но на кошельке бота "
                                                f"<code>{wallet_address(cfg['net'])}</code> в сети Theta меньше 0.6 TFUEL — "
                                                f"нечем заплатить за пересылку на Gate. Пополни TFUEL.", every=DAILY)
            return False
    no_gas = "" if arb["dry_run"] else await gas_short(cfg["net"], res.get("token"))
    if no_gas:
        whose = "кошельке бота" if no_gas == wallet_address(cfg["net"]) else "промежуточном кошельке"
        gas_coin = "TFUEL" if res.get("token") == THETA_TOKEN else NATIVE_COIN[cfg["net"]]
        await note_once(f"evmgas:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но на {whose} "
                                          f"<code>{no_gas}</code> в сети {NET_TITLES[cfg['net']]} нет "
                                          f"{gas_coin} на газ — монеты застряли бы на нём. Пополни на 1–2$.", every=DAILY)
        return False
    if not arb["dry_run"] and not contract_confirmed(cfg, res):
        await note_once(f"unconf:{coin}", f"⚠️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но контракт не сверен.\n"
                                          f"{contract_line(coin, cfg, res)}", every=DAILY)
        return False

    # ⚡ нажата: реальный спред (к медиане / MEXC) ты видел в сообщении и согласился — сверки с рынком
    # больше не делаем, покупаем. Сверка — только до сообщения.
    forced_now = _forced(cfg)
    if not forced_now and arb.get("mexc_check"):  # сверка с MEXC выключена: хватает медианы рынка (/arb_set mexc on)
        ok, why = await mexc_cross_check(coin, opp["gate_bid"], opp["asks"][0][0], coin_pct(cfg))
        if not ok:
            mb = _mexc_bid(coin, opp["gate_bid"])
            await _refusal_note(f"gatehi:{coin}", coin, opp, res, mb,
                                f"⚠️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но {why}.")
            return False
    if cfg.get("auto"):
        ok, why = await auto_recheck(coin, cfg, opp, market=not forced_now)
        if not ok:
            why_not[coin] = (time.time(), f"автоарбитраж: {why}")
            if why.startswith("рынок:"):
                await _median_note(coin, opp, res, why[len("рынок: "):])
            return False
    elif not forced_now and getattr(ctx, "spreader", None) and ctx.spreader.ub.is_configured():
        # Сверка с медианой цены по рынку — у всех монет (если юзербот настроен): Gate не задрана в одиночку.
        ok, why = await median_check(coin, opp)
        if not ok:
            why_not[coin] = (time.time(), f"медиана рынка: {why}")
            await _median_note(coin, opp, res, why)
            return False

    if arb["dry_run"] and check_only:
        return False
    if arb["dry_run"]:
        usdt = "?"
        try:
            usdt = fmt((await htx_balance("usdt"))[0])
        except Exception:
            pass
        if opp["mode"] == "taker":
            _, can_cost, _ = plan_buy(opp["asks"], opp["max_price"], D(10) ** 9,
                                      opp["bids"] if arb.get("book_depth", True) else None, opp["pct"])
            how = (f"Выкупил бы продавцов на HTX по цене не выше {fmt(opp['max_price'])} — "
                   f"с соблюдением {cfg['pct']}% сейчас на ~{fmt(can_cost)}$")
        else:
            how = f"Продавцов по цене не выше {fmt(opp['max_price'])} нет — ждал бы их"
        await note_once(f"dry:{coin}", (
            f"🧪 <b>ТЕСТ</b> · <b>{coin}</b>: спред {opp['spread']:.2f}% (мин. {cfg['pct']}%)\n"
            f"{how}\nGate bid {fmt(opp['gate_bid'])}, USDT на HTX: {usdt}\n"
            f"{'Проба ' + str(cfg['probe']) + '$, потом весь баланс' if cfg.get('probe') else 'Сразу на весь баланс'}\n"
            f"Сеть: HTX <code>{res['htx_chain']}</code> → кошелёк "
            f"<code>{wallet_address(cfg['net'])}</code> → Gate "
            f"<code>{res['gate_net']['chain']}</code>\n"
            f"{contract_line(coin, cfg, res)}\n"
            f"<i>Реальные сделки: /arb on</i>"), every=300)
        return False

    # Комиссия вывода фиксированная: даже если выкупить на весь баланс, заданный %
    # должен остаться ЧИСТЫМИ, после комиссии вывода. Иначе покупать нет смысла.
    fees_q = full_fee(res["htx_fee"], res.get("gas_usd"), opp["gate_bid"])  # вывод с HTX + сеть до Gate
    fee_usd = fees_q * D(str(opp["gate_bid"]))
    try:
        usdt_free = (await htx_balance("usdt"))[0]
    except Exception:
        usdt_free = D(0)
    usdt_free += amb_locked_total()  # деньги в наших заявках — тоже наши: понадобятся сделке, снимем
    if ignore_funds:
        usdt_free = max(usdt_free, D(10) ** 6)  # проверка для заявки: деньги могут стоять в наших же заявках
    carry = arb.get("carry", {}).get(coin)
    have = usdt_free * D("0.995") + (D(carry["cost"]) if carry else 0)
    if have < D(5):
        if not check_only:
            await note_once(f"nousdt:{coin}", f"ℹ️ <b>{coin}</b>: спред {opp['spread']:.2f}%, но на HTX свободно только "
                                              f"{fmt(usdt_free)} USDT (деньги в другой сделке или ждут пополнения) — "
                                              f"пропускаю.", every=DAILY)
        return False
    extra = fee_extra_pct(fees_q, opp["gate_bid"], have)
    pct_eff = coin_pct(cfg, coin)
    forced = coin_pct(cfg) != D(str(cfg["pct"]))
    if D(str(opp["spread"])) < pct_eff + extra:
        if not check_only:
            await note_once(f"fee:{coin}", f"⛔ <b>{coin}</b>: спред {opp['spread']:.2f}%, но комиссии (вывод с HTX и сеть) "
                                           f"~{fmt(fee_usd)}$ даже на весь баланс {fmt(have)}$ съест {extra:.2f}% — "
                                           f"чистыми меньше {cfg['pct']}%. Не покупаю.", every=DAILY,
                            kb=_force_kb(coin, D(str(opp["spread"])) - extra))
        return False
    # Ключ Gate должен видеть балансы — иначе сделка встанет на первом же шаге.
    try:
        await gate_free(coin)
    except ExchangeError as e:
        if is_auth_error(e):
            await notify_auth_error(e)
            return False
        await note_once("gate_perm", f"⛔ Не начинаю сделки: ключ Gate не видит баланс — <code>{e}</code>\n"
                                     f"Включи ключу на Gate права «Спот» (чтение и торговля) и «Кошелёк» "
                                     f"(чтение — для адреса депозита и истории).", every=1800)
        return False
    if check_only:
        return True
    if _amb_orders():
        # Все проверки пройдены, сделка начнётся: не хватает свободных денег на живых продавцов —
        # снимаем заявки (сначала маленькие). Раньше проверок не снимаем: сделка могла и не начаться.
        try:
            _, need, _ = plan_buy(opp["asks"], opp["max_price"], D(10) ** 9,
                                  opp["bids"] if arb.get("book_depth", True) else None, opp["pct"])
            if cfg.get("probe"):
                need = min(need, D(str(cfg["probe"])))  # проба купит не больше суммы пробы
            free0 = (await htx_balance("usdt"))[0] * D("0.995")
            if free0 < need:
                await amb_release(need - free0)
        except Exception as e:
            print(f"[amb] {coin}: не освободил деньги из заявок: {_err(e)}", flush=True)
    return await _open_deal(coin, cfg, res, forced)


async def _open_deal(coin, cfg, res, forced, pre=None):
    """Все проверки пройдены — начать сделку. pre: (когда, стаканы, свободно USDT, остаток монеты на Gate) — уже прочитано быстрым путём."""
    if coin in deals or coin_stopped(coin) or _in_rescue(coin, cfg) or any(x.get("buying") and not is_bx(x) for x in deals.values()):
        return False  # пока шли проверки, сделку начали кнопкой (или монету остановили) — второй покупки не надо
    d = new_deal(coin, cfg, res)
    if pre:
        d["gate_baseline"], d["base_at"] = str(pre[3]), time.time()  # перепроверка остатка — после первой покупки
        _pre[d["id"]] = pre[:3]
    deals[coin] = d  # место занято сразу: ниже есть ожидания
    if forced:
        # «⚡ Всё равно отработать» — одна сделка с меньшим процентом; комиссия вывода учитывается как обычно.
        d["cfg"]["pct"], d["loud"] = float(coin_pct(cfg)), True
        if cfg.get("force_ratio"):
            d["cfg"]["deal_ratio"] = cfg["force_ratio"]  # процент сделки — от цены рынка, как на кнопке
    d["cfg"]["spike_ok"] = _spike_ok(cfg)
    for c_ in (cfg, d["cfg"]):
        c_.pop("spike_ok_until", None)
        c_.pop("force_until", None)
        c_.pop("force_pct", None)
        c_.pop("force_ratio", None)
    d["wd_fee"] = str(res["htx_fee"])
    d["wd_min"], d["sell_min"] = str(res["htx_min_withdraw"]), str(res.get("sell_min") or 0)
    d["gas_usd"] = str(res.get("gas_usd") or 0)
    try:
        if d["venue"] != "gate" and not by_ready(coin, d["venue"]):
            d["by_test"], there = True, venue_title(d["venue"])
            await notify(f"🧪 <b>{coin}</b>: первая сделка с продажей на {there} — покупаю не больше {BY_TEST_USD}$, чтобы проверить, "
                         f"что {there} зачисляет депозит с кошелька бота. Зачислит — дальше на весь баланс.")
        await _take_carry(d)
        await save()
    finally:
        spawn(run_deal(d))  # сделка уже в списке — без работающего цикла её не оставляем
    return True


# ================= СДЕЛКА (поток) =================
#
# Сделка по монете — это поток, а не одна покупка:
#   * покупатель на HTX: выкупает продавцов в пределах процента, а если их нет —
#     держит СВОЙ ордер на покупку первым в стакане (на тик выше лучшего чужого,
#     но не дороже цены, дающей заданный % к Gate) и переставляет его, как только
#     меняется цена на Gate или его перебивают; остаток ордера не снимается;
#   * партии: как только куплено на batch_usd (15$) — сразу вывод на кошелёк, ордер
#     при этом продолжает стоять и покупать; через check_sec сек. проверяем, ушла ли
#     партия (свободный баланс монеты на HTX не должен содержать её);
#   * кошелёк: каждую дошедшую партию пересылаем на депозит Gate;
#   * Gate: всё зачисленное сразу продаём по ордерам на покупку, пока цена даёт
#     заданный %; остаток — лесенка от безубытка вниз со спамом.
# Все шаги крутятся в одном цикле по очереди — без гонок между ними, и после
# рестарта цикл просто продолжает с сохранённого состояния.

def _dd(d, k):
    return D(d.get(k) or 0)


def _add(d, k, v):
    d[k] = str(_dd(d, k) + D(v))


# ---------- следующая покупка, пока прошлая партия ещё едет или продаётся ----------
#
# Монету ведёт одна запись сделки, но прошлая партия новой покупке не мешает: появился спред — покупаем снова, новые монеты идут
# отдельным выводом и продаются вместе с остальными. Покупателей на бирже продажи считаем за вычетом наших ещё не проданных
# монет: когда они доедут, заберут лучшие заявки. Если с прошлой партией что-то не так — сначала разбираемся с ней.

MORE_BATCH_LATE = 30 * 60     # партия столько не доходит до кошелька или не зачисляется — это уже не штатно


def held_qty(d):
    """Монеты сделки, купленные и ещё не проданные: на HTX, в пути и на бирже продажи."""
    if not d:
        return D(0)
    return max(_dd(d, "unw_qty") + sum((D(b["amount"]) for b in d.get("batches") or []), D(0)) - _dd(d, "sold_qty"), D(0))


def bids_after(bids, qty):
    """Стакан покупателей после того, как мы продадим в него qty монет."""
    out = []
    for p, q in bids:
        took = min(q, qty)
        qty -= took
        if q - took > 0:
            out.append((p, q - took))
    return out


def deal_smooth(d):
    """Прошлые партии идут штатно — можно покупать ещё."""
    if d.get("buying") or d.get("closing") or d.get("abandoned") or d.get("stop_req") or d.get("halted") or d.get("sell_manual") \
            or d.get("manual_sold") or d.get("manual_request") or d.get("too_small") or d.get("closed_by_hist") or d.get("by_late"):
        return False
    if d.get("order") or d.get("ioc") or d.get("wd_try") or d.get("wd_retry_at") or d.get("wd_wait_since") or d.get("bx_try") \
            or d.get("bx_wd_retry_at") or d.get("_net_err_since") or rescues_for(d):
        return False
    if d.get("by_test") and not d.get("credit_at"):
        return False  # проверочная ещё не зачислилась
    if d["cfg"].get("net") == "mina" and any(not p.get("ok") for p in (arb.get("mina_probe") or {}).values()):
        return False  # пробный перевод ещё не зачислен: путь на биржу не проверен
    now = time.time()
    if any(b.get("warned") or (not b.get("fwd") and now - b["at"] > MORE_BATCH_LATE) for b in d.get("batches") or []):
        return False
    # Самая старая непроданная партия (продаём по порядку, 3% — на комиссии) лежит слишком долго: не зачислили или не продаётся.
    sold = _dd(d, "sold_qty") * D("1.03")
    for b in sorted((b for b in d.get("batches") or [] if b.get("fwd_at")), key=lambda b: b["fwd_at"]):
        sold -= D(b["amount"])
        if sold < 0:
            return now - b["fwd_at"] < max(3600, 3 * dep_usual(d))
    return True


def dep_usual(d):
    """Обычный срок зачисления (сек.) по уже известным данным; не знаем — 0."""
    k = f"{d.get('venue') or 'gate'}:{(d.get('cfg') or {}).get('net')}"
    x = sorted((arb.get("dep_time") or {}).get(k) or [])
    return x[len(x) // 2] if x else DEP_SEED.get(k, 0)


async def buy_more(coin, cfg, opp, known=None, pre=None):
    """Новая покупка в идущую сделку. Проверки — те же, что перед новой сделкой (known — они недавно пройдены: res монеты)."""
    d = deals.get(coin)
    if not d or not deal_smooth(d):
        return False
    with in_venue(d.get("venue") or "gate"):
        if not await (_quick_worth(coin, cfg, opp, known, pre[2] if pre else None) if known else try_start(coin, cfg, opp, check_only=True)):
            return False
    if deals.get(coin) is not d or not deal_smooth(d) or coin_paused(coin) or _in_rescue(coin, cfg) or not arb["enabled"] or halted() \
            or any(x.get("buying") and not is_bx(x) for x in deals.values()):
        return False  # пока шли проверки, что-то изменилось
    if d.get("by_test"):
        d["by_test"] = False  # проверочная зачислилась
    d["cfg"]["pct"] = cfg["pct"]
    d.pop("buy_pct", None)
    d.pop("buy_until", None)
    d["buying"], d["idle_since"], d["probe_left"] = True, None, None
    if pre:
        _pre[d["id"]] = pre
    _wake_deal(coin)
    await save()
    print(f"[arb] {coin}: покупаю ещё, не дожидаясь прошлой партии (не продано {fmt(held_qty(d))} шт.), спред {opp['spread']:.2f}%", flush=True)
    return True


async def _check_in(venue, coin, cfg):
    with in_venue(venue):
        return await check_opportunity(coin, cfg)


def new_deal(coin, cfg, res):
    return {
        "v": 3, "id": uuid.uuid4().hex[:8], "coin": coin, "cfg": dict(cfg),
        "started": time.time(), "token": res["token"], "decimals": None, "venue": VENUE.get() or "gate",
        "buying": True, "idle_since": None,
        # Проба: сколько ещё $ можно купить, пока первая партия не подтвердилась.
        "probe_left": str(cfg["probe"]) if cfg.get("probe") else None,
        "order": None,                      # стоящий ордер на покупку на HTX
        "ioc": None,                        # «pending» / id ордера-выкупа (защита от двойной покупки)
        "bought_qty": "0", "bought_cost": "0",   # всего куплено на HTX
        "unw_qty": "0", "unw_cost": "0",         # куплено, ещё не выведено
        "batches": [],                      # партии: вывод подан, ждёт проверки / едет
        "qty": "0", "cost": "0",            # успешно выведено (для безубытка)
        "forwarded": "0", "forwarding": False,
        "gate_baseline": None, "sold_qty": "0", "proceeds": "0",
        "sell": None, "ladder_since": None, "sell_manual": False,
        "last_wallet_check": 0.0, "last_gate_check": 0.0,
    }


def deal_breakeven(d):
    return _dd(d, "cost") / _dd(d, "qty") if _dd(d, "qty") > 0 else None


@by_deal
async def run_deal(d):
    alarm = {"id": None}
    for u in arb.get("unsettled") or []:
        if u.get("coin") == d["coin"] and u.get("id") != d["id"]:
            u.setdefault("until_cap", d["started"])  # дальше продажи этой монеты — уже этой сделки
    while True:
        if d.get("abandoned"):
            # По /stop аварии бот «забил» на монету: ордера не трогаем, сделку бросаем.
            if alarm["id"]:
                alarm_end(alarm["id"])
            deals.pop(d["coin"], None)
            await card_close(d)
            await save()
            return
        if halted():
            if not d.get("halted"):
                try:
                    await _halt_deal(d, alarm)
                except Exception as e:  # ордер ещё не снялся или нет связи — повторим
                    print(f"[arb] {d['coin']}: останавливаю сделку: {_err(e)[:120]}", flush=True)
            await asyncio.sleep(2)
            continue
        d.pop("halted", None)
        try:
            if d["gate_baseline"] is None:
                d["gate_baseline"] = str(await gate_free(d["coin"]))
            elif D(d["gate_baseline"]) > 0 and not d.get("credit_at") and _dd(d, "forwarded") <= 0 \
                    and time.time() - d["started"] < 180 and time.time() - d.get("base_at", 0) > 10:
                # Сразу после прошлой сделки баланс мог показать уже проданные монеты: с таким «остатком до сделки»
                # новые монеты спрятались бы под ним и не продались.
                d["base_at"] = time.time()
                d["gate_baseline"] = str(min(D(d["gate_baseline"]), await gate_free(d["coin"])))
            if is_bx(d):
                # BingX: покупка там, вывод сразу на Gate — без кошелька бота и проверок вывода HTX.
                if d["buying"]:
                    await bx_buy_step(d)
                elif d.get("bx_wd_retry_at") and _dd(d, "unw_qty") > 0:
                    await bx_withdraw_batch(d)  # BingX отказал в выводе — повтор
                await bx_check_batches(d)
            else:
                if d["decimals"] is None:
                    d["decimals"] = await wallet_decimals(d["cfg"]["net"], d["token"])
                if d["buying"]:
                    await buy_step(d)
                elif d.get("wd_retry_at") and _dd(d, "unw_qty") > 0:
                    await withdraw_batch(d)  # вывод ждал подтверждения депозита на HTX — повтор
                await check_batches(d)
                await transport_step(d)
            await sell_step(d, alarm)
            try:
                await settle_from_history(d)
            except Exception as e:
                print(f"[arb] сверка {d['coin']} по истории Gate: {e}", flush=True)
            await save()
            d.pop("_net_err_since", None)
            if deal_finished(d):
                d["closing"] = True  # дальше только итог: докупать в эту сделку уже нельзя
                break
        except Halted:
            continue
        except TronNoGas as e:
            # Нет TRX на комиссию: повтор каждые 15 сек. только жжёт лимит запросов ноды — проверяем раз в минуту.
            await note_once(f"trxgas:{d['coin']}", f"⛽ <b>{d['coin']}</b>: {html.escape(str(e))}", every=3600)
            await asyncio.sleep(60)
            continue
        except Exception as e:
            print(f"[arb] сделка {d['coin']}: {_err(e)[:150] if _bx_banned(e) else traceback.format_exc()}", flush=True)
            if is_auth_error(e):
                await notify_auth_error(e)
            elif _is_net_error(e) and time.time() - d.setdefault("_net_err_since", time.time()) < CHK_FAIL_SEC:
                pass  # сбой связи с биржей/нодой — обычно проходит сам; сообщаем, только если держится 10 мин.
            else:
                # Одна и та же ошибка у разных сделок — одно сообщение раз в 30 мин., а не по
                # сообщению от каждой сделки каждые 5 мин.
                key = re.sub(r"\d+\.\d+|\d{5,}", "#", str(e))[:150]
                await note_once(f"dealerr:{key}", f"⚠️ <b>{d['coin']}</b>: ошибка в сделке: "
                                                  f"<code>{html.escape(str(e)[:300])}</code>\nПовторяю каждые 15 сек.; "
                                                  f"об этой ошибке — не чаще раза в 30 мин.", every=1800)
            await asyncio.sleep(15)
            continue
        await _deal_nap(d["coin"], arb["poll_sec"] if d["buying"] or d["sell"] else 3)
    if alarm["id"]:
        alarm_end(alarm["id"])
    if not d.get("too_small"):
        await _sell_tail(d)
    await left_add(d)
    await finish_deal(d)
    await card_close(d)
    deals.pop(d["coin"], None)
    await save()


GONE_SEC = 30 * 60    # столько монет сделки не должно быть на Gate при зачисленном депозите, чтобы считать их ушедшими
HIST_SETTLE_SEC = 60  # как часто сделка, ждущая продажи, сверяется с историей Gate


@by_deal
async def settle_from_history(d, force=False):
    """Монеты сделки ушли с Gate мимо бота (продал вручную, вывел на другую биржу) — сверка по истории Gate.
    По балансу это видно не всегда: если монеты продали за секунды после зачисления, бот их на Gate
    так и не увидел и ждал бы вечно. Здесь: на Gate от сделки почти ничего не осталось, и история Gate
    показывает, куда монеты ушли (продажи и выводы после отправки на Gate покрывают пересланное), — сделку
    закрываем (итог посчитает finish_deal по истории продаж). Возвращает True, если сделку можно закрывать."""
    if d.get("manual_sold"):
        return True
    if d.get("buying") or d.get("order") or d.get("ioc") or d.get("sell") or d.get("forwarding") or d.get("sell_try"):
        return False
    if not d.get("batches") or any(not b.get("ok") or not b.get("fwd") for b in d["batches"]):
        return False
    fwd = _dd(d, "forwarded")
    if fwd <= 0 or d.get("gate_baseline") is None:
        return False
    if not force and time.time() - d.get("hist_check_at", 0) < HIST_SETTLE_SEC:
        return False
    d["hist_check_at"] = time.time()
    coin = d["coin"].upper()
    left = await gate_total(coin) - D(d["gate_baseline"])
    if left > fwd * D("0.03"):
        d.pop("gone_since", None)
        return False  # монеты сделки ещё лежат на Gate — их продают (бот или ты)
    # Монет сделки на балансе Gate не видно. Одного этого мало: баланс мог прочитаться не с того счёта или
    # монеты «спрятались» под остатком, бывшим до сделки (так DKA «ушли», хотя лежали на месте). Закрываем,
    # только когда история Gate показывает, КУДА они ушли: продажи (спот бота и твои, «Конвертация») и выводы
    # после отправки на Gate покрывают пересланное. Не раньше чем через 3 мин. после последней отправки.
    fwd_ts = [b["fwd_at"] for b in d["batches"] if b.get("fwd_at")]
    if fwd_ts and time.time() - max(fwd_ts) < 180:
        return False
    first_fwd = min(fwd_ts) - 60 if fwd_ts else d["started"] - 60
    dep, out = D(0), D(0)
    for x in await gate_transfers(first_fwd, time.time()):
        if x["asset"] == coin:
            if x["kind"] == "deposit":
                dep += x["amount"]
            else:
                out += x["amount"]
    try:
        sold, _ = await deal_sales(d, since=first_fwd)
    except Exception:
        return False
    # Партий несколько, а последняя по истории депозитов ещё не зачислена — продажи могли быть только по прежним
    # партиям, последняя едет: ждём (до 30 мин.; дольше — значит, Gate просто не показал депозит в истории).
    last_b = max((b for b in d["batches"] if b.get("fwd_at")), key=lambda b: b["fwd_at"], default=None)
    if len(d["batches"]) > 1 and last_b and dep < fwd - D(last_b["amount"]) * D("0.5") \
            and time.time() - last_b["fwd_at"] < 1800:
        return False
    if sold + out < fwd * D("0.9"):
        # Куда ушли — не видно. Закрываем (итог — когда продажа найдётся), только если монеты зачислены,
        # а на Gate этой монеты нет вовсе (не только сверх остатка до сделки) уже 30 мин. после отправки.
        if dep < fwd * D("0.9") or await gate_total(coin) > fwd * D("0.03"):
            d.pop("gone_since", None)
            return False
        # Депозит появляется в истории Gate раньше, чем монеты на балансе (WAVES 23.12: сделку бросили в момент
        # зачисления, 7700 шт. остались непроданными) — «зачислено, а монет нет» должно держаться полчаса подряд.
        if time.time() - d.setdefault("gone_since", time.time()) < GONE_SEC:
            return False
    d["closed_by_hist"] = not d.get("sell_manual")  # не кнопка ✋: найдутся монеты на Gate — продадим
    d["sell_manual"] = True
    d["manual_sold"] = True
    if out > 0:
        d["gate_withdrawn"] = str(out)
    return True


def deal_stage(d):
    """Где сейчас сделка — коротко, для отчётов."""
    there = venue_title(d.get("venue"))
    if d.get("manual_sold"):
        return f"монеты ушли с {there} — закрываю"
    if d.get("buying") or d.get("order") or d.get("ioc"):
        return f"покупает на {buy_ex_title(d)}"
    if any(not b.get("ok") for b in d.get("batches") or []):
        return f"проверяет вывод с {buy_ex_title(d)}"
    if d.get("forwarding") or any(not b.get("fwd") for b in d.get("batches") or []):
        return "пересылает через промежуточный кошелёк" if d.get("hop") else "ждёт монеты на кошельке бота"
    if d.get("sell_manual"):
        return "продаёшь сам"
    if d.get("sell"):
        return f"продаёт на {there}"
    return f"ждёт зачисления на {there}"


def deal_finished(d):
    if d["buying"] or d["order"] or d["ioc"] or d["sell"] or d["forwarding"] or d.get("sell_try"):
        return False
    if d.get("wd_retry_at") and _dd(d, "unw_qty") > 0:
        return False  # купленное ещё на HTX: ждём подтверждения депозита, чтобы вывести
    if d.get("bx_wd_retry_at") and _dd(d, "unw_qty") > 0:
        return False  # купленное на BingX: BingX отказал в выводе, повторяем
    if any(not b["ok"] for b in d["batches"]):
        return False
    if d["sell_manual"]:
        return bool(d.get("manual_sold"))  # итог — только когда монеты ушли с Gate
    if any(not b["fwd"] for b in d["batches"]):
        return False
    # Всё отправленное на Gate продано (с допуском на комиссии) или остался хвост
    # меньше минимального ордера Gate — сделка закончена.
    return _dd(d, "sold_qty") >= _dd(d, "forwarded") * D("0.97") or bool(d.get("sell_dust"))


# ---------- покупка на HTX ----------

async def _sync_order(d):
    """Учитывает новые исполнения стоящего ордера на покупку."""
    o = d["order"]
    if not o:
        return
    st = await htx_order(o["id"])
    dq, dc = st["filled"] - D(o["filled"]), st["cash"] - D(o["cash"])
    if dq > 0:
        o["filled"], o["cash"] = str(st["filled"]), str(st["cash"])
        _add(d, "unw_qty", dq)
        _add(d, "unw_cost", dc)
        _add(d, "bought_qty", dq)
        _add(d, "bought_cost", dc)
        if d["probe_left"] is not None:
            d["probe_left"] = str(D(d["probe_left"]) - dc)
    if st["state"] in ("filled", "canceled", "partial-canceled"):
        d["order"] = None


async def _cancel_order(d):
    o = d["order"]
    if not o:
        return
    await htx_cancel(o["id"])
    for _ in range(10):
        st = await htx_order(o["id"])
        if st["state"] in ("filled", "canceled", "partial-canceled"):
            break
        await asyncio.sleep(0.5)
    await _sync_order(d)
    d["order"] = None


async def buy_step(d):
    coin, cfg = d["coin"], d["cfg"]
    if d.get("preempt"):
        why = d.pop("preempt")
        await _stop_buying(d, why)
        return
    hpair = hsym(coin, cfg)
    info = await htx_symbol(hpair)
    tick = info["tick"]

    # Дочитываем выкуп, прерванный сбоем, — второй раз не покупаем.
    if d["ioc"]:
        if d["ioc"] == "pending":
            # Ответ на постановку не дошёл: ищем ордер по нашему client-order-id (и по id повтора).
            found = None
            for cid in [x for x in (d.get("ioc_cid"), d.get("ioc_cid2")) if x]:
                try:
                    r = await htx_req("GET", "/v1/order/orders/getClientOrder", {"clientOrderId": cid})
                except Exception as e:
                    if _is_net_error(e) or not isinstance(e, ExchangeError):
                        return  # HTX не ответила — попробуем на следующем шаге
                    r = None
                if r and r.get("id"):
                    found = str(r["id"])
                    break
            if found:
                d["ioc"] = found  # дочитаем исполнение ниже, как после обычного сбоя
            elif d.get("ioc_cid") and time.time() - d.get("ioc_at", 0) < 60:
                return  # HTX может показать ордер не сразу — подождём до минуты
            else:
                d["ioc"] = None
                d["buying"] = False
                await notify(f"⚠️ <b>{coin}</b>: сбой в момент отправки ордера на покупку, на HTX ордер не нашёл — "
                             f"проверь HTX вручную. Дальше бот не покупает.")
                return
        if d["ioc"]:
            st = await htx_wait_final(d["ioc"])
            if st["state"] not in HTX_FINAL:
                return  # HTX ещё не закрыла ордер — дочитаем на следующем шаге, целиком
            _add(d, "unw_qty", st["filled"])
            _add(d, "unw_cost", st["cash"])
            _add(d, "bought_qty", st["filled"])
            _add(d, "bought_cost", st["cash"])
            d["buy_at"] = time.time()
            if d["probe_left"] is not None:
                d["probe_left"] = str(D(d["probe_left"]) - st["cash"])
            d["ioc"] = None

    await _sync_order(d)
    if d.pop("stop_req", None) or coin_stopped(coin):  # исполнения последнего ордера уже учтены
        await _stop_buying(d, STOP_WHY)
        return

    pre = _pre.pop(d["id"], None)
    if pre and time.time() - pre[0] > PRE_FRESH:
        pre = None
    if pre:
        gbids, gasks, hbids, hasks = pre[1]["gbids"], [], pre[1]["hbids"], pre[1]["hasks"]
    else:
        (gbids, gasks), (hbids, hasks) = await asyncio.gather(gate_depth(gsym(coin)), htx_depth(hpair))
    if not gbids:
        return
    if not pre:
        _dl_book(coin, D(cfg["pct"]), hasks, hbids, gasks, gbids, deal="b")
    gbids = bids_after(gbids, held_qty(d))
    if not gbids:
        await _idle(d, "наши же монеты в пути заберут всех покупателей на бирже продажи")
        return
    free_usdt = pre[2] if pre else (await htx_balance("usdt"))[0]
    o = d["order"]
    locked = (D(o["amount"]) - D(o["filled"])) * D(o["price"]) if o else D(0)
    # Деньги в наших заявках (ambush) — тоже бюджет сделки: появятся продавцы — заявки снимем.
    budget = (free_usdt + locked + amb_locked_total()) * D("0.995")
    if d["probe_left"] is not None:
        budget = min(budget, D(d["probe_left"]))
    if d.get("by_test"):
        budget = min(budget, BY_TEST_USD - _dd(d, "bought_cost"))

    # Покупаем только по цене, при которой после комиссии вывода (размазанной на
    # всю партию: уже купленное + оставшиеся деньги) чистыми остаётся заданный %.
    # buy_pct — процент докупки по «⚡» в уже идущую сделку (цель продажи остаётся от cfg["pct"]).
    buy_pct = D(str(d["buy_pct"])) if d.get("buy_pct") and d.get("buy_until", 0) > time.time() else D(cfg["pct"])
    by_button = d.get("buy_pct") and d.get("buy_until", 0) > time.time()
    own_pct = buy_pct  # процент монеты: по нему решаем, выводить ли купленное (спред рывка — только условие покупки)
    if not by_button and hasks and hasks[0][0] <= gbids[0][0] * _ref_ratio(cfg) / (1 + buy_pct / 100):
        buy_pct = await spike_floor(coin, cfg, buy_pct, HOT_TTL if pre else 10)  # рывок на Gate — нужен спред больше
    pct = buy_pct
    fees_q = full_fee(d["wd_fee"], d.get("gas_usd"), gbids[0][0]) if d.get("wd_fee") is not None else None
    if fees_q is not None:
        pct += fee_extra_pct(fees_q, gbids[0][0], _dd(d, "unw_cost") + budget)
    max_price = round_down(gbids[0][0] * _ref_ratio(cfg) / (1 + pct / 100), tick)

    # Партия набралась и вывод окупается — выводим, покупка продолжается.
    if _worth_withdrawing(d, gbids[0][0]):
        await withdraw_batch(d)
        if not d["buying"]:
            return

    if budget < 5:
        # Деньги кончились. Стоит ордер — ждём его исполнения; идёт проба — ждём,
        # пока подтвердится её вывод (тогда откроется весь баланс); иначе всё.
        if d.get("by_test") or (not d["order"] and d["probe_left"] is None):
            await _stop_buying(d, f"проверочная сумма для {venue_title(d.get('venue'))} куплена" if d.get("by_test") else
                               "весь баланс USDT на HTX потрачен")
        return

    # 1) Есть продавцы в пределах процента — выкупаем сразу (только чужих: свои ордера
    #    на продажу из стакана вычитаем).
    if hasks and hasks[0][0] <= max_price:
        hasks = await without_my_asks(hpair, hasks, HOT_TTL if pre else 3)
    cap = exact_cap(hpair)
    if cap is not None:
        # Выше потолка HTX купить не даст (ордер исполнится на 0) — берём только продавцов ниже него.
        # Наши покупки двигают последнюю цену вверх, потолок растёт — следующая ступенька откроется сама.
        hasks = [(p_, q_) for p_, q_ in hasks if p_ <= cap]
    if hasks and hasks[0][0] <= max_price:
        await _cancel_order(d)
        # Быстрый путь: сначала покупаем на свободные — заявки снимаем следующим шагом, если продавцы ещё останутся.
        if _amb_orders() and not (pre and free_usdt >= 20):
            _, need, _ = plan_buy(hasks, max_price, D(10) ** 9, gbids if arb.get("book_depth", True) else None, pct)
            if d["probe_left"] is not None:
                need = min(need, D(d["probe_left"]))  # проба купит не больше остатка пробы
            free0, _ = await htx_balance("usdt")
            if free0 * D("0.995") < need:
                await amb_release(need - free0 * D("0.995"))
        if not pre or o or (_amb_orders() and free_usdt < 20):
            free_usdt, _ = await htx_balance("usdt")
        budget = free_usdt * D("0.995")
        if d["probe_left"] is not None:
            budget = min(budget, D(d["probe_left"]))
        if d.get("by_test"):
            budget = min(budget, BY_TEST_USD - _dd(d, "bought_cost"))
        # Запас на комиссии (вывод + сеть): по реальной покупке (+ уже купленное, не выведенное), но не больше,
        # чем нужно накопленной партии, — малый объём покупаем и копим (fee_reserve_pct). Цена от запаса
        # строже — пересчитываем, пока не сойдётся.
        base_pct, unw_c = buy_pct, _dd(d, "unw_cost")  # у докупки по «⚡» — её процент, не процент из списка
        wd_fee = D(d["wd_fee"]) if d.get("wd_fee") is not None else None
        # На рывке не копим: цена Gate, скорее всего, откатится, пока партия ждёт следующую, — только на вывод сразу.
        limit = accum_limit(unw_c + budget, hasks, gbids, base_pct) if d["probe_left"] is None and buy_pct == own_pct else D(0)
        cap_pct = base_pct
        for _ in range(5):
            cap = round_down(gbids[0][0] * _ref_ratio(cfg) / (1 + cap_pct / 100), tick)
            if arb.get("book_depth", True):
                qty, cost, last = plan_buy(hasks, cap, budget, gbids, cap_pct)
            else:
                qty, cost, last = plan_buy(hasks, cap, budget)
            need_pct = base_pct + (fee_reserve_pct(fees_q, gbids[0][0], unw_c + cost, base_pct, limit, wd_share(cfg["net"]))
                                   if fees_q is not None and unw_c + cost > 0 else D(0))
            if need_pct <= cap_pct + D("0.0001"):
                break
            cap_pct = need_pct
        else:
            qty = D(0)
        # Вывести можно не меньше минимума HTX (плюс комиссия сверху); торговая
        # комиссия монетами съест ~0.2% — берём с запасом.
        # До минимума можно докопить, если он не больше предела накопления.
        wd_min = D(d.get("wd_min") or 0) + (wd_fee or D(0))
        if qty <= 0 or cost <= 0 or ((_dd(d, "unw_qty") + qty * D("0.997")) < wd_min
                                     and wd_min * gbids[0][0] > limit):
            # Продавцов по цене, дающей твой % после всех комиссий, нет — не покупаем, ждём.
            await _idle(d, "продавцов по цене, выгодной с учётом комиссии вывода, нет")
            return
        if _buy_too_small(d, qty, gbids[0][0]):
            await _idle(d, f"у продавцов меньше, чем потом примет биржа продажи (ордер от {fmt(D(d['sell_min']))}$)")
            return
        small = accum_small(_dd(d, "unw_qty") + qty, unw_c + cost, gbids[0][0], base_pct, fees_q, wd_min,
                            wd_share(cfg["net"])) if limit > 0 else D(0)
        if small:
            await _idle(d, f"у продавцов меньше {arb.get('accum_from', 50):g}% суммы, выгодной для вывода (~{small:.0f}$)")
            return
        price = min(cap, round_up(last, tick)) if (last is not None and arb.get("book_depth", True)) else cap
        qty = clamp_qty(info, round_down(qty, info["step"]), price)  # лимит HTX на ордер; остальное — следующим
        if _stopping["on"]:
            return
        _not_halted()
        if qty > 0 and qty >= info["min_qty"] and qty * price >= info["min_value"]:
            d["ioc"] = "pending"
            d["ioc_cid"], d["ioc_cid2"], d["ioc_at"] = "ioc" + uuid.uuid4().hex[:20], None, time.time()
            await save()
            sent = {}
            _hot["spent"] = time.time()
            try:
                d["ioc"] = await htx_place(hpair, "buy-ioc", qty, price, client_id=d["ioc_cid"], out=sent)
                seen = _seen_at.pop(coin, 0)
                if time.time() - seen < 30:
                    print(f"[быстро] {coin}: ордер принят через {time.time() - seen:.2f} с после появления продавца", flush=True)
            except Exception as e:
                if sent.get("cid") and sent["cid"] != d["ioc_cid"]:
                    d["ioc_cid2"] = sent["cid"]
                if isinstance(e, ExchangeError) and not _is_net_error(e):
                    d["ioc"] = None  # биржа явно отказала — ордера нет
                await save()
                raise
            await save()
            st = await htx_wait_final(d["ioc"])
            if st["state"] not in HTX_FINAL:
                return
            d["ioc"], _hot["spent"] = None, time.time()  # деньги ушли: прочитанный раньше баланс для быстрого пути не годится
            if st["filled"] > 0:
                _note_buy(d, st["filled"], st["cash"], gbids[0][0], own_pct)
                _add(d, "unw_qty", st["filled"])
                _add(d, "unw_cost", st["cash"])
                _add(d, "bought_qty", st["filled"])
                _add(d, "bought_cost", st["cash"])
                d["buy_at"] = time.time()
                if d["probe_left"] is not None:
                    d["probe_left"] = str(D(d["probe_left"]) - st["cash"])
                await deal_note(d, f"🟢 <b>{coin}</b>: выкупил на HTX {fmt(st['filled'])} шт. на {fmt(st['cash'])}$ "
                             f"(ср. {fmt(st['cash'] / st['filled'])})")
            # Сколько было в стаканах при этом проценте без ограничения деньгами — отсюда видно,
            # сколько недокупили из-за баланса HTX.
            _dl_add("fill", lambda: {"c": coin, "ev": "buy", "id": d["id"], "q": float(st["filled"]),
                                     "usd": float(st["cash"]), "plan_q": float(qty), "plan_usd": float(cost),
                                     "price": float(price), "pct": float(cap_pct), "budget": float(budget),
                                     "avail": round(datalog.cross(hasks, gbids, cap_pct)[0], 2), "ha": float(hasks[0][0]), "gb": float(gbids[0][0]),
                                     "hd": [round(datalog.depth_usd(hasks, hasks[0][0], p_, "ask"), 2)
                                            for p_ in datalog.DEPTH_LEVELS],
                                     "gd": [round(datalog.depth_usd(gbids, gbids[0][0], p_, "bid"), 2)
                                            for p_ in datalog.DEPTH_LEVELS]})
            if st["filled"] > 0:
                d["idle_since"] = None
                # Сколько $ принесла эта покупка — столько должна обещать другая монета, чтобы перебить нашу.
                d["last_gain"] = [time.time(), str(st["filled"] * gbids[0][0] - st["cash"])]
                _wake_deal(coin)  # остались продавцы — берём сразу, без паузы
            else:
                _zero_buy[coin] = time.time()
                # Ордер исполнился на 0 (продавцы ушли / потолок HTX) — это не покупка: таймер «нет продавцов»
                # не сбрасываем, иначе сделка «покупает» бесконечно и держит все остальные монеты и заявки.
                await _idle(d, "ордер «купить сразу» исполняется на 0")
            return

    # 2) Продавцов по цене с нужным % нет — ничего в стакан не ставим, ждём их.
    #    (Ордер, оставшийся от прошлой версии бота, снимаем.)
    if d["order"]:
        await _cancel_order(d)
    await _idle(d, "продавцов по нужной цене нет")


IDLE_SEC = 20  # столько ждём новых продавцов по нужной цене; не появились — покупка закончена, выводим


async def _idle(d, why):
    """Нет возможности купить: ждём IDLE_SEC, потом заканчиваем покупку. Докупка по «⚡»
    (buy_until) ждёт продавцов до конца своего окна."""
    if d.get("buy_until", 0) > time.time():
        return
    if d["idle_since"] is None:
        d["idle_since"] = time.time()
    elif time.time() - d["idle_since"] > IDLE_SEC:
        await _stop_buying(d, why)


# Накопление. Комиссии партии (вывод с HTX + сеть за пересылку на Gate) фиксированные: малую партию они съедают,
# большую — почти нет. Поэтому покупаем и понемногу, по цене с запасом на комиссии НАКОПЛЕННОЙ партии, держим на
# HTX (carry) и выводим, когда после всех комиссий у партии остаётся процент монеты.

def wd_share(net):
    """Какую долю прибыли (%) могут взять комиссии вывода и сети, чтобы партию выводить; у Tron — своя."""
    v = arb.get("wd_share_trx", 25) if net == "trx" else arb.get("amb_wd_share", 15)
    return min(max(D(str(v)), D(0)), D(90))


def full_fee(fee_q, gas_usd, bid):
    """Все фиксированные комиссии партии в монетах: вывод с HTX + сеть за пересылку на Gate."""
    return D(fee_q or 0) + (D(gas_usd or 0) / D(bid) if D(bid) > 0 else D(0))


def accum_limit(bank, asks, gbids, pct):
    """До скольких $ можно копить монету: не больше половины денег и не больше, чем Gate сейчас купит с процентом."""
    if not asks or not gbids:
        return D(0)
    return min(D(bank) / 2, _gate_absorb_usd(gbids, asks[0][0], D(pct)))


def fee_reserve_pct(fee_q, bid, batch_cost, base_pct, limit, share):
    """Запас в цене на комиссии: по самой партии, но не больше, чем нужно накопленной партии — той, у которой
    комиссии ≤ share % прибыли (если до неё не накопить — партии размером limit)."""
    own = fee_extra_pct(D(fee_q), bid, batch_cost)
    if limit <= 0:
        return own
    return min(own, max(D(base_pct) * share / (100 - share), fee_extra_pct(D(fee_q), bid, limit)))


ACCUM_FEE_USD = D("0.5")  # с такой комиссии (вывод + сеть) вывод считается дорогим
ACCUM_MIN_USD = D(15)     # или с такого минимума вывода HTX


def accum_goal(qty, cost, bid, pct, fee_q, need_qty, share):
    """Партия в $, которую при наценке этой уже выгодно вывести (те же условия, что batch_pays), — только если вывод
    дорогой, иначе 0. fee_q — все комиссии в монетах, need_qty — минимум вывода HTX с комиссией."""
    if qty <= 0 or cost <= 0 or bid <= 0:
        return D(0)
    goal, gain, fees = D(0), qty * bid / cost - 1, D(fee_q or 0) * bid
    if fees >= ACCUM_FEE_USD and gain > 0:
        goal = fees * (100 + share) / (gain * share) if share > 0 else D(10) ** 9
        over = gain - (D(str(pct)) - D("0.05")) / 100
        if over > 0:
            goal = min(goal, fees / over)
    low = D(need_qty or 0) * cost / qty
    return max(goal, low) if low >= ACCUM_MIN_USD else goal


def accum_small(qty, cost, bid, pct, fee_q, need_qty, share):
    """Вместе с накопленным это меньше accum_from % выгодной для вывода партии — крошки не берём. 0 — берём, иначе её сумма, $."""
    v = arb.get("accum_from", 50)
    goal = accum_goal(qty, cost, bid, pct, fee_q, need_qty, share)
    return goal if cost < goal * min(max(D(str(50 if v is None else v)), D(0)), D(100)) / 100 else D(0)


def batch_pays(qty, cost, ratio, pct, fees_usd, bid, share):
    """Партии хватает на комиссии: чистыми остаётся процент монеты или комиссии ≤ share % прибыли.
    ratio — стоимость на Gate к закупке на момент покупки: упала цена позже — достаточную партию не держим."""
    if cost <= 0:
        return False
    r = max(D(ratio or 0), D(qty) * D(bid) / cost)
    left = (r - 1) * cost - fees_usd
    return (left / cost * 100 >= D(str(pct)) - D("0.05")
            or (left > 0 and fees_usd <= left * share / 100))


def _mix(r0, c0, r1, c1):
    """Средняя наценка двух партий (по закупке); у одной неизвестна — берём известную."""
    if not r0 or c0 <= 0:
        return r1
    if not r1 or c1 <= 0:
        return r0
    return str((D(r0) * c0 + D(r1) * c1) / (c0 + c1))


def _note_buy(d, qty, cost, bid, pct):
    """Запоминает наценку и процент купленного (вызывать ДО прибавления к unw_*)."""
    c0 = _dd(d, "unw_cost")
    if cost > 0:
        d["unw_ratio"] = _mix(d.get("unw_ratio"), c0, str(D(qty) * D(bid) / cost), cost)
        d["unw_pct"] = float(pct) if c0 <= 0 or d.get("unw_pct") is None else min(d["unw_pct"], float(pct))


def _carry_rec(d):
    return {"qty": d["unw_qty"], "cost": d["unw_cost"], "ratio": d.get("unw_ratio"), "pct": d.get("unw_pct")}


STALE_SEC = 60  # столько после своей покупки / вывода не верим балансу HTX, если он расходится с учётом


def _carry_fresh(coin):
    """Накопленное пополнилось только что: баланс HTX мог его ещё не показать."""
    return time.time() - ((arb.get("carry", {}).get(coin) or {}).get("t") or 0) < STALE_SEC


def _carry_put(coin, rec):
    """Кладёт партию в накопленное. Пока она была в сделке, туда могли попасть исполнения заявки — складываем."""
    old = arb.setdefault("carry", {}).get(coin)
    if old and D(old["qty"]) > 0:
        rec["ratio"] = _mix(old.get("ratio"), D(old["cost"]), rec.get("ratio"), D(rec["cost"]))
        rec["pct"] = min((x for x in (old.get("pct"), rec.get("pct")) if x is not None), default=None)
        rec["qty"], rec["cost"] = str(D(old["qty"]) + D(rec["qty"])), str(D(old["cost"]) + D(rec["cost"]))
    arb["carry"][coin] = rec


FEE_NEGLIGIBLE_PCT = D("0.1")  # пока покупка идёт: вывод частями, только если комиссия ≤ 0.1% партии
FEE_SANE_PCT = D("10")          # после покупки: выводим всё, если комиссия не съедает > 10% партии


SELL_MIN_X = D("1.15")  # запас к минимальному ордеру биржи продажи: цена, пока монеты едут, может упасть


def _too_small_to_sell(d, bid):
    """Партию на бирже продажи продать не дадут: она меньше минимального ордера (CORE 27–28.12: 8 партий по 1–2.5$ застряли
    на Gate, где минимум 3$). Такую копим на HTX. Покупки на самой BingX не касается: там копить негде."""
    low = D(d.get("sell_min") or 0) * SELL_MIN_X
    return not is_bx(d) and low > 0 and (_dd(d, "unw_qty") - D(d.get("wd_fee") or 0)) * D(str(bid)) < low


def _buy_too_small(d, qty, bid):
    """Покупать qty нет смысла: вместе с уже купленным (не выведенным) не наберётся на минимальный ордер биржи продажи.
    Для BingX тоже: там копить негде, мелочь сразу уехала бы и застряла."""
    low = D(d.get("sell_min") or 0) * SELL_MIN_X
    return low > 0 and (_dd(d, "unw_qty") + qty * D("0.997") - D(d.get("wd_fee") or 0)) * D(str(bid)) < low


def _worth_withdrawing(d, gate_bid, final=False):
    """Процент выгоды проверяется ПРИ ПОКУПКЕ (с учётом комиссии вывода). После покупки
    условия по % нет — монеты выводим, чтобы продать по той выгоде, что есть:
      * пока покупка идёт (final=False) — частями, только если комиссия мизерная (иначе
        платили бы её за каждую мелкую партию, а покупка рассчитана на один вывод);
      * покупка закончилась (final=True) — всё разом, если партии хватает на комиссии (batch_pays);
        иначе копим на HTX. BingX (копить там негде) — если комиссия ≤ FEE_SANE_PCT партии."""
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    # Пока покупка идёт — частями от batch_usd; после покупки — любой объём, который
    # HTX даст вывести (выгодность с комиссией уже проверена при покупке).
    if unw_q <= 0 or unw_c < (D(1) if final else D(arb["batch_usd"])):
        return False
    if final and unw_q - D(d.get("wd_fee") or 0) < D(d.get("wd_min") or 0):
        return False
    if D(str(gate_bid)) > 0 and _too_small_to_sell(d, gate_bid):
        return False
    if d.get("wd_fee") is None:  # сделка из старой версии
        return unw_c >= D(d.get("min_batch") or arb["batch_usd"])
    bid = D(str(gate_bid))
    fee_usd = D(d["wd_fee"]) * (bid if bid > 0 else unw_c / unw_q) + D(d.get("gas_usd") or 0)
    if final and d.get("by_test"):
        return True  # проверяем зачисление на Bybit — отправляем, даже если комиссия заметна
    if final and not is_bx(d):
        pct = d["unw_pct"] if d.get("unw_pct") is not None else d["cfg"].get("pct") or 0
        return batch_pays(unw_q, unw_c, d.get("unw_ratio"), pct, fee_usd, bid, wd_share(d["cfg"].get("net")))
    limit = FEE_SANE_PCT if final else FEE_NEGLIGIBLE_PCT
    return fee_usd <= unw_c * limit / 100


def hold_reason(d, bid):
    """Почему накопленное на HTX пока не выводим и до какой суммы копим."""
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    fee = D(d.get("wd_fee") or 0) * bid + D(d.get("gas_usd") or 0)
    pct = D(str(d["unw_pct"] if d.get("unw_pct") is not None else d["cfg"].get("pct") or 0))
    over = max(D(d.get("unw_ratio") or 0), unw_q * bid / unw_c) - 1 - pct / 100
    small = _too_small_to_sell(d, bid)
    goal = max(fee / over if over > 0 else D(0), (D(d.get("wd_min") or 0) + D(d.get("wd_fee") or 0)) * bid,
               D(d.get("sell_min") or 0) * SELL_MIN_X + D("0.5") if small else D(0))
    why = ("меньше минимума вывода HTX" if unw_q - D(d.get("wd_fee") or 0) < D(d.get("wd_min") or 0) else
           f"меньше минимального ордера биржи продажи ({fmt(D(d['sell_min']))}$)" if small else
           f"комиссии вывода и сети ~{fee:.2f}$ съедят твои {fmt(pct)}%")
    return why + (f"; выведу, когда накоплю ~{goal:.0f}$" if goal > unw_c else "")


@by_coin
async def _venue_bid(coin):
    """Лучший покупатель там, где монету будем продавать."""
    return (await gate_depth(gsym(coin)))[0][0][0]


@by_coin
async def _venue_bids(coin):
    return (await gate_depth(gsym(coin)))[0]


# ---------- продажа накопленного прямо на HTX ----------
#
# Пока партия мала для вывода, на её монеты стоит ордер на продажу на HTX по цене лучшего покупателя Gate, но не ниже
# закупки с комиссиями HTX: купят — выгода без комиссии вывода. Монеты под ордером заморожены, поэтому всё, что забирает
# накопленное (новая сделка, вывод), сначала снимает ордер через _carry_unsell и дочитывает исполнения.

HTX_TRADE_FEE = D("0.002")
CSELL_POLL_SEC = 5
CSELL_MOVE = D("0.002")   # цена Gate сдвинулась хотя бы на столько — переставляем
CSELL_MIN_SEC = 15        # и не чаще (если не дешевеет)
CSELL_HAND_SEC = 60       # ордер снят руками: столько ждём (вдруг монеты нужны самому), потом ставим снова
_csell_locks = {}


def _csell():
    return arb.setdefault("carry_sell", {})


def _csell_lock(coin):
    return _csell_locks.setdefault((id(asyncio.get_running_loop()), coin), asyncio.Lock())


def _csell_note(coin):
    return arb.setdefault("carry_notes", {}).setdefault(coin, {"t": time.time(), "mute": False})


def _csell_left(coin):
    o = _csell().get(coin)
    return D(o["qty"]) - D(o["filled"]) if o else D(0)


def _csell_account(coin, o, filled, cash):
    """Новые исполнения: монеты и их закупка уходят из накопленного, выгода копится до одного сообщения."""
    dq, dc = filled - D(o["filled"]), (cash - D(o["cash"])) * (1 - HTX_TRADE_FEE)
    if dq <= 0:
        return
    o["filled"], o["cash"] = str(filled), str(cash)
    c = arb.get("carry", {}).get(coin)
    cost = D(o["unit"]) * dq
    if c and D(c["qty"]) > 0:
        q = D(c["qty"])
        left = max(q - dq, D(0))
        if left <= q * D("0.01"):  # комиссия покупки берётся монетами: учтённых чуть больше, чем было на HTX
            left = D(0)
        cost = D(c["cost"]) * (q - left) / q
        c["qty"], c["cost"] = str(left), str(D(c["cost"]) - cost)
        if left <= 0:
            arb["carry"].pop(coin, None)
    x = arb.setdefault("carry_sold", {}).setdefault(coin, {"t": time.time(), "q": "0", "cash": "0", "cost": "0"})
    x["q"], x["cash"], x["cost"] = str(D(x["q"]) + dq), str(D(x["cash"]) + dc), str(D(x["cost"]) + cost)
    _dl_add("fill", lambda: {"c": coin, "ev": "htx_sell", "q": float(dq), "usd": float(dc), "cost": float(cost)})


async def _csell_report(coin, final=False):
    """Итог продажи на HTX — одним сообщением: когда продано всё, остаток уходит на вывод или прошёл час."""
    x = arb.get("carry_sold", {}).get(coin)
    if not x or (not final and coin in arb.get("carry", {}) and time.time() - x["t"] < 3600):
        return
    arb["carry_sold"].pop(coin)
    q, cash, cost = D(x["q"]), D(x["cash"]), D(x["cost"])
    if cash < 1:
        return
    hist = arb.setdefault("history", [])
    hist.append({"t": time.time(), "coin": coin, "cost": str(cost), "proceeds": str(cash), "gas": "0"})
    del hist[:-500]
    if abs(cash - cost) < NOTE_MIN_USD:
        return  # мелочь — только в отчёте
    left = arb.get("carry", {}).get(coin)
    await notify(f"🏁 <b>{coin}</b>: накопленное продано прямо на HTX, без вывода — {fmt(q)} шт. за {fmt(cash)}$ "
                 f"(куплено за {fmt(cost)}$).\nИтог: <b>{cash - cost:+.2f}$</b> ({((cash / cost - 1) * 100 if cost else 0):+.2f}%)"
                 + (f"\nНа HTX осталось {fmt(D(left['qty']))} шт." if left else ""))


async def _csell_sync(coin):
    """Состояние ордера по HTX. Возвращает его, пока он стоит (или неизвестен), иначе None."""
    o = _csell().get(coin)
    if not o:
        return None
    if not o.get("id"):  # ответ на постановку не дошёл — ищем по нашему номеру (и по номеру повтора)
        for cid in (o["cid"], o["cid"][:40] + "r"):
            try:
                x = await htx_req("GET", "/v1/order/orders/getClientOrder", {"clientOrderId": cid})
            except ExchangeError as e:
                if _is_net_error(e):
                    raise
                x = None
            if x and x.get("id"):
                o["id"] = str(x["id"])
                if x.get("price"):
                    o["price"] = str(D(str(x["price"])))
                break
        else:
            if time.time() - o["placed"] < 60:
                return o
            _csell().pop(coin, None)
            return None
    st = await htx_order(o["id"])
    _csell_account(coin, o, st["filled"], st["cash"])
    if st["state"] not in HTX_FINAL:
        return o
    _csell().pop(coin, None)
    c = arb.get("carry", {}).get(coin)
    if c:
        c["t"] = time.time()  # монеты разморозились только что: баланс HTX может отставать
    if st["state"] != "filled" and not o.get("mine"):
        _csell_note(coin)["again_at"] = time.time() + CSELL_HAND_SEC
        await note_once("csellhand", f"ℹ️ <b>{coin}</b>: ордер на продажу снят вручную — через минуту поставлю снова (и по другим монетам, что "
                                     f"копятся, тоже). Совсем не продавать их на HTX: /arb_set htxsell off", every=3600)
    return None


async def _csell_cancel(coin):
    """Снять ордер (под замком монеты). True — ордера больше нет и исполнения учтены."""
    o = _csell().get(coin)
    if not o:
        return True
    o["mine"] = True
    await save()
    if not await _csell_sync(coin):
        return True
    if not o.get("id"):
        return False
    await htx_cancel(o["id"])
    for _ in range(6):
        if not await _csell_sync(coin):
            return True
        await asyncio.sleep(1)
    return False


async def _carry_unsell(coin):
    """Освобождает накопленное от ордера на HTX. False — HTX не подтвердила снятие: монеты пока трогать нельзя."""
    if coin not in _csell():
        lock = _csell_lock(coin)
        if not lock.locked():
            return True
    async with _csell_lock(coin):
        try:
            ok = await _csell_cancel(coin)
        except Exception as e:
            print(f"[arb] {coin}: не снял ордер на HTX: {_err(e)[:120]}", flush=True)
            ok = False
        await save()
        return ok


def _csell_wanted(coin):
    c, cfg = arb.get("carry", {}).get(coin), arb["coins"].get(coin)
    # Продажа накопленного идёт и при выключенном автоарбитраже (/arb off): выключаются покупки, а не продажи.
    return bool(c and cfg and D(c["cost"]) >= 1 and arb.get("carry_htx_sell", True) and not arb["dry_run"]
                and not halted() and coin not in deals and (arb.get("carry_notes", {}).get(coin) or {}).get("again_at", 0) <= time.time()
                and not _in_rescue(coin, cfg))


def carry_sell_again():
    """/arb on: ордера на продажу накопленного — снова и сразу. Возвращает монеты, по которым они встанут."""
    for n in arb.get("carry_notes", {}).values():
        n.pop("again_at", None)
        n.pop("nosell", None)
    _csell_fail.clear()
    return sorted(c for c in arb.get("carry", {}) if _csell_wanted(c))


@by_coin
async def _csell_step(coin):
    async with _csell_lock(coin):
        o = await _csell_sync(coin)
        if o is None:
            await _csell_report(coin)
        if not _csell_wanted(coin):
            if o:
                await _csell_cancel(coin)
            return
        if (o and not o.get("id")) or _stopping["on"]:
            return
        cfg, c = arb["coins"][coin], arb["carry"][coin]
        pair, hc = hsym(coin, cfg), hcoin(coin, cfg)
        info = await htx_symbol(pair)
        gbids, _ = await gate_depth(gsym(coin))
        if not gbids:
            return
        unit = D(c["cost"]) / D(c["qty"])
        # Не ниже закупки: комиссия HTX и с покупки (монетами), и с этой продажи.
        floor = round_up(unit / (1 - HTX_TRADE_FEE) ** 2, info["tick"])
        price = max(round_down(gbids[0][0], info["tick"]), floor)
        if _csell_zero(coin):  # «Продать в ноль»: отбить закупку и комиссии HTX, лишь бы ушло
            bid = _amb_orders().get(coin)
            price = max(floor, D(bid["price"]) + info["tick"]) if bid else floor  # своей же заявке 🎣 не продаём
        free, _ = await htx_balance(hc)
        left = _csell_left(coin)
        want = clamp_qty(info, round_down(min(D(c["qty"]), free + left), info["step"]), price, side="sell")
        if o:
            cur, age = D(o["price"]), time.time() - o["placed"]
            more = (want - left) * price >= max(info["min_value"], left * price * D("0.05"))
            moved = abs(price / cur - 1) >= CSELL_MOVE
            if not (more or moved) or age < (CSELL_POLL_SEC if price < cur else CSELL_MIN_SEC):
                return
            if not await _csell_cancel(coin):
                return
            return  # поставим на следующем шаге — по свежему балансу
        if want <= 0 or want < info["min_qty"] or want * price < info["min_value"]:
            return
        if not _csell_wanted(coin) or _stopping["on"]:
            return  # пока спрашивали биржи, монеты забрала сделка
        cid = "csl" + uuid.uuid4().hex[:20]
        o = _csell()[coin] = {"id": None, "cid": cid, "price": str(price), "qty": str(want), "filled": "0", "cash": "0",
                              "unit": str(unit), "placed": time.time()}
        await save()
        sent = {}
        try:
            o["id"] = await htx_place(pair, "sell-limit", want, price, client_id=cid, out=sent)
        except ExchangeError as e:
            if not _is_net_error(e):
                _csell().pop(coin, None)  # биржа явно отказала — ордера нет
                _csell_fail[coin] = time.time()
            raise
        if sent.get("price") is not None:
            o["price"] = str(sent["price"])
        await save()


def _csell_zero(coin):
    return (arb.get("carry_notes", {}).get(coin) or {}).get("sell") == "zero"


async def carry_mode(coin, zero):
    """Кнопки «Продать в ноль» / «По цене Gate»: по какой цене стоять на HTX с этой партией."""
    n = _csell_note(coin)
    n.pop("again_at", None)
    if zero:
        n["sell"] = "zero"
    else:
        n.pop("sell", None)
    _csell_fail.pop(coin, None)
    await save()
    if coin in _csell():
        _csell()[coin]["placed"] = 0  # переставить сразу


def carry_now(coin, hbids):
    """Продажа накопленного покупателям HTX прямо сейчас: (получим $, итог $, цена последнего покупателя, сколько не купят)."""
    c = arb["carry"][coin]
    left, got, last = D(c["qty"]) * (1 - HTX_TRADE_FEE), D(0), None
    for p, q in _without_my_bid(coin, hbids):
        take = min(left, q)
        if take <= 0:
            break
        got, left, last = got + take * p, left - take, p
    total = D(c["qty"]) * (1 - HTX_TRADE_FEE)
    got *= 1 - HTX_TRADE_FEE
    return got, got - D(c["cost"]) * (total - left) / total, last, left


async def carry_sell_now(coin, limit):
    """«Продать по текущей»: накопленное — покупателям HTX не дешевле limit, остаток остаётся копиться. Возвращает, почему не вышло."""
    cfg = arb["coins"].get(coin) or {}
    if arb["dry_run"]:
        return "включён тестовый режим"
    if coin in _amb_orders():
        await _amb_cancel(coin, "продажа накопленного по кнопке")
        if coin in _amb_orders():
            return "HTX ещё не сняла заявку 🎣, нажми через минуту"  # иначе продали бы сами себе
    async with _csell_lock(coin):
        if not await _csell_cancel(coin):
            return "HTX ещё не сняла прежний ордер, нажми через минуту"
        c = arb.get("carry", {}).get(coin)
        if not c:
            return None if (arb.get("carry_sold") or {}).get(coin) else "этой партии на HTX уже нет"
        info = await htx_symbol(hsym(coin, cfg))
        for _ in range(6):  # монеты из-под снятого ордера размораживаются не мгновенно
            free, _x = await htx_balance(hcoin(coin, cfg))
            if free >= D(c["qty"]) * D("0.99"):
                break
            await asyncio.sleep(1)
        qty = clamp_qty(info, round_down(min(D(c["qty"]), free), info["step"]), limit, side="sell")
        if qty <= 0 or qty < info["min_qty"] or qty * limit < info["min_value"]:
            return f"партия меньше минимального ордера HTX ({fmt(info['min_value'])}$)"
        if coin in deals or arb.get("carry", {}).get(coin) is not c or _stopping["on"]:
            return "по монете началась сделка, она заберёт накопленное"
        cid = "csn" + uuid.uuid4().hex[:20]
        o = _csell()[coin] = {"id": None, "cid": cid, "price": str(limit), "qty": str(qty), "filled": "0", "cash": "0", "mine": True,
                              "unit": str(D(c["cost"]) / D(c["qty"])), "placed": time.time()}
        await save()
        try:
            o["id"] = await htx_place(hsym(coin, cfg), "sell-ioc", qty, limit, client_id=cid)
        except ExchangeError as e:
            if not _is_net_error(e):
                _csell().pop(coin, None)
                await save()
                return f"HTX не приняла ордер: {_err(e)[:150]}"
        except Exception:
            pass  # ответ потерялся — найдём ордер по своему номеру ниже
        for _ in range(8):
            try:
                if not await _csell_sync(coin):
                    break
            except Exception as e:
                print(f"[arb] {coin}: продажа по текущей, жду итог: {_err(e)[:100]}", flush=True)
            await asyncio.sleep(1)
        await save()
        if coin in _csell():
            return "HTX не ответила, чем закончилась продажа. Уточню сам и напишу итог"
        if D(o["filled"]) <= 0:
            return "покупатели ушли, по этой цене никто не купил. Монеты на месте"
    await _csell_report(coin, final=True)
    return None


_csell_fail = {}  # монета → когда HTX отказала в ордере: повтор не раньше чем через 5 мин.


async def carry_sell_loop():
    async def one(coin):
        try:
            await _csell_step(coin)
        except Exception as e:
            print(f"[arb] продажа накопленного {coin} на HTX: {_err(e)[:150]}", flush=True)
    while True:
        await asyncio.sleep(CSELL_POLL_SEC)
        try:
            if store["loaded"]:
                todo = set(_csell()) | set(arb.get("carry_sold") or {}) | {c for c in arb.get("carry", {}) if _csell_wanted(c)}
                await asyncio.gather(*[one(c) for c in todo if time.time() - _csell_fail.get(c, 0) > 300])
        except Exception as e:
            print(f"[arb] продажа накопленного на HTX: {_err(e)[:150]}", flush=True)


def _signed(x):
    return f"{'+' if x >= 0 else '−'}{abs(x):.2f}$"


def _carry_out_profit(q, cost, gbids, fee, gas):
    """Сколько принесут сейчас вывод и продажа по стакану покупателей: после комиссий вывода, сети и торговой."""
    left, got = q * (1 - HTX_TRADE_FEE) - D(fee or 0), D(0)
    for p, n in gbids:
        take = min(max(left, D(0)), n)
        got += take * p
        left -= take
        if left <= 0:
            break
    return got * (1 - HTX_TRADE_FEE) - D(gas or 0) - cost


async def _carry_offer(coin, q, cost, gbids, fee, gas, hush=False):
    """К сообщению «не вывожу, коплю»: (что будет с продажей на HTX и с выводом, кнопки)."""
    rows, text, cfg = [], "", arb["coins"].get(coin)
    try:
        if cfg and gbids and q > 0 and not arb["dry_run"]:
            info = await htx_symbol(hsym(coin, cfg))
            price = max(round_down(gbids[0][0], info["tick"]), round_up(cost / q / (1 - HTX_TRADE_FEE) ** 2, info["tick"]))
            if arb.get("carry_htx_sell", True) \
                    and q * price >= info["min_value"]:
                o = _csell().get(coin)
                price = D(o["price"]) if o else price
                gain = q * (1 - HTX_TRADE_FEE) * price * (1 - HTX_TRADE_FEE) - cost
                text += (f"\n🏷 Продаю на HTX по {fmt(price)}"
                         + (" (цена Gate)" if price <= gbids[0][0] * D("1.002") else " (Gate сейчас ниже закупки — в убыток не продаю)")
                         + f": купят всё — ~{_signed(gain)}")
            if fee is not None:
                out = _carry_out_profit(q, cost, gbids, fee, gas)
                text += f"\n🚚 Вывести сейчас и продать на {'Bybit' if venue_of(coin) == 'bybit' else 'Gate'}: ~{_signed(out)} после всех комиссий"
                rows.append([InlineKeyboardButton(text=f"🚚 Вывести всё равно и продать (~{_signed(out)})", callback_data=f"arbwd:{coin}")])
    except Exception as e:
        print(f"[arb] {coin}: не посчитал выгоду накопленного: {_err(e)[:120]}", flush=True)
    if hush:
        rows.append([InlineKeyboardButton(text="🔕 Не напоминать", callback_data=f"arbhush:{coin}")])
    return text, (InlineKeyboardMarkup(inline_keyboard=rows) if rows else None)


@router.callback_query(F.data.startswith("arbwd:"))
async def cb_carry_withdraw(callback: types.CallbackQuery):
    """«🚚 Вывести всё равно и продать»: накопленное уходит с HTX, не дожидаясь выгодной партии."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    coin = callback.data.split(":", 1)[1]
    cfg = arb["coins"].get(coin)
    why = ("данные ещё не прочитаны — попробуй позже" if not store["loaded"] else
           HALT_WHY if halted() else
           "включён тестовый режим (/arb on)" if arb["dry_run"] else
           "по монете уже идёт сделка — она заберёт накопленное" if coin in deals else
           "этой партии на HTX уже нет" if coin not in arb.get("carry", {}) else
           "монеты нет в списке автоарбитража — верни через /arb_add" if not cfg else None)
    if why:
        await callback.answer(f"{coin}: {why}", show_alert=True)
        return
    await callback.answer(f"🚚 {coin}: вывожу")
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    if coin in _amb_orders():
        await _amb_cancel(coin, "вывод по кнопке")
    why = await flush_carry(coin, cfg, force=True)
    await save()
    if why:
        await notify(f"⚠️ <b>{coin}</b>: не вывел — {html.escape(why)}.")


CARRY_REMIND_SEC = 24 * 3600  # напоминание о монете, которая копится на HTX: не чаще раза в сутки


async def carry_reminders():
    """Раз в сутки — о каждой монете, которая висит на HTX накопленной: почему не выводится и сколько за неё дадут
    сейчас. Кнопка под сообщением отключает напоминания, пока эта партия не уйдёт с HTX."""
    notes, carry = arb.setdefault("carry_notes", {}), arb.get("carry", {})
    for c, n in list(notes.items()):
        # Запись на миг пропадает, пока flush_carry её проверяет, — партия ушла, если её нет 3 проверки подряд.
        n["gone"] = 0 if c in carry or c in deals else n.get("gone", 0) + 1
        if n["gone"] >= 3:
            notes.pop(c)  # о следующей партии напомним заново
    for coin, v in list(carry.items()):
        if coin in deals or D(v["cost"]) < 1:
            continue
        n = notes.setdefault(coin, {"t": time.time(), "mute": False})
        if n["mute"] or time.time() - n["t"] < CARRY_REMIND_SEC:
            continue
        q, cost, cfg = D(v["qty"]), D(v["cost"]), arb["coins"].get(coin)
        try:
            free, frozen = await htx_balance(hcoin(coin, cfg or {}))
            if free + frozen <= 0:
                continue  # продал или вывел сам — запись уберёт flush_carry
            gbids = await _venue_bids(coin)
            bid, fee, gas = gbids[0][0], None, 0
            if cfg is None:
                why = "монеты нет в списке автоарбитража, сам я её не выведу — верни через /arb_add или продай"
            else:
                res = await resolve_coin(coin, cfg)
                d = {"cfg": cfg, "unw_qty": str(q), "unw_cost": str(cost), "unw_ratio": v.get("ratio"),
                     "unw_pct": v.get("pct"), "wd_fee": str(res["htx_fee"]), "wd_min": str(res["htx_min_withdraw"]),
                     "gas_usd": str(res.get("gas_usd") or 0)}
                if res["htx_withdraw_ok"] and res["gate_deposit_ok"]:
                    fee, gas = res["htx_fee"], res.get("gas_usd")
                if not res["htx_withdraw_ok"] or not res["gate_deposit_ok"]:
                    why = "вывод с HTX или депозит на Gate сейчас закрыт"
                elif _worth_withdrawing(d, bid, final=True):
                    why = "на вывод уже хватает — выведу, как только снимется заявка или пауза по монете"
                else:
                    why = hold_reason(d, bid)
            more, kb = await _carry_offer(coin, min(q, free + frozen), cost, gbids, fee, gas, hush=True)
        except Exception as e:
            print(f"[arb] напоминание {coin}: {_err(e)[:120]}", flush=True)
            continue  # нет связи — на следующем круге
        n["t"] = time.time()
        now = q * bid
        await notify(f"⏰ <b>{coin}</b>: на HTX висит {fmt(q)} шт., куплено на {cost:.2f}$, на {'Bybit' if venue_of(coin) == 'bybit' else 'Gate'} сейчас "
                     f"~{now:.2f}$ ({(now / cost - 1) * 100:+.1f}%, до комиссий).\nНе вывожу: {why}.{more}", kb=kb)
        await save()


async def carry_remind_loop():
    while True:
        await asyncio.sleep(60)
        try:
            if store["loaded"] and not arb["dry_run"]:
                await carry_reminders()
        except Exception as e:
            print(f"[arb] напоминания о накопленном: {_err(e)[:150]}", flush=True)


@router.callback_query(F.data.startswith("arbhush:"))
async def cb_carry_hush(callback: types.CallbackQuery):
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    coin = callback.data.split(":", 1)[1]
    arb.setdefault("carry_notes", {}).setdefault(coin, {"t": time.time()})["mute"] = True
    await save()
    await callback.answer(f"🔕 {coin}: больше не напоминаю, пока эта партия не уйдёт с HTX")
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass


_carry_tried = {}


@by_coin
async def flush_carry(coin, cfg, force=False):
    """Накопленное на HTX выводим сами, как только партии хватает на все комиссии (batch_pays), —
    не дожидаясь следующей сделки по монете. force — кнопка «Вывести всё равно»; тогда возвращает, почему не вышло."""
    if (not force and time.time() - _carry_tried.get(coin, 0) < 300) or arb["dry_run"]:
        return
    _carry_tried[coin] = time.time()
    try:
        # Монет на HTX нет (вывели или продали руками, запись устарела) — выводить нечего:
        # запись убираем молча, без проверок сетей и без сообщений.
        free, _ = await htx_balance(hcoin(coin, cfg))
        selling = coin in _csell()  # монеты заморожены ордером на HTX — по свободному балансу о них не судим
        if selling or (force and _carry_fresh(coin)):
            pass
        elif _carry_fresh(coin) and free < D(arb["carry"][coin]["qty"]) * D("0.99"):
            _carry_tried[coin] = time.time() - 290  # HTX ещё не показала купленное — через 10 сек. снова
            return
        elif free <= 0:
            arb.get("carry", {}).pop(coin, None)
            await save()
            return "монет на HTX уже нет"
        res = await resolve_coin(coin, cfg)
        if not res["htx_withdraw_ok"] or not res["gate_deposit_ok"]:
            return "вывод с HTX или депозит на бирже продажи сейчас закрыт"
        gbids, _ = await gate_depth(gsym(coin))
        if not gbids:
            return "на бирже продажи нет покупателей"
        c = arb.get("carry", {}).get(coin)
        if not c:
            return "этой партии на HTX уже нет"
        if D(c["qty"]) * (1 - HTX_TRADE_FEE) - D(res["htx_fee"]) < D(res["htx_min_withdraw"]):
            if force:
                return f"меньше минимума вывода HTX ({fmt(res['htx_min_withdraw'])} шт. + комиссия {fmt(res['htx_fee'])})"
        d = new_deal(coin, cfg, res)
        d["wd_fee"] = str(res["htx_fee"])
        d["wd_min"], d["sell_min"] = str(res["htx_min_withdraw"]), str(res.get("sell_min") or 0)
        d["gas_usd"] = str(res.get("gas_usd") or 0)
        d["buying"] = False
        if selling and not force and not _worth_withdrawing(
                dict(d, unw_qty=c["qty"], unw_cost=c["cost"], unw_ratio=c.get("ratio"), unw_pct=c.get("pct")), gbids[0][0], final=True):
            return  # выводить рано — ордер на HTX не трогаем
        if coin in deals:
            return "по монете началась сделка — накопленное заберёт она"  # пока шли проверки, по монете началась сделка — накопленное заберёт она
        await _take_carry(d)
        if coin in deals or _dd(d, "unw_qty") <= 0:
            if _dd(d, "unw_qty") > 0:
                _carry_put(coin, _carry_rec(d))
            return "монеты сейчас заняты (HTX не сняла ордер или началась сделка) — нажми ещё раз через минуту"
        bid = gbids[0][0]
        if not force and not _worth_withdrawing(d, bid, final=True):
            # комиссия всё ещё заметна — кладём обратно и ждём следующей сделки
            if _dd(d, "unw_qty") > 0:
                _carry_put(coin, _carry_rec(d))
            return
        d["from_carry"] = True  # сообщение одно — «📤» при самом выводе
        deals[coin] = d
        try:
            await withdraw_batch(d)
        except Exception:
            # Сбой посреди вывода: сделку без работающего цикла не оставляем (монета зависла бы до рестарта).
            if d["batches"] or d.get("wd_retry_at"):
                spawn(run_deal(d))  # вывод подан / ждёт подтверждения депозита — цикл сделки доведёт
            else:
                if _dd(d, "unw_qty") > 0:
                    _carry_put(coin, _carry_rec(d))
                deals.pop(coin, None)
            await save()
            raise
        if _dd(d, "unw_qty") > 0 and not d["batches"] and not d.get("wd_retry_at"):
            # HTX не принял (меньше минимума вывода и т.п.) — монеты остаются отложенными
            _carry_put(coin, _carry_rec(d))
            deals.pop(coin, None)
            await save()
            return "HTX не приняла вывод такой суммы"
        await save()
        spawn(run_deal(d))
        await _csell_report(coin, final=True)
    except Exception as e:
        if _is_net_error(e):
            return "нет связи с биржей, попробуй ещё раз"  # сами — через 5 мин.
        await note_once(f"carry:{coin}", f"⚠️ <b>{coin}</b>: не вывел отложенные монеты: "
                                         f"<code>{html.escape(_err(e))}</code>", every=DAILY)


async def _take_carry(d):
    """Новая сделка забирает монеты, оставшиеся на HTX от прошлой (не больше, чем есть)."""
    if not await _carry_unsell(d["coin"]):
        return  # монеты ещё под ордером на HTX — остаются накопленными
    c = arb.get("carry", {}).pop(d["coin"], None)
    if not c:
        return
    q, cost = D(c["qty"]), D(c["cost"])
    try:
        free, _ = await htx_balance(hcoin(d["coin"], d["cfg"]))
    except Exception:
        free = q
    if free < q:
        if time.time() - (c.get("t") or 0) < STALE_SEC and free < q * D("0.99"):
            free = q  # куплено только что, баланс HTX ещё старый — верим учёту
            d["buy_at"] = c["t"]
        cost, q = (cost * free / q if q > 0 else D(0)), free
    if q > 0:
        d["unw_ratio"], d["unw_pct"] = c.get("ratio"), c.get("pct")
        _add(d, "unw_qty", q)
        _add(d, "unw_cost", cost)


def rescues_for(d):
    return [r for r in rescues if r.get("sell_coin") == d["coin"]]


async def _stop_buying(d, why):
    if is_bx(d):
        await bx_stop_buying(d, why)
        return
    await _cancel_order(d)
    d["buying"] = False
    if _dd(d, "bought_qty") <= 0:
        why_not[d["coin"]] = (time.time(), f"сделка закончилась без покупки: {why}")  # видно в /arb
    if _dd(d, "unw_qty") > 0:
        try:
            await _absorb_htx_rest(d)
        except Exception:
            pass
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    if unw_q > 0:
        try:
            gbids, _ = await gate_depth(gsym(d['coin']))
            mbid = gbids[0][0] if gbids else D(0)
        except Exception:
            mbid = D(0)
        if d.get("wd_try") or _worth_withdrawing(d, mbid, final=True):  # wd_try — вывод, возможно, уже ушёл
            n_before = len(d["batches"])
            try:
                await withdraw_batch(d)
            except Exception:
                if _dd(d, "unw_qty") > 0 and not d.get("wd_retry_at"):
                    d["wd_retry_at"] = time.time() + 15  # связь моргнула: купленное ещё на HTX, повторим
                    await save()
                raise
            if _dd(d, "unw_qty") > 0 and len(d["batches"]) == n_before and not d.get("wd_retry_at") and not rescues_for(d):
                # HTX не дал вывести (после торговой комиссии монетами меньше минимума) — не теряем: в отложенные.
                _carry_put(d["coin"], _carry_rec(d))
                d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"
                await save()
        elif unw_c < 1:
            d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"  # пыль после округлений — не откладываем
        else:
            # Комиссии такой партии съедят выгоду — не выводим, копим: следующие покупки добавятся сюда же.
            why_kept = hold_reason(d, mbid)  # до обнуления партии ниже
            more, kb = await _carry_offer(d["coin"], unw_q, unw_c, gbids if mbid else [], d.get("wd_fee"), d.get("gas_usd"))
            _carry_put(d["coin"], _carry_rec(d))
            d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"
            if _dd(d, "bought_qty") <= 0:
                await save()
                return  # в этой сделке ничего не куплено — старый остаток просто лёг обратно, молча
            # Не чаще раза в час на монету: мелкие докупки повторяются часто, а
            # отложенное видно в /arb (📦).
            await note_once(f"carrymsg:{d['coin']}",
                            f"ℹ️ <b>{d['coin']}</b>: покупка закончена ({why}). {fmt(unw_q)} шт. на {fmt(unw_c)}$ "
                            f"коплю на HTX, пока не вывожу: {why_kept}. (Дальше по {d['coin']} об этом — не чаще "
                            f"раза в час, накопленное видно в /arb.){more}", every=3600, kb=kb)
            await save()
            return
    if _dd(d, "bought_qty") > 0:
        print(f"[arb] {d['coin']}: покупка закончена ({why}), всего на {fmt(d['bought_cost'])}$", flush=True)


# ---------- вывод партий ----------

async def _absorb_htx_rest(d):
    """Перед выводом смотрим баланс HTX: всё свободное сверх купленного этой сделкой
    (остатки прошлых сделок и т.п.) уходит тем же выводом — комиссия вывода
    фиксированная, оставлять монеты на потом значит платить её ещё раз. Цена таких
    монет — из отложенных, а без неё — средняя цена этой покупки. Монеты, которые
    сейчас продаёт аварийная продажа на HTX, не трогаем. Возвращает свободный баланс."""
    hc = hcoin(d["coin"], d["cfg"])
    free, _ = await htx_balance(hc)
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    extra = free - unw_q
    if d.get("by_test") and d["cfg"].get("net") == "telos":
        return free  # проверочная сделка через мост: только купленное ею, остальные TLOS на HTX не трогаем
    if d["coin"] in _csell():
        return free  # накопленное ещё под ордером на HTX — его ведёт carry_sell_loop
    if any(time.time() - b["at"] < STALE_SEC for b in d["batches"]):
        return free  # вывели только что: «лишнее» может быть уже ушедшими монетами, баланс ещё старый
    if extra <= 0 or unw_q <= 0 or any(r["coin"] == hc for r in rescues):
        return free
    cost = extra * unw_c / unw_q
    c = arb.get("carry", {}).pop(d["coin"], None)
    if c and D(c["qty"]) > 0:
        cq = min(D(c["qty"]), extra)
        cost = D(c["cost"]) * cq / D(c["qty"]) + (extra - cq) * unw_c / unw_q
        d["unw_ratio"] = _mix(d.get("unw_ratio"), unw_c, c.get("ratio"), D(c["cost"]) * cq / D(c["qty"]))
    _add(d, "unw_qty", extra)
    _add(d, "unw_cost", cost)
    _add(d, "htx_rest", extra)
    return free


WD_RETRY_SEC = 30  # HTX не даёт вывести из-за неподтверждённого депозита — пробуем снова через столько сек.


def _unconfirmed_deposit(err):
    """HTX: «Your withdrawal limit is currently … due to unconfirmed deposits» (dw-withdraw-unsafe-deposit-only)."""
    t = str(err).lower()
    return "unsafe-deposit" in t or "unconfirmed deposit" in t


async def withdraw_batch(d):
    if halted():
        d["wd_retry_at"] = time.time()  # купленное ещё на HTX: после /arb_on выведем
        raise Halted(HALT_WHY)
    if time.time() < d.get("wd_retry_at", 0):
        return  # ждём подтверждения депозита на HTX — повтор по таймеру
    coin, cfg = d["coin"], d["cfg"]
    res = await resolve_coin(coin, cfg)
    hc = hcoin(coin, cfg)
    free = await _absorb_htx_rest(d)
    if free < _dd(d, "unw_qty") * D("0.99") and time.time() - d.get("buy_at", 0) < STALE_SEC \
            and not d.get("wd_try") and not d.get("wd_wait_since"):
        d["wd_retry_at"] = time.time() + 5  # купили только что, HTX ещё не показала монеты — вывели бы не всё
        await save()
        return
    if d.get("wd_wait_since") and free < _dd(d, "unw_qty"):
        # Пока ждали подтверждения депозита, монеты ушли с HTX мимо бота (вывел вручную) — считаем только оставшиеся.
        gone = _dd(d, "unw_qty") - max(free, D(0))
        keep = max(free, D(0)) / _dd(d, "unw_qty")
        d["unw_qty"], d["unw_cost"] = str(max(free, D(0))), str(_dd(d, "unw_cost") * keep)
        d["htx_rest"] = str(min(_dd(d, "htx_rest"), _dd(d, "unw_qty")))
        await notify(f"ℹ️ <b>{coin}</b>: пока ждал подтверждения депозита, {fmt(gone)} шт. ушли с HTX мимо бота "
                     f"(вывел вручную?) — их больше не вывожу" + (f", на HTX осталось {fmt(free)} шт." if free > 0 else "."))
        if _dd(d, "unw_qty") <= 0 or _dd(d, "unw_cost") < 1:
            d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"
            d.pop("wd_retry_at", None)
            d.pop("wd_wait_since", None)
            await save()
            return
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    extra_q = min(_dd(d, "htx_rest"), unw_q)
    base = min(free, unw_q) - res["htx_fee"]
    breakeven = unw_c / unw_q if unw_q > 0 else None
    wid, errors, amount = None, [], D(0)

    async def lost(why):
        """Ответа нет: ушёл вывод или нет — неизвестно. Сделку не закрываем, через 15 сек. спросим историю HTX."""
        print(f"[arb] вывод {coin}: {why} — проверю по истории HTX", flush=True)
        d["wd_retry_at"] = time.time() + 15
        await save()

    t = d.get("wd_try")  # прошлый запрос на вывод остался без ответа (обрыв, 502, перезапуск)
    if t:
        try:
            was_sent = await htx_wd_find(hc, t["t"], t["amount"])
        except Exception as e:
            return await lost(_err(e)[:100])
        if was_sent and not was_sent[1]:
            wid, amount = was_sent[0], D(t["amount"])
        elif not was_sent and time.time() - t["t"] < 60:
            return await lost("в истории пока не видно")
        else:
            d.pop("wd_try")
    if wid is None and _stopping["on"]:
        d["wd_retry_at"] = time.time()
        return
    to_addr = await htx_book_address(hc, res["htx_chain"], wallet_address(cfg["net"])) if wid is None else None
    # HTX часто не отдаёт (или отдаёт неверно) комиссию вывода — при отказе
    # пробуем ещё раз с запасом 1% / 3% / 5%.
    for share in ("1", "0.99", "0.97", "0.95") if wid is None else ():
        amount = round_down(base * D(share), res["htx_withdraw_step"])
        if amount <= 0 or amount < res["htx_min_withdraw"]:
            break
        d["wd_try"] = {"t": time.time(), "amount": str(amount)}  # до запроса: ответ мог потеряться, а вывод — уйти
        await save()
        try:
            with sending(f"вывод {coin} с HTX"):
                wid = await htx_withdraw(to_addr, hc, amount, res["htx_chain"], res["htx_fee"])
            break
        except Exception as e:
            if isinstance(e, ExchangeError) and not _is_net_error(e):
                d.pop("wd_try", None)  # биржа явно отказала
                errors.append(str(e))
                if _unconfirmed_deposit(e):
                    break  # меньшая доля не поможет — лимит из-за депозита, ждём подтверждения
                await asyncio.sleep(1)
                continue
            # Обрыв, таймаут или страница 502 — это не отказ: вывод мог уйти. Меньшую сумму следом не шлём.
            await asyncio.sleep(3)
            try:
                got = await htx_wd_find(hc, d["wd_try"]["t"], amount)
            except Exception:
                got = None
            if not got or got[1]:
                return await lost(_err(e)[:100])
            wid = got[0]
            break
    if wid is None:
        if not errors and amount < res["htx_min_withdraw"]:
            return  # меньше минимума HTX — копим дальше
        if errors and _unconfirmed_deposit(errors[-1]):
            # На аккаунт HTX пришёл депозит (часто наш же USDT на покупку), он ещё не подтверждён — HTX держит
            # купленное на эти деньги. Не продаём в ноль, а пробуем вывести снова каждые WD_RETRY_SEC сек.
            d["wd_retry_at"] = time.time() + WD_RETRY_SEC
            d.setdefault("wd_wait_since", time.time())
            lim = re.search(r"limit is currently\s+\S+\s+([\d.]+)", errors[-1])
            if deal_loud(d):
                await note_once(f"wdwait:{coin}", f"⏳ <b>{coin}</b>: HTX пока не даёт вывести {fmt(amount)} шт.: на аккаунт "
                                                  f"пришёл депозит, он ещё не подтверждён в сети"
                                                  + (f" (сейчас можно вывести {fmt(D(lim.group(1)))} шт.)" if lim else "")
                                                  + f". Пробую вывести снова каждые {WD_RETRY_SEC} сек.", every=1800)
            await save()
            return
        reason = "HTX отклонил заявку на вывод: " + (errors[-1] if errors else "?")
        if errors and "temp-addr" in errors[-1]:
            reason += "\n" + address_book_hint(hc, res["htx_chain"], wallet_address(cfg["net"]))
            remember_address(wallet_address(cfg["net"]), hc, False)
            await save()
        await _batch_failed(d, breakeven, reason)
        return
    # qty партии — сколько РЕАЛЬНО ушло с HTX: по нему считается безубыток.
    d.pop("wd_try", None)
    if d.pop("wd_retry_at", None) and d.get("wd_wait_since"):
        waited = time.time() - d.pop("wd_wait_since")
        if deal_loud(d):
            await notify(f"✅ <b>{coin}</b>: депозит на HTX подтвердился — вывожу (ждал {int(waited // 60)} мин.).")
    d["batches"].append({"id": str(wid), "at": time.time(), "amount": str(amount),
                         "qty": str(amount), "bought": str(unw_q), "cost": str(unw_c), "ok": False, "fwd": False})
    d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"
    await save()
    _dl_add("fill", lambda: {"c": coin, "ev": "wd", "id": d["id"], "q": float(amount), "usd": float(unw_c),
                             "fee": float(res["htx_fee"]), "chain": res["htx_chain"], "net": cfg["net"]})
    was = (f"куплено сейчас {fmt(unw_q - extra_q)} шт. + лежало на HTX {fmt(extra_q)} шт., всего на {fmt(unw_c)}$"
           if extra_q > 0 else f"куплено {fmt(unw_q)} шт. на {fmt(unw_c)}$")
    what = "вывожу накопленное с HTX" if d.pop("from_carry", None) else "вывожу всё с HTX"
    await deal_note(d, f"📤 <b>{coin}</b>: {what} — {fmt(amount)} шт. ({was}; "
                 f"комиссия вывода {fmt(res['htx_fee'])} шт.; безубыток {fmt(unw_c / amount)}) "
                 f"в сети {res['htx_chain']}; проверю через {arb['check_sec']} сек."
                 + (" Ордер на покупку продолжает стоять." if d["order"] else ""))


async def _batch_failed(d, breakeven, reason, qty=None):
    """Вывод не прошёл: покупку прекращаем, монеты сделки на HTX продаём в ноль.
    qty — сколько монет сделки застряло на HTX (продаём не больше, чужое не трогаем)."""
    await _cancel_order(d)
    d["buying"] = False
    stuck = D(qty) if qty is not None else _dd(d, "unw_qty")
    d["unw_qty"] = d["unw_cost"] = d["htx_rest"] = "0"
    r = {"id": uuid.uuid4().hex[:8], "coin": hcoin(d["coin"], d["cfg"]), "symbol": hsym(d["coin"], d["cfg"]),
         "sell_coin": d["coin"], "breakeven": str(breakeven or 0), "reason": reason,
         "qty": str(stuck) if stuck > 0 else None,
         "order_id": None, "price": None, "created": time.time()}
    rescues.append(r)
    await save()
    spawn(run_rescue(r))


async def check_batches(d):
    pending = [b for b in d["batches"] if not b["ok"]]
    if not pending:
        return
    coin = d["coin"]
    for b in pending:
        if time.time() < b["at"] + arb["check_sec"]:
            continue
        free, frozen = await htx_balance(hcoin(coin, d["cfg"]))
        # Свободно сейчас = новые покупки после вывода + то, что НЕ ушло.
        # Отложенные монеты (исполнения заявок после начала сделки) — не эта партия.
        carry_q = D((arb.get("carry", {}).get(coin) or {}).get("qty") or 0)
        stuck = free - _dd(d, "unw_qty") - carry_q
        amount = D(b["amount"])
        be = D(b["cost"]) / D(b["qty"]) if D(b["qty"]) > 0 else D(0)
        seen = None
        if stuck >= amount * D("0.05") and stuck * be >= 1:
            # Баланс HTX бывает старым, а свободные монеты — свежей покупкой. Решает статус самого вывода.
            seen = await htx_wd_find(hcoin(coin, d["cfg"]), b["at"], amount, wid=b["id"] if str(b["id"]).isdigit() else None)
        if stuck >= amount * D("0.05") and stuck * be >= 1 and (not seen or seen[1]):
            d["batches"].remove(b)
            await _batch_failed(d, be, f"через {arb['check_sec']} сек. партия {fmt(amount)} шт. всё ещё "
                                       f"свободна на HTX — вывод не прошёл", qty=stuck + _dd(d, "unw_qty"))
            return
        b["ok"] = True
        b["ok_at"] = time.time()
        _dl_add("fill", lambda: {"c": coin, "ev": "wd_ok", "id": d["id"], "q": float(D(b["amount"])),
                                 "after": round(b["ok_at"] - b["at"], 1)})
        remember_address(wallet_address(d["cfg"]["net"]), hcoin(coin, d["cfg"]), True)
        _add(d, "qty", b["qty"])
        _add(d, "cost", b["cost"])
        d["probe_left"] = None  # первая партия дошла до вывода — проба пройдена
        await deal_note(d, f"✅ <b>{coin}</b>: партия {fmt(amount)} шт. ушла с HTX (заморожено {fmt(frozen)}).")


# ---------- куда отправить с кошелька: Gate, Bybit или BingX ----------
#
# Монета, которой ты не задал биржу продажи (режим «Авто»), покупается по цене Gate, а перед отправкой с кошелька бот сверяет
# Gate, Bybit и BingX: где депозит зачислят заметно быстрее и где за эти монеты дают больше.

DEP_FASTER = D("0.7")        # быстрее хотя бы на 30%…
DEP_SAVE_SEC = 600           # …и хотя бы на 10 мин.: Ethereum, BNB и подобные везде примерно одинаковы
DEP_WORSE_OK = D("0.995")    # ради скорости согласны на курс хуже не больше чем на 0.5%
DEP_PRICE = D("1.003")       # без разницы во времени меняем биржу, если курс лучше хотя бы на 0.3%
# Сколько на деле шли депозиты с кошелька бота (сек., по сделкам 14–25.12), пока не накопится своя история.
DEP_SEED = {"gate:manta": 7800, "gate:waves": 6000, "gate:xec": 1260, "gate:theta": 1020, "gate:scroll": 290, "gate:monad": 230,
            "gate:arbitrumone": 175, "gate:eth": 170, "gate:base": 145, "gate:sol": 95, "gate:bsc": 85, "bybit:waves": 3200}
BLOCK_SEC = {"waves": 60, "theta": 6, "xec": 600, "sol": 0.4, "trx": 3, "sui": 0.25, "atom": 6, "egld": 6, "band": 3, "verona": 6, "iost": 0.5, "akt": 6, "telos": 0.5, "mina": 250}
_block_sec = {}


def _dur(sec):
    m = max(1, round(sec / 60))
    return f"~{m // 60} ч {m % 60} мин" if m >= 60 else f"~{m} мин"


def dep_learn(d):
    """Депозит зачислен: запоминаем, сколько шёл (по бирже и сети), — по последним семи считаем обычный срок."""
    sent = [b["fwd_at"] for b in d["batches"] if b.get("fwd_at")]
    if len(sent) == 1 and d["cfg"].get("net"):
        x = arb.setdefault("dep_time", {}).setdefault(f"{d.get('venue') or 'gate'}:{d['cfg']['net']}", [])
        x.append(round(time.time() - sent[0]))
        del x[:-7]


async def _net_block_sec(net):
    """Как часто в сети выходят блоки (сек.)."""
    if net in BLOCK_SEC:
        return BLOCK_SEC[net]
    if net not in _block_sec:
        last = await rpc(net, "eth_getBlockByNumber", ["latest", False])
        old = await rpc(net, "eth_getBlockByNumber", [hex(max(0, int(last["number"], 16) - 200)), False])
        _block_sec[net] = max((int(last["timestamp"], 16) - int(old["timestamp"], 16)) / 200, 0.1)
    return _block_sec[net]


async def dep_secs(venue, coin, net):
    """Обычный срок зачисления депозита (сек.): по своей истории, а для Bybit и BingX без истории — подтверждения × время блока. None — не знаем."""
    x = sorted((arb.get("dep_time") or {}).get(f"{venue}:{net}") or [])
    if x:
        return x[len(x) // 2]
    if f"{venue}:{net}" in DEP_SEED:
        return DEP_SEED[f"{venue}:{net}"]
    if venue in ("bybit", "bingx") and venue_key(venue):
        with in_venue(venue):
            nets = await gate_networks(coin)
        n = next((n for n in nets if matches_net(net, *gate_net_names(n))), None)
        if n and n.get("conf"):
            return n["conf"] * await _net_block_sec(net) + 60
    return None


def _sold_for(bids, qty, fee):
    """Сколько $ дадут покупатели за qty монет после торговой комиссии; кому не хватило — по последней цене −3%."""
    got, left, last = D(0), qty, D(0)
    for p, q in bids:
        take = min(left, q)
        got, left, last = got + take * p, left - take, p
        if left <= 0:
            break
    return (got + left * last * D("0.97")) * (1 - fee)


def choose_venue(gate, other, t_gate, t_other, a="gate", b="bybit"):
    """(куда, почему): везти на биржу b вместо a? gate / other — сколько $ дадут там и там, t_* — сколько идёт депозит
    (None — не знаем)."""
    if not t_gate or not t_other or gate <= 0:
        return a, ""
    diff = f"{(other / gate - 1) * 100:+.1f}%"
    speed = f"депозит там {_dur(t_other)}, на \u2060{venue_title(a)} {_dur(t_gate)}"
    if D(t_other) <= D(t_gate) * DEP_FASTER and t_gate - t_other >= DEP_SAVE_SEC:
        return (b, f"{speed}; курс {diff} к \u2060{venue_title(a)}") if other >= gate * DEP_WORSE_OK else (a, "")
    slower = D(t_gate) <= D(t_other) * DEP_FASTER and t_other - t_gate >= DEP_SAVE_SEC
    if other >= gate * DEP_PRICE and not slower:
        return b, f"курс там {diff} к \u2060{venue_title(a)}; {speed}"
    return a, ""


AUTO_VENUES = ("bybit", "bingx")  # кроме Gate: биржи, где бот умеет продавать и сам решает, везти ли туда


def venue_auto(coin):
    return not venue_set(coin) and any(venue_key(v) for v in AUTO_VENUES)


async def _venue_offer(v, d, bal):
    """Что даст биржа v за монеты сделки: (сколько $, срок депозита) или None — туда нельзя или невыгодно мало."""
    coin, cfg = d["coin"], d["cfg"]
    if v == "bingx" and await bx_sell_blocked():
        return None
    with in_venue(v):
        nets, info, book, t = await asyncio.gather(gate_networks(coin), gate_symbol(gsym(coin)), gate_depth(gsym(coin)),
                                                   dep_secs(v, coin, cfg["net"]))
    n = next((n for n in nets if matches_net(cfg["net"], *gate_net_names(n))), None)
    if not n or not n["deposit_ok"] or info["status"] != "tradable" or bal < D(str(n["dep_min"])):
        return None
    got = _sold_for(book[0], bal, D(str(exchanges.TAKER_FEE[v])) / 100)
    if got < info["min_value"] * D("1.2"):
        return None
    # Та ли это монета: контракт там совпал с нашим, или депозит с этого кошелька уже зачисляли, или сумма пробная.
    same = bool(d["token"] and n["contract"] and norm_contract(n["contract"]) == norm_contract(d["token"]))
    if n["contract"] and d["token"] and not same:
        return None
    if v == "bingx" and not arb.get("bxs_ok"):
        same = False  # на BingX с кошелька бота ещё ничего не продавали (счёт Fund, права ключа) — сначала малая сумма
    if not (same or by_ready(coin, v) or got <= BY_TEST_USD * D("1.5")):
        return None
    return got, t


async def _venue_base(v, d):
    """Всё, что понадобится на бирже v дальше, — до переключения: иначе монеты встали бы на кошельке. Баланс или None."""
    coin, cfg = d["coin"], d["cfg"]
    with in_venue(v):
        res = await resolve_coin(coin, dict(cfg))
        _addr, memo = await gate_deposit_address(coin, res["gate_net"])
        if not res["gate_deposit_ok"] or (memo and cfg["net"] not in MEMO_NETS):
            return None
        return await gate_free(coin)


async def pick_venue(d, bal):
    """Перед первой отправкой монет сделки: если на Bybit или BingX выгоднее и там всё готово принять монету — сделка
    продаёт там. Сравниваем все биржи: каждую следующую — с лучшей из уже найденных."""
    coin, cfg = d["coin"], d["cfg"]
    if (d.get("venue") or "gate") != "gate" or not venue_auto(coin) or is_bx(d) or _dd(d, "forwarded") > 0 or d.get("sell") \
            or d.get("sell_try") or d.get("sell_manual"):
        return

    async def ask(v):
        try:
            return v, await _venue_offer(v, d, bal)
        except Exception as e:
            print(f"[arb] {coin}: {venue_title(v)} не сравнил: {_err(e)[:150]}", flush=True)
            return v, None
    try:
        rows, book, t_gate = await asyncio.gather(asyncio.gather(*[ask(v) for v in AUTO_VENUES if venue_key(v)]),
                                                  gate_depth(gsym(coin)), dep_secs("gate", coin, cfg["net"]))
        offers = {v: x for v, x in rows if x}
        gate = (_sold_for(book[0], bal, D("0.002")), t_gate)
    except Exception as e:
        print(f"[arb] {coin}: биржи не сравнил, отправляю на Gate: {_err(e)[:150]}", flush=True)
        return
    while offers:
        where, best = "gate", gate
        for v, x in offers.items():
            if choose_venue(best[0], x[0], best[1], x[1], where, v)[0] == v:
                where, best = v, x
        if where == "gate":
            return
        try:
            base = await _venue_base(where, d)
        except Exception as e:
            print(f"[arb] {coin}: {venue_title(where)} не готова принять монету: {_err(e)[:150]}", flush=True)
            base = None
        if base is not None:
            break
        offers.pop(where)  # туда не вышло — выбираем из остальных
    else:
        return
    why = (f"депозит там {_dur(best[1])}, на \u2060Gate {_dur(gate[1])}; курс {(best[0] / gate[0] - 1) * 100:+.1f}% к \u2060Gate")
    for v, x in offers.items():
        if v != where and x[1]:
            why += f"\n     {venue_title(v)}: депозит {_dur(x[1])}, курс {(x[0] / gate[0] - 1) * 100:+.1f}% к \u2060Gate"
    d["venue"], d["gate_baseline"], d["venue_why"] = where, str(base), why
    print(f"[arb] {coin}: продаю на {venue_title(where)} — {why}".replace("\u2060", "").replace("\n", ";"), flush=True)
    await save()


# ---------- кошелёк → Gate ----------

async def transport_step(d):
    if time.time() - d["last_wallet_check"] < 10:
        return
    d["last_wallet_check"] = time.time()
    waiting = [b for b in d["batches"] if b["ok"] and not b["fwd"]]
    if d.get("hop"):
        return await relay_step(d)
    if not waiting and not d["forwarding"]:
        return
    coin, net = d["coin"], d["cfg"]["net"]
    scale = D(10) ** d["decimals"]
    bal = D(await wallet_balance(net, d["token"])) / scale

    if d["forwarding"]:
        # Рестарт посреди пересылки: монет на кошельке почти нет — значит ушли.
        oldest = D(waiting[0]["amount"]) if waiting else D(0)
        gone_q = D(d.pop("forwarding_q", None) or 0)  # сколько было на кошельке перед отправкой — уходит всё
        if bal < max(oldest, gone_q) * D("0.1"):
            for b in waiting:
                b["fwd"] = True
                b["fwd_at"] = time.time()
            # Могла уехать и партия, чья проверка вывода ещё не прошла, — её закроет излишек (extra ниже).
            _add(d, "forwarded", max(gone_q, sum((D(b["amount"]) for b in waiting), D(0))))
            d["forwarding"] = False
            await save()
            return
        d["forwarding"] = False

    # Кошелёк пересылает на Gate ВСЁ, что на нём есть: партия, пришедшая раньше, чем
    # прошла её проверка вывода, могла уехать вместе с предыдущей. Переслано больше,
    # чем числится за отмеченными партиями, — этим излишком закрываем следующие.
    extra = _dd(d, "forwarded") - sum((D(b["amount"]) for b in d["batches"] if b["fwd"]), D(0))
    for b in list(waiting):
        if extra >= D(b["amount"]) * D("0.9"):
            b["fwd"] = True
            b["fwd_at"] = time.time()
            extra -= D(b["amount"])
            waiting.remove(b)
    if not waiting:
        await save()
        return

    if bal < D(waiting[0]["amount"]) * D("0.9"):
        if time.time() - waiting[0]["at"] > 1800 and not waiting[0].get("warned"):
            waiting[0]["warned"] = True
            await notify(f"⏳ <b>{coin}</b>: за 30 минут партия так и не пришла на кошелёк "
                         f"<code>{wallet_address(net)}</code> ({NET_TITLES[net]}). Продолжаю ждать.")
        return

    if _stopping["on"]:
        return  # бот останавливается — отправит после запуска
    await pick_venue(d, bal)
    VENUE.set(d.get("venue") or "gate")  # дальше вся сделка — на выбранной бирже (run_deal — та же задача)
    res = await resolve_coin(coin, d["cfg"])
    address, memo = await gate_deposit_address(coin, res["gate_net"])
    if memo and net not in MEMO_NETS:
        raise ExchangeError(f"Gate требует memo для {coin} в сети {NET_TITLES[net]} — эта сеть memo не поддерживает")
    if _stopping["on"]:
        return
    _not_halted()
    if net == "mina":
        if d.get("buying") or d.get("order") or d.get("ioc"):
            return  # и покупка держала бы деньги от других монет (MINA 01.01: 4 мин.): перевод ждёт блока минутами, а заявка на HTX всё это время стояла бы без присмотра
        if not await mina_probe_ok(coin, address, memo):
            return
    if relay_for(net):
        return await relay_start(d, relay_for(net))
    with sending(f"пересылку {coin}"):
        d["forwarding"], d["forwarding_q"] = True, str(bal)
        await save()
        try:
            tx, sent_raw = await wallet_send_all(net, d["token"], address, memo)
        except ExchangeError as e:
            if re.search(r"на кошельке.* (нет|не хватает|меньше) ", str(e)):
                # До отправки не дошло (нода показала старый баланс, нет газа): не считать партию уехавшей.
                d["forwarding"] = False
                d.pop("forwarding_q", None)
                await save()
            raise
    sent = D(sent_raw) / scale
    d["forwarding"] = False
    d.pop("forwarding_q", None)
    await _mark_forwarded(d, sent, tx)


async def _mark_forwarded(d, sent, tx):
    """Монеты ушли на биржу продажи: отмечаем партии, газ, карточку."""
    coin, net = d["coin"], d["cfg"]["net"]
    waiting = [b for b in d["batches"] if b["ok"] and not b["fwd"]]
    # Помечаем партии, которые покрывает эта отправка (могли прийти сразу несколько).
    covered = D(0)
    for b in waiting:
        if covered + D(b["amount"]) * D("0.9") <= sent:
            covered += D(b["amount"])
            b["fwd"] = True
            b["fwd_at"] = time.time()
    _add(d, "forwarded", sent)
    _gas_tx(d, tx)
    _dl_add("fill", lambda: {"c": coin, "ev": "fwd", "id": d["id"], "q": float(sent), "net": net,
                             "after": round(time.time() - waiting[0]["at"], 1) if waiting else None})
    why = d.pop("venue_why", "")
    d["card_tx"], d["card_why"] = str(tx or ""), why
    await deal_note(d, f"🚚 <b>{coin}</b>: отправил {fmt(sent)} шт. на Gate\ntx: <code>{tx}</code>" + (f"\n🏦 Почему {venue_title(d['venue'])}: {why}" if why else ""),
                 kb=None if d["sell_manual"] else InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                     text=venue_text("✋ Не продавать на Gate — продам сам"), callback_data=f"arbmanual:{d['id']}")]]))


def _gas_tx(d, tx):
    if d["token"] and tx:
        d.setdefault("gas_tx", []).append({"net": d["cfg"]["net"], "token": d["token"], "tx": tx})  # газ посчитаем в итоге


# ---------- кошелёк бота → промежуточный кошелёк → биржа ----------
#
# d["hop"] — монеты сделки между двумя переводами; сохраняется до отправки, чтобы перезапуск ничего не потерял:
#   st 1 — перевод на промежуточный кошелёк: q — сколько отправлено, base — сколько этих монет там было до него;
#   st 2 — монеты там: q — сколько отправить на биржу, bal — сколько там было перед отправкой (есть — уже отправляли).
# С промежуточного уходит только пришедшее со сделкой: свои монеты и газ на нём не трогаем.

_NOT_SENT = re.compile(r"на кошельке.* (нет|не хватает|меньше) ")


async def _acct_balance(net, token, acct):
    if token == THETA_TOKEN:
        return (await theta_account(acct.address))[0]
    return await evm_balance(net, token, acct)


async def _acct_send(net, token, to, amount=None, acct=None):
    if token == THETA_TOKEN:
        return await theta_send_all(net, to, amount, acct)
    return await evm_send_all(net, token, to, amount, acct)


async def relay_start(d, relay):
    """Первый перевод: всё с кошелька бота → промежуточный кошелёк."""
    coin, net, token = d["coin"], d["cfg"]["net"], d["token"]
    if token and not await relay_gas_fill(net, token, relay):
        await note_once(f"hopgas:{net}:{coin}", f"⚠️ <b>{coin}</b>: монеты на кошельке бота, но на промежуточном <code>{relay.address}</code> в сети "
                                                f"{NET_TITLES[net]} нет {'TFUEL' if token == THETA_TOKEN else NATIVE_COIN[net]} на газ, и на кошельке бота его мало, чтобы поделиться. "
                                                f"Пополни любой из них на 1–2$ — перешлю сам.", every=3600)
        return
    base = await _acct_balance(net, token, relay)
    q = await _acct_balance(net, token, evm_account(net))
    with sending(f"пересылку {coin}"):
        d["hop"] = {"st": 1, "addr": relay.address, "q": str(q), "base": str(base), "at": time.time()}
        await save()
        try:
            tx, sent = await _acct_send(net, token, relay.address)
        except ExchangeError as e:
            if _NOT_SENT.search(str(e)):  # до отправки не дошло
                d.pop("hop")
                await save()
            raise
        d["hop"].update(q=str(sent), tx=str(tx))
        _gas_tx(d, tx)
        await save()
    print(f"[arb] {coin}: отправил на промежуточный кошелёк, tx {tx}", flush=True)
    d["last_wallet_check"] = time.time() - 7  # второй перевод — через пару секунд


async def relay_step(d):
    """Второй перевод: пришедшее на промежуточный кошелёк → депозит биржи. И разбор, если первый прервался."""
    coin, net, token, hop = d["coin"], d["cfg"]["net"], d["token"], d["hop"]
    relay = RELAY["acct"]
    if not relay or relay.address != hop["addr"]:
        raise ExchangeError(f"монеты на промежуточном кошельке {hop['addr']}, а его ключа нет — верни его: /arb_key relay")
    q, have = int(hop["q"]), await _acct_balance(net, token, relay)
    if hop["st"] == 1:
        got = have - int(hop["base"])
        if got < q * 0.5:
            wait = time.time() - hop["at"]
            if not hop.get("tx") and wait > 30 and await _acct_balance(net, token, evm_account(net)) >= q * 0.9:
                d.pop("hop")  # первый перевод так и не ушёл — начинаем заново
                await save()
            elif wait > 1800:
                await note_once(f"hopwait:{d['id']}", f"⏳ <b>{coin}</b>: монеты ушли с кошелька бота, но на промежуточном <code>{hop['addr']}</code> "
                                                      f"({NET_TITLES[net]}) их не видно уже 30 минут. Продолжаю ждать.", every=DAILY)
            return
        q = min(got, q)
        hop.update(st=2, q=str(q))
        await save()
    scale = D(10) ** d["decimals"]
    if hop.get("bal") and have <= int(hop["bal"]) - q * 0.5:
        # Второй перевод ушёл, а бот перезапустился или не дождался подтверждения.
        d.pop("hop")
        return await _mark_forwarded(d, D(q) / scale, None)
    if _stopping["on"]:
        return
    VENUE.set(d.get("venue") or "gate")
    res = await resolve_coin(coin, d["cfg"])
    address, memo = await gate_deposit_address(coin, res["gate_net"])
    if memo:
        raise ExchangeError(f"Gate требует memo для {coin} в сети {NET_TITLES[net]} — эта сеть memo не поддерживает")
    if _stopping["on"]:
        return
    _not_halted()
    with sending(f"пересылку {coin}"):
        hop.setdefault("bal", str(have))
        await save()
        tx, sent = await _acct_send(net, token, address, q, relay)
        d.pop("hop")
        await _mark_forwarded(d, D(sent) / scale, tx)
        await save()


# ---------- BingX: покупка и вывод напрямую на Gate ----------
#
# Сделка с buy_ex="bingx": покупка на BingX (выкуп продавцов ордером IOC, как на HTX, без заявок-засад),
# вывод с BingX сразу на адрес депозита Gate (с memo, если Gate его даёт), без кошелька бота. Продажа на
# Gate и итог — те же, что у сделок HTX. Прямого вывода BingX → HTX бот не делает.

BX_FINAL = ("FILLED", "CANCELED", "CANCELLED", "FAILED")
BX_WD_OK = {6}                   # история выводов BingX: 6 — выполнен
BX_WD_FAIL = {3, 5, 20, 40, 70}  # отклонён / не прошёл
_bx_sym_cache = {}


def is_bx(d):
    return (d or {}).get("buy_ex") == "bingx"


def buy_ex_title(d):
    return "BingX" if is_bx(d) else "HTX"


# BingX за пачку запросов в одну секунду закрывает аккаунт на 5 минут (100410) — ни продать, ни проверить монеты. Поэтому:
# одинаковые запросы идут по очереди с паузой, одновременные вопросы о балансе — одним запросом, баланс Fund помним 10 с.
_BX_BAL = ("/openApi/spot/v1/account/balance", "/openApi/fund/v1/account/balance")
BX_GAP = {_BX_BAL[0]: 0.6, _BX_BAL[1]: 1.0}   # остальные — BX_GAP_REST
BX_GAP_REST = 0.2
BX_FUND_CACHE = 10
_bx_next, _bx_live, _bx_fund_hit = {}, {}, {}   # путь → когда можно; запрос → идущая задача; запрос → (когда, ответ)
_bx_ban = {}   # путь → до какого времени BingX его закрыл


def _bx_banned(e):
    """Сколько ещё секунд BingX не принимает запросы (0 — ошибка не об этом)."""
    m = re.search(r"BingX 100410.*after (\d{13})", str(e))
    return max(int(m.group(1)) / 1000 - time.time(), 0) if m else 0


async def _bx_send(path, params, method):
    now = time.time()
    at = max(now, _bx_next.get(path, 0))
    _bx_next[path] = at + BX_GAP.get(path, BX_GAP_REST)
    if at > now:
        await asyncio.sleep(at - now)
    until = _bx_ban.get(path, 0)
    if time.time() < until:  # пока закрыто, зря не спрашиваем
        raise ExchangeError(f"BingX 100410: Account rate limit exceeded. Please retry after {int(until * 1000)} (in {int(until - time.time())}s).")
    try:
        return await exchanges.bingx_signed(http(), path, params, method)
    except exchanges.BingxError as e:
        ban = _bx_banned(e)
        if 0 < ban < 900 and "Account rate limit" in str(e):
            _bx_ban[path] = time.time() + ban
            print(f"[arb] BingX закрыл запросы на {int(ban)} с (слишком часто): {path}", flush=True)
        raise ExchangeError(str(e)) from None


async def bx_req(path, params=None, method="GET"):
    if method != "GET":  # ордер, перевод, вывод меняют баланс: прежние ответы о нём больше не годятся
        _bx_live.clear()
        _bx_fund_hit.clear()
        try:
            return await _bx_send(path, params, method)
        finally:
            _bx_live.clear()
            _bx_fund_hit.clear()
    if path not in _BX_BAL:
        return await _bx_send(path, params, method)
    key = (path, json.dumps(params or {}, sort_keys=True))
    hit = _bx_fund_hit.get(key)
    if hit and time.time() - hit[0] < BX_FUND_CACHE:
        return hit[1]
    task = _bx_live.get(key)
    if task is None or task.done():
        task = _bx_live[key] = asyncio.ensure_future(_bx_send(path, params, method))
    got = await asyncio.shield(task)
    if path == _BX_BAL[1] and _bx_live.get(key) is task:
        _bx_fund_hit[key] = (time.time(), got)
    return got


async def bx_patient(call):
    """Для отчёта: BingX закрыл запросы на несколько минут — дождаться и спросить ещё раз, а не считать без BingX."""
    try:
        return await call()
    except ExchangeError as e:
        ban = _bx_banned(e)
        if not 0 < ban < 330:
            raise
    await asyncio.sleep(ban + 2)
    return await call()


async def bx_balance(asset):
    """Спот BingX: (свободно, в ордерах)."""
    data = await bx_req("/openApi/spot/v1/account/balance") or {}
    for b in data.get("balances") or []:
        if str(b.get("asset", "")).upper() == asset.upper():
            return D(str(b.get("free") or 0)), D(str(b.get("locked") or 0))
    return D(0), D(0)


async def bx_symbol(coin):
    """Пара COIN-USDT на BingX: шаг цены и количества, мин./макс. сумма ордера, открыта ли покупка через API."""
    sym = f"{coin.upper()}-USDT"
    hit = _bx_sym_cache.get(sym)
    if hit and time.time() - hit[0] < 3600:
        return hit[1]
    async with http().get(f"https://open-api.bingx.com/openApi/spot/v1/common/symbols?symbol={sym}"
                          f"&timestamp={int(time.time() * 1000)}", timeout=aiohttp.ClientTimeout(total=15)) as r:
        data = json.loads(await r.text())
    rows = [x for x in ((data.get("data") or {}).get("symbols") or []) if x.get("symbol") == sym]
    if not rows:
        raise ExchangeError(f"на BingX нет пары {sym}")
    x = rows[0]
    info = {"symbol": sym, "tick": D(str(x.get("tickSize") or "0.00000001")), "step": D(str(x.get("stepSize") or 1)),
            "min_value": D(str(x.get("minNotional") or 0)), "min_qty": D(str(x.get("minQty") or 0)),
            "sell_ok": bool(x.get("apiStateSell", True)) and str(x.get("status", 1)) == "1",
            "max_value": D(str(x.get("maxNotional") or 0)) or None,
            "buy_ok": bool(x.get("apiStateBuy", True)) and str(x.get("status", 1)) == "1"}
    _bx_sym_cache[sym] = (time.time(), info)
    return info


async def bx_depth(coin):
    async with http().get(f"https://open-api.bingx.com/openApi/spot/v1/market/depth?symbol={coin.upper()}-USDT"
                          f"&limit=100", timeout=aiohttp.ClientTimeout(total=10)) as r:
        data = json.loads(await r.text())
    d = data.get("data") or {}
    bids = sorted(((D(str(p)), D(str(q))) for p, q, *_ in d.get("bids") or []), key=lambda x: -x[0])
    asks = sorted(((D(str(p)), D(str(q))) for p, q, *_ in d.get("asks") or []), key=lambda x: x[0])
    bids, asks = [x for x in bids if x[0] > 0 and x[1] > 0], [x for x in asks if x[0] > 0 and x[1] > 0]
    _seen_book("bingx", coin.upper(), bids, asks)
    return bids, asks


async def bx_place_ioc(coin, qty, price, cid):
    r = await bx_req("/openApi/spot/v1/trade/order",
                     {"symbol": f"{coin.upper()}-USDT", "side": "BUY", "type": "LIMIT", "timeInForce": "IOC",
                      "quantity": dstr(qty), "price": dstr(price), "newClientOrderId": cid}, "POST")
    oid = (r or {}).get("orderId")
    if not oid:
        raise ExchangeError(f"BingX не вернул номер ордера: {str(r)[:150]}")
    return str(oid)


async def bx_order(coin, oid=None, cid=None):
    p = {"symbol": f"{coin.upper()}-USDT"}
    if oid:
        p["orderId"] = oid
    else:
        p["clientOrderID"] = cid
    r = await bx_req("/openApi/spot/v1/trade/query", p) or {}
    return {"id": str(r.get("orderId") or oid or ""), "state": str(r.get("status") or "").upper(),
            "filled": D(str(r.get("executedQty") or 0)), "cash": D(str(r.get("cummulativeQuoteQty") or 0)),
            "fee": D(str(r["fee"])) if r.get("fee") not in (None, "") else None, "fee_asset": str(r.get("feeAsset") or "").upper()}


# ---- BingX как биржа ПРОДАЖИ (HTX → кошелёк бота → BingX): те же функции, что gate_* / by_*

_NO_ORDER = re.compile(r"109421|100404|order.{0,20}(not exist|not found)|(not exist|not found).{0,20}order", re.I)


def _bxc(sym):
    return sym.split("_")[0].upper()


async def bxs_depth(sym):
    return await bx_depth(_bxc(sym))


async def bxs_symbol(sym):
    try:
        x = await bx_symbol(_bxc(sym))
    except ExchangeError as e:
        if "нет пары" in str(e):
            raise CoinNotOnGate(str(e)) from None
        raise
    return {"tick": x["tick"], "step": x["step"], "min_value": max(x["min_value"], D(1)), "min_qty": x["min_qty"],
            "status": "tradable" if x["sell_ok"] else "продажа через API закрыта"}


async def bxs_fund(asset):
    """Свободно на счёте Fund: депозиты BingX по умолчанию падают туда, а не на спот."""
    data = await bx_req("/openApi/fund/v1/account/balance", {"asset": asset.upper()}) or {}
    rows = data.get("assets") or data.get("balances") or [] if isinstance(data, dict) else data
    return next((D(str(b.get("free") or 0)) for b in rows if str(b.get("asset", "")).upper() == asset.upper()), D(0))


async def bxs_account(asset):
    (free, locked), fund = await asyncio.gather(bx_balance(asset), bxs_fund(asset))
    return free + fund, locked


async def _bx_fund_to_spot(asset, amount):
    """Fund → Spot на BingX. Нет права у ключа — запоминаем: пока не дадут, на BingX монеты не везём (продать их там нельзя)."""
    try:
        await bx_req("/openApi/api/asset/v1/transfer", {"fromAccount": "fund", "toAccount": "spot", "asset": asset, "amount": dstr(amount)}, "POST")
    except ExchangeError as e:
        if re.search(r"100004|Permission denied", str(e)):
            arb["bx_no_transfer"] = time.time()
            await save()
        raise
    if arb.pop("bx_no_transfer", None):
        await save()


_bx_probe = {"t": 0.0}  # когда пробовали в последний раз — и при сбое связи не чаще раза в минуту


async def bx_sell_blocked():
    """Ключ BingX не может переводить Fund → Spot, а депозиты падают на Fund. Раз в минуту пробуем перевести 0.01 USDT между
    своими счетами: вышло или отказ уже не из-за прав — снова можно."""
    t = arb.get("bx_no_transfer")
    if not t:
        return False
    if time.time() - max(t, _bx_probe["t"]) < 60:
        return True
    _bx_probe["t"] = time.time()
    try:
        await _bx_fund_to_spot("USDT", D("0.01"))
        print("[arb] BingX: перевод Fund → Spot прошёл, право есть — снова вожу туда монеты", flush=True)
    except Exception as e:
        print(f"[arb] BingX: проверка перевода Fund → Spot: {_err(e)[:200]}", flush=True)
        if _is_net_error(e) or _is_rate_limit(e) or arb.get("bx_no_transfer") != t:
            return True
        arb.pop("bx_no_transfer", None)
        await save()
    return False


async def bxs_place(sym, side, tif, qty, price, cid=None):
    coin = _bxc(sym)
    if side == "sell":
        free, _ = await bx_balance(coin)
        if free < qty:
            fund = await bxs_fund(coin)
            if fund > 0:
                try:
                    await _bx_fund_to_spot(coin, min(fund, qty - free))
                except ExchangeError as e:
                    raise ExchangeError(f"BingX не дал перевести {coin} со счёта Fund на Spot — дай ключу право на переводы "
                                        f"между счетами или переведи сам: {e}") from None
                await asyncio.sleep(1)
    r = await bx_req("/openApi/spot/v1/trade/order",
                     {"symbol": f"{coin}-USDT", "side": side.upper(), "type": "LIMIT", "timeInForce": tif.upper(),
                      "quantity": dstr(qty), "price": dstr(price), "newClientOrderId": cid or "arb" + uuid.uuid4().hex[:20]}, "POST")
    if not (r or {}).get("orderId"):
        raise ExchangeError(f"BingX не вернул номер ордера: {str(r)[:150]}")
    return str(r["orderId"])


async def _bxs_order(sym, oid=None, cid=None):
    """Ордер на BingX или None, если его там нет."""
    try:
        o = await bx_order(_bxc(sym), oid, cid)
    except ExchangeError as e:
        if _NO_ORDER.search(str(e)):
            return None
        raise
    if not o["id"] or not o["state"]:
        return None
    fee = abs(o["fee"]) if o["fee"] is not None and o["fee_asset"] in ("", "USDT") else D(0)
    return {"id": o["id"], "status": "FILLED" if o["state"] == "FILLED" else "CANCELED" if o["state"] in BX_FINAL else "NEW",
            "filled": o["filled"], "quote": o["cash"] - (fee or o["cash"] * D(str(exchanges.TAKER_FEE["bingx"])) / 100)}


async def bxs_order_cid(sym, cid):
    return await _bxs_order(sym, cid=cid)


async def bxs_order(sym, order_id):
    return await _bxs_order(sym, order_id) or {"status": "NEW", "filled": D(0), "quote": D(0), "missing": True}


async def bxs_cancel(sym, order_id):
    try:
        await bx_req("/openApi/spot/v1/trade/cancel", {"symbol": f"{_bxc(sym)}-USDT", "orderId": order_id}, "POST")
    except ExchangeError:
        pass  # уже исполнен / снят


async def bxs_networks(coin):
    key = f"bingx:{coin.upper()}"
    hit = _gate_nets_cache.get(key)
    if hit and time.time() - hit[0] < 120:
        return hit[1]
    rows = await bx_req("/openApi/wallets/v1/capital/config/getall", {"coin": coin.upper()}) or []
    nets = [{"chain": str(n.get("network") or ""), "name": exchanges.bingx_net_names(coin, n)[1] or str(n.get("network") or ""),
             "contract": str(n.get("contractAddress") or n.get("contract") or "").strip(),
             "deposit_ok": str(n.get("depositEnable")).lower() == "true", "dep_min": str(n.get("depositMin") or 0),
             "conf": int(float(n.get("minConfirm") or 0))}
            for r in rows if str(r.get("coin", "")).upper() == coin.upper() for n in r.get("networkList") or []]
    _gate_nets_cache[key] = (time.time(), nets)
    return nets


async def bxs_deposit_address(coin, net_entry):
    r = await bx_req("/openApi/wallets/v1/capital/deposit/address", {"coin": coin.upper(), "offset": 0, "limit": 1000}) or {}
    for c in (r.get("data") or [] if isinstance(r, dict) else r):
        if str(c.get("coin", "")).upper() != coin.upper() or str(c.get("network", "")).upper() != net_entry["chain"].upper():
            continue
        a = str(c.get("addressWithPrefix") or c.get("address") or "").strip()
        if re.fullmatch(r"[0-9a-fA-F]{40}", a) or (re.fullmatch(r"[0-9a-fA-F]{64}", a) and re.match(r"SUI|APT", net_entry["chain"].upper())):
            a = "0x" + a  # BingX отдаёт адреса EVM без «0x»
        if _gate_addr_ok(a):
            return a, (str(c.get("tag") or c.get("addressTag") or "").strip() or None)
    raise ExchangeError(f"BingX: не получил адрес депозита {coin} в сети {net_entry['chain']} — открой один раз "
                        f"депозит {coin} в этой сети на сайте BingX")


def _bx_ts(v):
    """Время BingX: миллисекунды или «2025-01-02T03:04:05.000+08:00»."""
    try:
        return float(v) / 1000
    except (TypeError, ValueError):
        pass
    try:
        t = datetime.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        return (t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)).timestamp()
    except ValueError:
        return 0.0


async def bxs_transfers(since, until):
    def rows(r):
        return (r.get("data") or r.get("list") or []) if isinstance(r, dict) else r or []
    if until - since > 29 * 86400:  # длинный период — частями
        mid = until - 29 * 86400
        return await bxs_transfers(since, mid) + await bxs_transfers(mid, until)
    p, out = {"startTime": int(since * 1000), "endTime": int(until * 1000), "limit": 1000}, []
    for r in rows(await bx_req("/openApi/api/v3/capital/deposit/hisrec", p)):
        if str(r.get("status")) in ("1", "6"):
            out.append({"ex": "BingX", "kind": "deposit", "asset": str(r.get("coin")).upper(), "t": _bx_ts(r.get("insertTime")),
                        "amount": D(str(r.get("amount") or 0))})
    for r in rows(await bx_req("/openApi/api/v3/capital/withdraw/history", p)):
        if int(float(r.get("status") or 0)) not in BX_WD_FAIL:
            out.append({"ex": "BingX", "kind": "withdraw", "asset": str(r.get("coin")).upper(), "t": _bx_ts(r.get("applyTime")),
                        "amount": D(str(r.get("amount") or 0)), "fee": D(str(r.get("transactionFee") or 0))})
    return out


_BX_FIELDS = ("id", "time", "qty", "quoteQty", "commission", "commissionAsset", "isBuyer")
BX_HIST_GAP = 1.0       # историю BingX спрашиваем не чаще раза в секунду: за перебор она закрывает её на 5 мин.
_bx_hist = {"next": 0.0, "lock": asyncio.Lock()}


async def _bx_hist_req(path, params):
    """Запрос истории BingX через очередь. «Rate limit… retry after <мс>» — один раз дожидаемся названного времени."""
    for attempt in range(2):
        async with _bx_hist["lock"]:
            wait = _bx_hist["next"] - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            _bx_hist["next"] = time.time() + BX_HIST_GAP
            try:
                return await bx_req(path, params)
            except ExchangeError as e:
                if not _is_rate_limit(e):
                    raise
                m = re.search(r"after (\d{13})", str(e))
                until = int(m.group(1)) / 1000 + 2 if m else time.time() + 60
                _bx_hist["next"] = max(_bx_hist["next"], min(until, time.time() + 330))
                if attempt:
                    raise
                print(f"[arb] BingX просит подождать с историей ещё {int(_bx_hist['next'] - time.time())} с", flush=True)


async def _bx_fills(coin, since, until, strict=True):
    """Исполнения спота BingX по монете за [since, until], окнами по неделе от новых к старым; прошедшие недели — из
    памяти. strict=False — старое окно биржа не отдала (её предел глубины): возвращаем, что есть."""
    async def fetch(t, end):
        got, seen, start = [], set(), t
        for _ in range(20):
            r = await _bx_hist_req("/openApi/spot/v1/trade/myTrades", {"symbol": f"{coin.upper()}-USDT", "startTime": int(start * 1000),
                                                                       "endTime": int(end * 1000), "limit": 1000}) or {}
            rows = (r.get("fills") or []) if isinstance(r, dict) else r
            fresh = [x for x in rows if x.get("id") not in seen]
            seen |= {x.get("id") for x in fresh}
            got += fresh
            if len(rows) < 1000 or not fresh:
                break
            start = max(float(x["time"]) for x in rows) / 1000
        return got
    out, seen, now = [], set(), time.time()
    t = until - until % WEEK
    newest = True
    while t + WEEK > since:
        end = t + WEEK
        key = f"bingx|{coin.upper()}|{int(t)}|{int(end)}"
        rows = _hist_cache.get(key)
        if rows is None:
            try:
                rows = await fetch(max(t, since) if strict else t, min(end - 0.001, max(until, now)))
            except ExchangeError as e:
                if strict or newest or _is_net_error(e) or _is_rate_limit(e):
                    raise
                break
            if end < now - 600 and (not strict or t >= since):  # неделя закончилась — больше не изменится
                _hist_cache[key] = [{k: x.get(k) for k in _BX_FIELDS if k in x} for x in rows]
        for x in rows:
            if x.get("id") not in seen and since <= float(x["time"]) / 1000 <= until:
                seen.add(x.get("id"))
                out.append(x)
        t, newest = t - WEEK, False
    return out


def _bx_events(coin, fills):
    """Исполнения BingX в виде сделок учёта: (время, биржа, сторона, монет, $, комиссия монетами)."""
    ev = []
    for x in fills:
        side = "buy" if str(x.get("isBuyer")).lower() == "true" else "sell"
        q, usd, fee, coin_fee = D(str(x["qty"])), D(str(x["quoteQty"])), abs(D(str(x.get("commission") or 0))), D(0)
        fc = str(x.get("commissionAsset") or "").upper()
        if fc == "USDT":
            usd += fee if side == "buy" else -fee
        elif fc == coin.upper():
            coin_fee = fee
        ev.append((float(x["time"]) / 1000, "BingX", side, q, usd, coin_fee))
    return ev


async def bxs_sold_since(sym, since, until=None):
    ev = [x for x in _bx_events(_bxc(sym), await _bx_fills(_bxc(sym), since, until or time.time())) if x[2] == "sell"]
    return sum((x[3] for x in ev), D(0)), sum((x[4] for x in ev), D(0))


async def bx_all_balances():
    """Все монеты на BingX: спот + счёт Fund."""
    spot, fund = await asyncio.gather(bx_req("/openApi/spot/v1/account/balance"), bx_req("/openApi/fund/v1/account/balance"))
    out = {}
    for b in ((spot or {}).get("balances") or []) + ((fund or {}).get("assets") or [] if isinstance(fund, dict) else fund or []):
        v = D(str(b.get("free") or 0)) + D(str(b.get("locked") or 0))
        if v > 0:
            c = str(b.get("asset", "")).upper()
            out[c] = out.get(c, D(0)) + v
    return out


async def bxs_flash_none(coin, since, until=None):
    return D(0), D(0)


async def bx_wait_final(coin, oid, timeout=15):
    deadline = time.time() + timeout
    while True:
        o = await bx_order(coin, oid)
        if o["state"] in BX_FINAL or time.time() > deadline:
            return o
        await asyncio.sleep(1)


async def bx_withdraw(coin, network, address, memo, amount, wallet=15):
    """wallet — с какого счёта BingX: 15 — спот, 1 — Fund."""
    p = {"coin": coin.upper(), "network": network, "address": address, "amount": dstr(amount), "walletType": wallet}
    if memo:
        p["addressTag"] = memo
    r = await bx_req("/openApi/wallets/v1/capital/withdraw/apply", p, "POST") or {}
    if not r.get("id"):
        raise ExchangeError(f"BingX не вернул номер вывода: {str(r)[:150]}")
    return str(r["id"])


async def bx_withdrawals(coin, since):
    rows = await bx_req("/openApi/api/v3/capital/withdraw/history",
                        {"coin": coin.upper(), "startTime": int(since * 1000), "limit": 100})
    if isinstance(rows, dict):
        rows = rows.get("data") or rows.get("list") or []
    return rows or []


async def bx_route(coin):
    """Сеть для прямого вывода BingX → Gate: общая сеть, где на BingX открыт вывод, а на Gate — депозит.
    {"net" (код сети BingX), "title", "gate_chain", "fee", "min", "step", "memo", "contract"}; иначе ExchangeError."""
    bx = (await exchanges.nets_bingx(http())).get(coin.upper())
    if not bx:
        err = exchanges._nets_cache["bingx"].get("err")
        raise ExchangeError(f"BingX не отдал сети {coin}" + (f": {err}" if err else ""))
    gnets = await gate_networks(coin)
    if not gnets:
        raise ExchangeError(f"на Gate нет сетей {coin}")
    gate = [{"names": list(gate_net_names(n)), "deposit": bool(n["deposit_ok"]), "withdraw": True, "fee": None,
             "ca": n.get("contract") or None, "chain": n["chain"]} for n in gnets]
    r = scanner_quality.find_route_any(bx, gate, coin)
    if r["state"] != "open" or not r.get("best"):
        why = {"closed": "нет общей сети, где открыт вывод BingX и депозит Gate",
               "nomatch": "сети BingX и Gate не сопоставились", "nodata": "сети неизвестны"}.get(r["state"], r["state"])
        raise ExchangeError(f"{coin}: {why}")
    if r["contract"] == "mismatch":
        raise ExchangeError(f"{coin}: контракты на BingX и Gate разные")
    b, g = r["best"]["buy"], r["best"]["sell"]
    if b.get("fee") is None:
        raise ExchangeError(f"{coin}: BingX не отдал комиссию вывода")
    try:
        step = D(1) / (D(10) ** int(b.get("prec"))) if b.get("prec") not in (None, "") else D("0.00000001")
    except Exception:
        step = D("0.00000001")
    return {"net": b.get("network") or (b.get("names") or [""])[0], "title": (b.get("names") or ["?"])[-1] or b.get("network"),
            "gate_chain": g["chain"], "fee": str(D(str(b["fee"]))), "min": str(D(str(b.get("min") or 0))),
            "step": str(step), "memo": bool(b.get("memo")), "contract": r["contract"]}


async def bx_gate_address(coin, route):
    address, memo = await gate_deposit_address(coin, {"chain": route["gate_chain"]})
    if memo and not route.get("memo"):
        raise ExchangeError(f"Gate требует memo для {coin} в сети {route['gate_chain']}, а BingX в сети "
                            f"{route['net']} memo не принимает — вывод потерялся бы, не вывожу")
    return address, memo


async def bx_buy_step(d):
    """Покупка на BingX: выкупаем продавцов по цене, при которой после комиссии вывода остаётся заданный %
    к лучшему покупателю на Gate (как buy_step у HTX, без стоящих ордеров)."""
    coin, cfg = d["coin"], d["cfg"]
    info = await bx_symbol(coin)
    tick = info["tick"]
    if d["ioc"]:
        # Ответ на постановку не дошёл (сбой / рестарт) — ищем ордер по нашему id, второй раз не покупаем.
        if d["ioc"] == "pending":
            try:
                o = await bx_order(coin, cid=d.get("ioc_cid"))
            except ExchangeError:
                o = None
            if o and o["id"]:
                d["ioc"] = o["id"]
            elif time.time() - d.get("ioc_at", 0) < 60:
                return
            else:
                d["ioc"], d["buying"] = None, False
                await notify(f"⚠️ <b>{coin}</b>: сбой в момент отправки ордера на BingX, ордер не нашёл — "
                             f"проверь BingX вручную. Дальше бот не покупает.")
                return
        if d["ioc"]:
            st = await bx_wait_final(coin, d["ioc"])
            if st["state"] not in BX_FINAL:
                return
            _bx_take_fill(d, st)
            d["ioc"] = None
    if d.pop("stop_req", None) or coin_stopped(coin):
        await _stop_buying(d, STOP_WHY)
        return
    (gbids, _), (_, asks) = await asyncio.gather(gate_depth(gsym(coin)), bx_depth(coin))
    if not gbids:
        return
    gbids = bids_after(gbids, held_qty(d))
    if not gbids:
        await _idle(d, "наши же монеты в пути заберут всех покупателей на бирже продажи")
        return
    free_usdt, _ = await bx_balance("USDT")
    budget = free_usdt * D("0.995")
    pct = D(str(d["buy_pct"])) if d.get("buy_pct") and d.get("buy_until", 0) > time.time() else D(str(cfg["pct"]))
    by_button = d.get("buy_pct") and d.get("buy_until", 0) > time.time()
    if not by_button and asks and asks[0][0] <= gbids[0][0] * _ref_ratio(cfg) / (1 + pct / 100):
        pct = await spike_floor(coin, cfg, pct)  # рывок на Gate — нужен спред больше
    if _worth_withdrawing(d, gbids[0][0]):
        await bx_withdraw_batch(d)
        if not d["buying"]:
            return
    if budget < 5:
        await _stop_buying(d, "весь USDT на BingX потрачен")
        return
    if not info["buy_ok"]:
        await _stop_buying(d, "BingX закрыл покупку этой пары через API")
        return
    wd_fee, unw_c = D(d["wd_fee"]), _dd(d, "unw_cost")
    cap_pct = pct
    qty = cost = D(0)
    last = cap = None
    for _ in range(5):
        cap = round_down(gbids[0][0] * _ref_ratio(cfg) / (1 + cap_pct / 100), tick)
        qty, cost, last = plan_buy(asks, cap, budget, gbids, cap_pct)
        need_pct = pct + (fee_extra_pct(wd_fee, gbids[0][0], unw_c + cost) if unw_c + cost > 0 else D(0))
        if need_pct <= cap_pct + D("0.0001"):
            break
        cap_pct = need_pct
    else:
        qty = D(0)
    wd_min = D(d.get("wd_min") or 0) + wd_fee
    if qty <= 0 or cost <= 0 or _dd(d, "unw_qty") + qty * D("0.997") < wd_min:
        await _idle(d, "продавцов на BingX по цене, выгодной с учётом комиссии вывода, нет")
        return
    if _buy_too_small(d, qty, gbids[0][0]):
        await _idle(d, f"у продавцов меньше, чем потом примет биржа продажи (ордер от {fmt(D(d['sell_min']))}$)")
        return
    price = min(cap, round_up(last, tick)) if last is not None else cap
    qty = round_down(qty, info["step"])
    if info["max_value"] and qty * price > info["max_value"]:
        qty = round_down(info["max_value"] / price, info["step"])  # остальное — следующим ордером
    if qty <= 0 or qty * price < max(info["min_value"], D(1)):
        await _idle(d, "у продавцов меньше минимального ордера BingX")
        return
    _not_halted()
    d["ioc"], d["ioc_cid"], d["ioc_at"] = "pending", "bx" + uuid.uuid4().hex[:20], time.time()
    await save()
    try:
        d["ioc"] = await bx_place_ioc(coin, qty, price, d["ioc_cid"])
    except Exception as e:
        if isinstance(e, ExchangeError) and not _is_net_error(e):
            d["ioc"] = None  # биржа явно отказала — ордера нет
        await save()
        raise
    await save()
    st = await bx_wait_final(coin, d["ioc"])
    if st["state"] not in BX_FINAL:
        return  # дочитаем на следующем шаге
    d["ioc"] = None
    _bx_take_fill(d, st)
    _dl_add("fill", lambda: {"c": coin, "ev": "buy", "ex": "bingx", "id": d["id"], "q": float(st["filled"]),
                             "usd": float(st["cash"]), "plan_q": float(qty), "plan_usd": float(cost),
                             "price": float(price), "pct": float(cap_pct), "budget": float(budget),
                             "ha": float(asks[0][0]), "gb": float(gbids[0][0])})
    if st["filled"] > 0:
        d["idle_since"] = None
        await deal_note(d, f"🟢 <b>{coin}</b>: выкупил на BingX {fmt(st['filled'])} шт. на {fmt(st['cash'])}$ "
                     f"(ср. {fmt(st['cash'] / st['filled'])})")
    else:
        await _idle(d, "ордер на BingX исполняется на 0")


def _bx_take_fill(d, st):
    if st["filled"] > 0:
        # Для /arb_stats: покупки BingX в истории HTX/Gate не видны — иначе продажа на Gate была бы «без покупки».
        bb = arb.setdefault("bx_buys", [])
        bb.append({"t": time.time(), "c": d["coin"], "q": str(st["filled"]), "usd": str(st["cash"])})
        del bb[:-1000]
        _add(d, "unw_qty", st["filled"])
        _add(d, "unw_cost", st["cash"])
        _add(d, "bought_qty", st["filled"])
        _add(d, "bought_cost", st["cash"])


async def bx_stop_buying(d, why):
    d["buying"] = False
    if _dd(d, "bought_qty") <= 0:
        why_not[d["coin"]] = (time.time(), f"сделка BingX закончилась без покупки: {why}")
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    if unw_q > 0:
        try:
            gbids, _ = await gate_depth(gsym(d["coin"]))
            mbid = gbids[0][0] if gbids else D(0)
        except Exception:
            mbid = D(0)
        if d.get("bx_try") or _worth_withdrawing(d, mbid, final=True):
            try:
                await bx_withdraw_batch(d)
            except Exception:
                if _dd(d, "unw_qty") > 0 and not d.get("bx_wd_retry_at"):
                    d["bx_wd_retry_at"] = time.time() + 15  # связь моргнула: купленное ещё на BingX, повторим
                    await save()
                raise
            if _dd(d, "unw_qty") > 0 and not d.get("bx_wd_retry_at"):
                # BingX не дал вывести ни одну сумму (после торговой комиссии монетами меньше минимума вывода)
                left_q, left_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
                d["unw_qty"] = d["unw_cost"] = "0"
                await notify(f"ℹ️ <b>{d['coin']}</b>: {fmt(left_q)} шт. (на {fmt(left_c)}$) вывести с BingX не вышло — "
                             f"после комиссий меньше минимума вывода BingX ({d['bx']['min']} шт.). Лежат на BingX — "
                             f"продай или выведи сам.")
        elif unw_c < 1:
            d["unw_qty"] = d["unw_cost"] = "0"
        else:
            d["unw_qty"] = d["unw_cost"] = "0"
            await notify(f"ℹ️ <b>{d['coin']}</b>: покупка на BingX закончена ({why}). {fmt(unw_q)} шт. на {fmt(unw_c)}$ "
                         f"не вывожу: меньше минимума вывода BingX или комиссия вывода съест выгоду. "
                         f"Лежат на BingX — разберись вручную.")
            await save()
            return
    if _dd(d, "bought_qty") > 0:
        print(f"[arb] {d['coin']}: покупка на BingX закончена ({why}), всего на {fmt(d['bought_cost'])}$", flush=True)


async def bx_withdraw_batch(d):
    """Вывод купленного с BingX сразу на депозит Gate. Сначала пробуем вывести всё (если BingX берёт комиссию
    из суммы — на Gate придёт сумма минус комиссия), не принял — сумму за вычетом комиссии (тогда придёт вся)."""
    if halted():
        d["bx_wd_retry_at"] = time.time()
        raise Halted(HALT_WHY)
    if time.time() < d.get("bx_wd_retry_at", 0):
        return  # BingX отказал в выводе — повтор по таймеру
    coin, route = d["coin"], d["bx"]
    free, _ = await bx_balance(coin)
    unw_q, unw_c = _dd(d, "unw_qty"), _dd(d, "unw_cost")
    if d.get("bx_wd_retry_at") and d.get("bx_wd_tries", 0) >= 3 and free < unw_q * D("0.5"):
        # (не раньше 3-й попытки: после отклонённого вывода BingX возвращает монеты на баланс не мгновенно)
        # Пока ждали повтора, монеты ушли с BingX мимо бота (продал / вывел сам) — больше не выводим.
        d["unw_qty"] = d["unw_cost"] = "0"
        d.pop("bx_wd_retry_at", None)
        await notify(f"ℹ️ <b>{coin}</b>: монеты сделки ушли с BingX мимо бота (на BingX {fmt(free)} шт.) — "
                     f"больше их не вывожу.")
        await save()
        return
    fee, wmin, step = D(route["fee"]), D(route["min"]), D(route["step"])
    base = min(free, unw_q)
    wid, errors, amount, inside = None, [], D(0), True

    async def lost(why):
        """Ответа нет: ушёл вывод или нет — неизвестно. Через 15 сек. спросим историю BingX."""
        print(f"[arb] вывод {coin} с BingX: {why} — проверю по истории", flush=True)
        d["bx_wd_retry_at"] = time.time() + 15
        await save()

    async def find(t):
        rows = await bx_withdrawals(coin, t["t"] - 10)
        return next((str(x.get("id")) for x in rows if str(x.get("status")) not in {str(f) for f in BX_WD_FAIL}
                     and abs(D(str(x.get("amount") or 0)) - D(t["amount"])) <= D(t["amount"]) * D("0.02")), None)

    t = d.get("bx_try")  # прошлый запрос на вывод остался без ответа
    if t:
        try:
            wid = await find(t)
        except Exception as e:
            return await lost(_err(e)[:100])
        if wid:
            amount, inside = D(t["amount"]), t["inside"]
        elif time.time() - t["t"] < 60:
            return await lost("в истории пока не видно")
        else:
            d.pop("bx_try")
    if wid is None and _stopping["on"]:
        d["bx_wd_retry_at"] = time.time()
        return
    address, memo = await bx_gate_address(coin, route)
    for x, inside in ((base, True), (base - fee, False), ((base - fee) * D("0.99"), False),
                      ((base - fee) * D("0.97"), False)) if wid is None else ():
        amount = round_down(x, step)
        if amount <= 0 or amount < wmin or amount <= fee:
            continue
        d["bx_try"] = {"t": time.time(), "amount": str(amount), "inside": inside}
        await save()
        try:
            with sending(f"вывод {coin} с BingX"):
                wid = await bx_withdraw(coin, route["net"], address, memo, amount)
            break
        except Exception as e:
            if isinstance(e, ExchangeError) and not _is_net_error(e):
                d.pop("bx_try", None)
                errors.append(str(e))
                await asyncio.sleep(1)
                continue
            await asyncio.sleep(3)
            try:
                wid = await find(d["bx_try"])
                if not wid and (await bx_balance(coin))[0] < free - amount * D("0.9"):
                    wid = "unknown"  # ответ не дошёл, а монеты с баланса ушли — вывод принят
            except Exception:
                wid = None
            if not wid:
                return await lost(_err(e)[:100])
            break
    if wid is None:
        if not errors:
            return  # меньше минимума вывода — копим дальше
        # Купленное не бросаем: покупку останавливаем, вывод повторяем каждые BX_WD_RETRY_SEC (например, пока
        # ты добавляешь адрес Gate в белый список BingX). Продашь/выведешь сам — бот увидит и перестанет.
        d["buying"] = False
        d["bx_wd_tries"] = d.get("bx_wd_tries", 0) + 1
        if d["bx_wd_tries"] >= BX_WD_MAX_TRIES:
            d.pop("bx_wd_retry_at", None)
            d["unw_qty"] = d["unw_cost"] = "0"
            await notify(f"⛔ <b>{coin}</b>: BingX {BX_WD_MAX_TRIES} раз (2 ч.) не принял вывод на Gate: "
                         f"<code>{html.escape(errors[-1][:300])}</code>\nБольше не пробую: {fmt(unw_q)} шт. "
                         f"(куплено на {fmt(unw_c)}$) остаются на BingX — продай или выведи сам.")
            await save()
            return
        d["bx_wd_retry_at"] = time.time() + BX_WD_RETRY_SEC
        await note_once(f"bxwd:{coin}", f"⛔ <b>{coin}</b>: BingX не принял вывод на Gate: <code>{html.escape(errors[-1][:300])}</code>\n"
                     f"Покупку остановил. {fmt(unw_q)} шт. (куплено на {fmt(unw_c)}$) на BingX — пробую вывести снова "
                     f"каждые {BX_WD_RETRY_SEC // 60} мин. Продашь или выведешь сам — бот это увидит."
                     + ("\nЕсли BingX просит адрес в белом списке — добавь на BingX адрес депозита Gate "
                        f"<code>{html.escape(address)}</code>" + (f" (memo <code>{html.escape(memo)}</code>)" if memo else "")
                        if re.search(r"white|address book|whitelist|адрес", errors[-1], re.I) else ""), every=3600)
        await save()
        return
    d.pop("bx_try", None)
    if d.pop("bx_wd_retry_at", None) and d.pop("bx_wd_tries", 0):
        await notify(f"✅ <b>{coin}</b>: BingX принял вывод — вывожу.")
    got = amount - fee if inside else amount
    d["batches"].append({"id": wid, "at": time.time(), "amount": str(got), "qty": str(got), "sent": str(amount),
                         "bought": str(unw_q), "cost": str(unw_c), "ok": False, "fwd": False, "direct": True})
    d["unw_qty"] = d["unw_cost"] = "0"
    await save()
    _dl_add("fill", lambda: {"c": coin, "ev": "wd", "ex": "bingx", "id": d["id"], "q": float(amount),
                             "usd": float(unw_c), "fee": float(fee), "chain": route["net"]})
    await deal_note(d, f"📤 <b>{coin}</b>: вывожу с BingX сразу на Gate {fmt(amount)} шт. (куплено {fmt(unw_q)} шт. на "
                 f"{fmt(unw_c)}$; комиссия вывода {fmt(fee)} шт.; на Gate придёт ~{fmt(got)}, безубыток "
                 f"{fmt(unw_c / got)}) в сети {html.escape(route['net'])}"
                 + (f", memo <code>{html.escape(memo)}</code>" if memo else "") + ".")


BX_WD_WARN_SEC = 1800
BX_WD_RETRY_SEC = 300
BX_WD_MAX_TRIES = 24      # 2 ч. повторов вывода с BingX — дальше монеты оставляем тебе
BX_WD_STALE_SEC = 24 * 3600


async def bx_check_batches(d):
    """Выводы с BingX: выполнен — партия считается отправленной на Gate (дальше её ждёт продажа на Gate);
    отклонён — монеты вернулись на баланс BingX, сообщаем."""
    pending = [b for b in d["batches"] if not b["ok"]]
    if not pending or time.time() - d.get("bx_wd_check", 0) < 15:
        return
    d["bx_wd_check"] = time.time()
    coin = d["coin"]
    rows = await bx_withdrawals(coin, min(b["at"] for b in pending) - 600)
    for b in pending:
        rec = None
        if b["id"] != "unknown":
            rec = next((r for r in rows if str(r.get("id")) == b["id"]), None)
        else:
            rec = next((r for r in rows if abs(D(str(r.get("amount") or 0)) - D(b.get("sent") or b["amount"]))
                        <= D(b["amount"]) * D("0.02")), None)
            if rec:
                b["id"] = str(rec.get("id"))
        if rec is None:
            if time.time() - b["at"] > BX_WD_WARN_SEC and not b.get("warned"):
                b["warned"] = True
                await notify(f"⏳ <b>{coin}</b>: вывод с BingX за 30 мин. не появился в истории выводов BingX — "
                             f"проверь BingX вручную. Продолжаю ждать.")
            continue
        try:
            st = int(rec.get("status"))
        except (TypeError, ValueError):
            st = None
        stale = st not in BX_WD_OK and not rec.get("txId") and time.time() - b["at"] > BX_WD_STALE_SEC
        if st in BX_WD_FAIL or stale:
            # Отклонён / отменён (или сутки без движения): монеты вернулись на BingX — снова «не выведены»,
            # бот повторит вывод (с лимитом попыток, как при отказе в приёме).
            d["batches"].remove(b)
            _add(d, "unw_qty", D(b.get("sent") or b["amount"]))
            _add(d, "unw_cost", b["cost"])
            d["bx_wd_retry_at"] = time.time() + BX_WD_RETRY_SEC
            await notify(f"⛔ <b>{coin}</b>: BingX {'не выполнил вывод за сутки (статус ' + str(st) + ')' if stale else 'отклонил вывод'} "
                         f"{fmt(b.get('sent') or b['amount'])} шт. на Gate"
                         + (f": {html.escape(str(rec.get('info'))[:200])}" if rec.get("info") else "")
                         + f". Монеты должны вернуться на баланс BingX — пробую вывести снова через "
                           f"{BX_WD_RETRY_SEC // 60} мин.")
            continue
        if st in BX_WD_OK or (rec.get("txId") and st not in BX_WD_FAIL):
            b["ok"] = b["fwd"] = True
            b["ok_at"] = b["fwd_at"] = time.time()
            _add(d, "qty", b["qty"])
            _add(d, "cost", b["cost"])
            _add(d, "forwarded", b["amount"])
            _dl_add("fill", lambda: {"c": coin, "ev": "wd_ok", "ex": "bingx", "id": d["id"], "q": float(D(b["amount"])),
                                     "after": round(b["ok_at"] - b["at"], 1)})
            d["card_tx"] = str(rec.get("txId") or "")
            await deal_note(d, f"🚚 <b>{coin}</b>: вывод с BingX выполнен — {fmt(b['amount'])} шт. едут на Gate"
                         + (f"\ntx: <code>{html.escape(str(rec['txId']))}</code>" if rec.get("txId") else ""),
                         kb=None if d["sell_manual"] else InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                             text=venue_text("✋ Не продавать на Gate — продам сам"), callback_data=f"arbmanual:{d['id']}")]]))
        elif time.time() - b["at"] > BX_WD_WARN_SEC and not b.get("warned"):
            b["warned"] = True
            await notify(f"⏳ <b>{coin}</b>: вывод с BingX висит 30 мин. (статус {st}) — продолжаю ждать.")


async def bx_start(coin, pct, secs=0, auto=False, venue="gate"):
    """Сделка BingX → Gate или BingX → Bybit (venue). Вся она — от сетей и адреса депозита до продажи — на этой бирже."""
    token = VENUE.set(venue)
    try:
        ok, text = await _bx_start(coin, pct, secs, auto, venue)
        return ok, venue_text(text)
    finally:
        VENUE.reset(token)


async def _bx_start(coin, pct, secs, auto, venue):
    """Сделка BingX → Gate по монете: (начата ли, текст ответа). secs — сколько докупать от pct («⚡»),
    0 — как у автоарбитража: покупка, пока есть продавцы; IDLE_SEC без них — конец покупки."""
    coin = coin.upper()
    if not auto:
        _unstop(coin)
    if not arb["enabled"]:
        return False, f"⚡ {coin}: автоарбитраж выключен — /arb on"
    if not store["loaded"]:
        return False, f"⚡ {coin}: данные ещё не прочитаны — сделку не начинаю, пока не прочитаю состояние"
    if coin_stopped(coin):
        return False, f"⚡ <b>{coin}</b>: {STOP_WHY} — вернуть: /arb_resume {coin}"
    if coin_paused(coin) or any(r.get("sell_coin") == coin or r.get("coin") == coin for r in rescues):
        return False, (f"⚡ <b>{coin}</b>: монета на паузе после аварии (или идёт аварийная продажа) — не торгую "
                       f"(/arb_resume {coin} — снять паузу).")
    if coin in deals:
        d = deals[coin]
        if not is_bx(d):
            return False, f"⚡ <b>{coin}</b>: по монете идёт сделка HTX → Gate — сделку BingX не начинаю."
        if (d.get("venue") or "gate") != venue:
            return False, f"⚡ <b>{coin}</b>: по монете уже идёт сделка BingX с продажей на другой бирже."
        if not secs:
            if not auto or not deal_smooth(d):
                return False, f"⚡ <b>{coin}</b>: сделка BingX по ней уже идёт."
            d["cfg"]["pct"] = float(pct)
            d.pop("buy_pct", None)
            d.pop("buy_until", None)
            d["buying"], d["idle_since"] = True, None
            await save()
            return True, f"{coin}: покупаю ещё, не дожидаясь прошлой партии"
        text = _reopen_text(coin, d, pct, secs).replace("докупаю в неё", "докупаю на BingX в неё")
        await save()
        return True, text
    if not exchanges.BINGX["key"]:
        return False, (f"⚡ <b>{coin}</b>: ключ BingX не задан — /arb_key bingx КЛЮЧ СЕКРЕТ "
                       f"(права «Спот: торговля» и «Вывод», IP сервера в белом списке ключа).")
    if venue == "bybit" and not exchanges.BYBIT["key"]:
        return False, f"⚡ <b>{coin}</b>: ключ Bybit не задан — /arb_key bybit КЛЮЧ СЕКРЕТ"
    try:
        route = await bx_route(coin)
        if auto and route["contract"] != "ok":
            return False, f"{coin}: контракт на BingX и Gate не совпал автоматически — сам не беру"
        info = await bx_symbol(coin)
        if not info["buy_ok"]:
            return False, f"{coin}: BingX не даёт покупать эту пару через API"
        sell_info = await gate_symbol(gsym(coin))
        address, memo = await bx_gate_address(coin, route)
        usdt, _ = await bx_balance("USDT")
        await gate_free(coin)
    except Exception as e:
        if is_auth_error(e) or "100413" in str(e) or "100419" in str(e) or "permission" in str(e).lower():
            return False, (f"⛔ <b>{coin}</b>: BingX/Gate не пускает ключ: <code>{html.escape(_err(e)[:200])}</code>\n"
                           f"Ключу BingX нужны права «Спот: торговля» и «Вывод» и IP сервера в белом списке.")
        return False, f"⛔ <b>{coin}</b>: сделку BingX начать нельзя — {html.escape(_err(e)[:250])}"
    if usdt < 5:
        return False, f"⚡ <b>{coin}</b>: на BingX свободно только {fmt(usdt)} USDT — нечем покупать."
    if arb["dry_run"]:
        return False, (f"🧪 <b>ТЕСТ</b> · <b>{coin}</b>: купил бы на BingX (от {pct:g}%) и вывел бы сразу на Gate в сети "
                       f"{html.escape(route['net'])} → <code>{html.escape(address)}</code>"
                       + (f" memo <code>{html.escape(memo)}</code>" if memo else "")
                       + f". USDT на BingX: {fmt(usdt)}. Реальные сделки: /arb on")
    if coin in deals:
        return False, f"⚡ <b>{coin}</b>: сделка по ней уже началась, пока я проверял сети."
    if coin in _fix_busy:
        return False, f"⚡ <b>{coin}</b>: сначала вывожу с HTX то, что уже куплено. Нажми ещё раз через минуту."
    cfg = {"pct": float(pct), "net": None, "probe": 0, "bx_auto": bool(auto), "spike_ok": not auto, "slow_net": bx_slow_net(route)}
    if auto and cfg["slow_net"] and await spike_floor(coin, cfg, D(str(pct))) >= SPIKE_NO:
        return False, f"{coin}: {spike_text(coin, cfg) or 'не получил свечи — не знаю, был ли рывок'}"
    d = new_deal(coin, cfg, {"token": None})
    d.update(venue=venue, buy_ex="bingx", bx=route, wd_fee=route["fee"], wd_min=route["min"], decimals=0,
             sell_min=str(sell_info.get("min_value") or 0))
    if secs:
        d["buy_pct"], d["buy_until"] = float(pct), time.time() + secs
    d["loud"] = not auto
    deals[coin] = d
    await save()
    spawn(run_deal(d))
    return True, (f"⚡ <b>{coin}</b>: сделка BingX → Gate начата — покупаю на BingX от {pct:g}%"
                  + (f" {secs // 60} мин." if secs else "") + f", вывод сразу на Gate в сети "
                  f"{html.escape(route['net'])}" + (" (с memo)" if memo else "")
                  + f", продажа на Gate. USDT на BingX: {fmt(usdt)}.")


async def bx_key_rights():
    """Что ключ BingX может для сделок: баланс USDT спота и права по ответу BingX. Строка для сообщения."""
    out = []
    try:
        usdt, _ = await bx_balance("USDT")
        out.append(f"Баланс спота BingX виден: {fmt(usdt)} USDT.")
    except Exception as e:
        out.append(f"⚠️ Баланс спота BingX не читается: <code>{html.escape(_err(e)[:150])}</code>")
    for path, title in (("/openApi/v1/account/apiPermissions", "Права ключа"),
                        ("/openApi/v1/account/apiRestrictions", "Ограничения ключа")):
        try:
            got = await exchanges.bingx_signed(http(), path, raw=True)  # весь ответ: данные бывают не в «data»
            got = {k: v for k, v in got.items() if k not in ("timestamp", "debugMsg")} if isinstance(got, dict) else got
            out.append(f"{title} (ответ BingX): <code>{html.escape(json.dumps(got, ensure_ascii=False)[:400])}</code>")
        except Exception as e:
            out.append(f"{title}: BingX не отдал (<code>{html.escape(_err(e)[:100])}</code>)")
    out.append("Для сделок BingX → Gate ключу нужны «Спот: торговля» и «Вывод»; если BingX требует белый список "
               "адресов вывода — добавь туда адреса депозита Gate.")
    return "\n".join(out)


_bx_usdt = {"t": 0.0, "v": None}


async def bx_money(want=None):
    """Для сигнала: сколько USDT свободно на BingX и хватит ли на want $. '' — не узнали."""
    if not exchanges.BINGX["key"]:
        return ""
    try:
        if time.time() - _bx_usdt["t"] > 60:
            _bx_usdt.update(v=(await asyncio.wait_for(bx_balance("USDT"), 8))[0], t=time.time())
    except Exception:
        return ""
    have = _bx_usdt["v"]
    if have < 5:
        return f"❗️ <b>На BingX нет денег</b>: свободно {float(have):.2f} USDT. Переведи туда USDT, иначе покупать не на что."
    if want and have < D(str(want)) * D("0.9"):
        return f"⚠️ На BingX свободно {float(have):.2f} USDT, а прокрутить можно ~{float(want):.0f}$ — куплю только часть."
    return f"💰 На BingX свободно {float(have):.2f} USDT"


async def bx_auto(coin, contract, halal_v, net_spread, trade_fees, market_ok, want=None, venue="gate"):
    """Сигнал BingX → Gate / Bybit → автоарбитраж всего рынка (те же условия, что у HTX → Gate). Строка для сигнала."""
    head = "🤖 Автоарбитраж BingX: "
    if not arb.get("bx_on", True):
        return head + "выключен (/arb_set bingx on)"
    if not exchanges.BINGX["key"]:
        return head + "не беру — ключ BingX не задан (/arb_key bingx)"
    if venue == "bybit" and not exchanges.BYBIT["key"]:
        return head + "не беру — ключ Bybit не задан (/arb_key bybit)"
    old = deals.get(coin.upper())
    if old and not (is_bx(old) and (old.get("venue") or "gate") == venue and deal_smooth(old)):
        return head + "по монете уже идёт сделка"
    if any(is_bx(x) and x.get("buying") for x in deals.values()):
        return head + "не беру — идёт покупка в другой сделке BingX"
    if contract != "ok":
        return head + f"не беру — контракт на BingX и {'Bybit' if venue == 'bybit' else 'Gate'} не сверен"
    if not halal_v or halal_v.get("status") != "halal":
        return head + "не беру — не подтверждено халяль"
    need = D(str(arb.get("auto_net_pct", 3)))
    if net_spread is None or D(str(net_spread)) < need:
        return head + "не беру — чистый спред ниже порога %s%% (/arb_auto)" % fmt(need)
    if not market_ok:
        return head + "не беру — рынок (медиана) не подтвердил цену"
    try:
        with in_venue(venue):  # свечи — той биржи, где будем продавать
            await spike_refresh(coin.upper())
    except Exception as e:
        return head + "не беру — не получил свечи Gate: " + html.escape(_err(e)[:80])
    hit = _spike_now(coin.upper())
    if hit and D(str(net_spread)) < D(str(hit[0])):
        return head + "не беру — " + spike_text(coin.upper())
    _bx_usdt["t"] = 0.0  # перед покупкой — свежий баланс
    money = await bx_money(want)
    if "нет денег" in money:
        return head + "<b>хотел купить, но не на что</b>"  # сколько свободно — отдельной строкой рядом
    ok, text = await bx_start(coin, float(need) + float(trade_fees), 0, auto=True, venue=venue)
    return head + (("<b>взял в работу</b>, покупаю при чистом спреде ≥ %s%%" % fmt(need)) if ok
                   else "не беру — " + re.sub(r"<[^>]+>", "", text)[:200])


# ---------- продажа на Gate ----------

async def _sell_place(d, sym, tif, qty, price, **meta):
    """Ордер на продажу с нашим номером, записанным до отправки: ответ может не дойти, а ордер — встать."""
    _not_halted()
    cid = "arb" + uuid.uuid4().hex[:20]
    d["sell_try"] = {"cid": cid, "tif": tif, "qty": str(qty), "price": str(price), "t": time.time(), "meta": meta}
    await save()
    try:
        oid = await gate_place(sym, "sell", tif, qty, price, cid=cid)
    except ExchangeError as e:
        if not _is_net_error(e):
            d.pop("sell_try", None)  # биржа явно отказала — ордера нет
        raise
    if tif != "ioc":  # у «продать сразу» номер помним, пока не учтём исполнение
        d.pop("sell_try", None)
    return oid


async def _sell_recover(d, sym):
    """Прошлый ордер на продажу остался без ответа: ищем его по нашему номеру. False — пока неизвестно, не продаём."""
    t = d["sell_try"]
    try:
        o = await gate_order_cid(sym, t["cid"])
    except Exception as e:
        print(f"[arb] {d['coin']}: ордер на продажу без ответа, спрошу снова: {_err(e)[:100]}", flush=True)
        return False
    if o is None:
        if time.time() - t["t"] < 15:
            return False  # биржа могла ещё не показать
        d.pop("sell_try")
    elif t["tif"] == "ioc" or o["status"] != "NEW":
        if o["status"] == "NEW":
            return False
        _add(d, "sold_qty", o["filled"])
        _add(d, "proceeds", o["quote"])
        d.pop("sell_try")
    else:
        d["sell"] = dict({"id": o["id"], "price": t["price"], "qty": t["qty"], "filled": "0", "quote": "0",
                          "placed": t["t"]}, **(t.get("meta") or {}))
        d.pop("sell_try")
    await save()
    return True


async def sell_step(d, alarm):
    if d.pop("manual_request", False) and not d["sell_manual"]:
        # Кнопка «продам сам»: снимаем свою лимитку и больше не продаём.
        if d["sell"]:
            try:
                await _sell_cancel(d, gsym(d['coin']))
            except Exception:
                d["manual_request"] = True  # не снялось — нажатие не забываем, повторим
                raise
        d["sell_manual"] = True
        await save()
        await notify(f"✋ <b>{d['coin']}</b>: продажу на Gate остановил — продаёшь сам. "
                     f"Итог сделки пришлю, когда монеты уйдут с Gate.")
    if d["sell_manual"]:
        if alarm["id"]:
            alarm_end(alarm["id"])
            alarm["id"] = None
        # Продаёшь сам: ждём, пока монеты сделки уйдут с Gate, — тогда итог.
        if time.time() - d["last_gate_check"] >= 30:
            d["last_gate_check"] = time.time()
            fwd = _dd(d, "forwarded")
            left = await gate_total(d["coin"]) - D(d["gate_baseline"])
            if fwd > 0 and left >= fwd * D("0.9"):
                d["manual_seen"] = True  # монеты дошли до Gate
            elif d.get("manual_seen") and left <= fwd * D("0.03") and not any(
                    not b["fwd"] for b in d["batches"]):
                d["manual_sold"] = True  # и ушли с Gate — продал
        return
    if _dd(d, "qty") <= 0:
        return
    if not d["sell"] and time.time() - d["last_gate_check"] < 3:
        return
    d["last_gate_check"] = time.time()
    coin, cfg = d["coin"], d["cfg"]
    sym = gsym(coin)
    if d.get("sell_try") and not await _sell_recover(d, sym):
        return
    info = await gate_symbol(sym)
    breakeven = deal_breakeven(d)
    target = breakeven * (1 + D(cfg["pct"]) / 100)

    # Учёт исполнений стоящей лесенки.
    s = d["sell"]
    if s:
        o = await gate_order(sym, s["id"])
        dq, dc = o["filled"] - D(s["filled"]), o["quote"] - D(s["quote"])
        if dq > 0:
            s["filled"], s["quote"] = str(o["filled"]), str(o["quote"])
            _add(d, "sold_qty", dq)
            _add(d, "proceeds", dc)
            _dl_add("fill", lambda: {"c": coin, "ev": "sell", "id": d["id"], "mode": s.get("mode") or "ladder",
                                     "q": float(dq), "usd": float(dc), "price": float(D(s["price"])),
                                     "be": float(breakeven), "stood": round(time.time() - s.get("placed", time.time()), 1)})
        if o["status"] == "FILLED":
            d["sell"] = None
        elif o["status"] in ("CANCELED", "PARTIALLY_CANCELED") and not s.get("self_cancel"):
            d["sell"] = None
            d["sell_manual"] = True
            await notify(f"ℹ️ <b>{coin}</b>: ордер на продажу на Gate отменён вручную — дальше продаёшь сам. "
                         f"Итог сделки пришлю, когда монеты будут проданы.")
            return

    free = await gate_free(coin)
    new = round_down(free - D(d["gate_baseline"]), info["step"])
    enough = lambda q, p: q > 0 and q >= info["min_qty"] and q * p >= info["min_value"]

    # 1) Новое зачисление — сразу по ордерам на покупку, пока держится процент.
    there = venue_title(d.get("venue"))
    if there != "Gate" and not d.get("credit_at") and not d.get("by_late") and d["batches"] \
            and all(b.get("fwd_at") and time.time() - b["fwd_at"] > 3 * 3600 for b in d["batches"]):
        d["by_late"] = True
        await notify(f"⚠️ <b>{coin}</b>: за 3 часа после отправки {there} не зачислил монеты. Проверь депозиты на {there}; если их "
                     f"там нет — напиши в поддержку {there}, tx из сообщения «🚚». Вернуть продажу на Gate: "
                     f"<code>/arb_sell {coin} gate</code> (для новых сделок).")
    if enough(new, breakeven) and not d.get("credit_at"):
        d["credit_at"] = time.time()
        dep_learn(d)
        if there != "Gate" and not by_ready(coin, d["venue"]) and not is_bx(d):  # с BingX — не с кошелька бота, это другая проверка
            if d["venue"] == "bingx":
                arb.setdefault("bxs_ok", {})[coin.upper()] = cfg.get("net")
            else:
                arb.setdefault("by_ok", {})[coin.upper()] = time.time()
            await notify(f"✅ <b>{coin}</b>: {there} зачислил депозит с кошелька бота за "
                         f"{(time.time() - max(b.get('fwd_at') or d['started'] for b in d['batches'])) / 60:.0f} мин. — следующие сделки на весь баланс.")
        _dl_add("fill", lambda: {"c": coin, "ev": "credit", "id": d["id"], "q": float(new),
                                 "after": round(d["credit_at"] - d["started"], 1)})
    if enough(new, breakeven):
        bids, _ = await gate_depth(sym)
        if bids and bids[0][0] >= target:
            price = round_up(target, info["tick"])
            oid = await _sell_place(d, sym, "ioc", new, price)
            o = await gate_wait_final(sym, oid)
            if o["status"] == "NEW":
                return  # биржа ещё не показала итог — дочитаем на следующем шаге по номеру ордера
            d.pop("sell_try", None)
            _add(d, "sold_qty", o["filled"])
            _add(d, "proceeds", o["quote"])
            new -= o["filled"]
            _dl_add("fill", lambda: {"c": coin, "ev": "sell", "id": d["id"], "mode": "ioc", "q": float(o["filled"]),
                                     "usd": float(o["quote"]), "want": float(new + o["filled"]), "price": float(price),
                                     "be": float(breakeven), "gb": float(bids[0][0]),
                                     "gd": [round(datalog.depth_usd(bids, bids[0][0], p_, "bid"), 2)
                                            for p_ in datalog.DEPTH_LEVELS]})
            if o["filled"] > 0:
                await deal_note(d, f"💰 <b>{coin}</b>: продано на Gate {fmt(o['filled'])} шт. на {fmt(o['quote'])}$ "
                             f"(≥ {fmt(price)}, цель +{cfg['pct']}%).")

    s = d["sell"]
    has_more = enough(new, breakeven)
    now = time.time()
    if not s and not has_more and not d["buying"] and not d["forwarding"] \
            and d["batches"] and all(b["ok"] and b["fwd"] for b in d["batches"]):
        left = _dd(d, "forwarded") - _dd(d, "sold_qty")
        # Чего на бирже ещё нет, то едет: маленькую последнюю партию (THETA 30.12, 75 шт.) принимали за хвост и бросали в пути.
        coming = (left - max(new, D(0))) * breakeven >= D("0.2") and left > _dd(d, "forwarded") * D("0.002") \
            and time.time() - max(b.get("fwd_at") or 0 for b in d["batches"]) < TAIL_WAIT_SEC
        if left * breakeven < info["min_value"] * 2 and _dd(d, "sold_qty") > 0 and not coming:
            # Непроданный хвост меньше минимального ордера Gate — продать его нельзя, сделка закончена.
            d["sell_dust"] = True
        elif 0 < new and max(left, new) * breakeven < info["min_value"] and time.time() - max(
                b.get("fwd_at") or 0 for b in d["batches"]) > 3600:
            # Монеты дошли, но вся партия меньше минимального ордера: сделка висела бы вечно и не давала покупать монету
            # (EGLD на 1.6$ — с 18 по 24.12).
            ok = await _sell_tail(d)
            await notify(f"ℹ️ <b>{coin}</b>: партия на {fmt(left * breakeven)}$ меньше минимального ордера биржи "
                         f"({fmt(info['min_value'])}$). " + (d["tail"] if ok else f"{fmt(new)} шт. продам вместе с другими остатками, когда наберётся на ордер.")
                         + " Сделку закрываю.")
            d["sell_dust"] = d["too_small"] = True
    if not s and not has_more:
        if d["ladder_since"] is not None or d.get("sell_pause_until"):
            d["ladder_since"] = None
            d["sell_pause_until"] = None
            d.pop("spam_off", None)
            if alarm["id"]:
                alarm_end(alarm["id"])
                alarm["id"] = None
        return

    # 2) Цели нет. Стакан не давим: лимитка никогда не ниже лучшего покупателя,
    #    так что за раз исполняется только он, а остаток стоит и ждёт новых.
    bids, asks = await gate_depth(sym)
    floor = round_up(breakeven * (1 - D(str(arb["floor_pct"])) / 100), info["tick"])
    live = [p for p, q in bids if p >= floor]
    many = len(live) >= SELL_MIN_BIDS

    async def replace(price, **meta):
        qty = new
        if d["sell"]:
            await _sell_cancel(d, sym)
            qty = round_down(await gate_free(coin) - D(d["gate_baseline"]), info["step"])
        if not enough(qty, price):
            return False
        oid = await _sell_place(d, sym, "gtc", qty, price, **meta)
        d["sell"] = dict({"id": oid, "price": str(_by_price.pop(oid, price)), "qty": str(qty), "filled": "0", "quote": "0",
                          "placed": now}, **meta)
        await save()
        return True

    if many:
        # 2а) Покупателей много (пусть и мелких): продаём по их ценам.
        d["ladder_since"] = None
        hold = SELL_HOLD_SEC
        if s and s.get("mode") == "bid":
            if now - s.get("placed", now) < hold:
                if has_more:  # доехали ещё монеты — ставим их туда же
                    await replace(D(s["price"]), mode="bid", stage=s.get("stage", 0), placed=s.get("placed"))
                return
            if s.get("stage", 0) == 0:
                # Следующий актуальный покупатель, но не дешевле −step_pct% от нашей цены.
                lim = max(D(s["price"]) * (1 - D(str(arb["step_pct"])) / 100), floor)
                nxt = [p for p in live if p >= lim]
                if nxt and await replace(nxt[0], mode="bid", stage=1):
                    await _sell_alarm(d, alarm, breakeven, floor, bids[0][0] if bids else None)
                    return
            # Постояли на обеих ценах — снимаем и ждём, пока появятся покупатели.
            await _sell_cancel(d, sym)
            d["sell_pause_until"] = now + SELL_PAUSE_SEC
            await save()
            return
        if s:  # стояла лесенка — переходим на продажу по покупателям
            await _sell_cancel(d, sym)
            new = round_down(await gate_free(coin) - D(d["gate_baseline"]), info["step"])
        if now < (d.get("sell_pause_until") or 0):
            return
        d["sell_pause_until"] = None
        if await replace(live[0], mode="bid", stage=0):
            await _sell_alarm(d, alarm, breakeven, floor, bids[0][0] if bids else None)
        return

    # 2б) Покупателей мало: лесенка от безубытка, −step_pct% каждые step_sec до пола,
    #     но тоже не ниже лучшего покупателя (иначе ордер съест весь стакан).
    if now < (d.get("sell_pause_until") or 0):
        return
    d["sell_pause_until"] = None
    if s and s.get("mode") == "bid":
        await _sell_cancel(d, sym)
        s = None
        new = round_down(await gate_free(coin) - D(d["gate_baseline"]), info["step"])
        has_more = enough(new, breakeven)
    if d["ladder_since"] is None:
        d["ladder_since"] = now
    k = int((now - d["ladder_since"]) // arb["step_sec"])
    my_price = D(s["price"]) if s else None
    others = [p for p, q in asks if p != my_price]
    price, _ = ladder_price(breakeven, k, arb["step_pct"], arb["floor_pct"],
                            others[0] if others else None, info["tick"])
    if bids and price < bids[0][0]:
        price = bids[0][0]
    if s and D(s["price"]) == price and not has_more:
        return
    if await replace(price, mode="ladder"):
        await _sell_alarm(d, alarm, breakeven, floor, bids[0][0] if bids else None)


async def _sell_cancel(d, sym):
    """Снимает свою лимитку продажи на Gate и учитывает, что по ней успело продаться."""
    s = d["sell"]
    if not s:
        return
    s["self_cancel"] = True
    await save()  # чтобы после рестарта своя отмена не выглядела ручной
    await gate_cancel(sym, s["id"])
    o = await gate_wait_final(sym, s["id"], timeout=5)
    _add(d, "sold_qty", o["filled"] - D(s["filled"]))
    _add(d, "proceeds", o["quote"] - D(s["quote"]))
    if o["status"] == "NEW":  # биржа ещё не сняла: следим за ордером дальше, снятие повторим
        s["filled"], s["quote"] = str(o["filled"]), str(o["quote"])
        raise asyncio.TimeoutError("биржа ещё не сняла ордер на продажу")
    d["sell"] = None


async def _sell_alarm(d, alarm, breakeven, floor, bid):
    """Плановой выгоды сейчас нет. Пока продаём не дешевле закупки — молчим; дороже покупателей нет — одно сообщение."""
    if bid is not None and bid >= breakeven:
        return
    price = D(d["sell"]["price"])
    if bid is None or bid < floor:
        text = (f"⚠️ <b>{d['coin']}</b>: цена на Gate упала ниже, чем я могу поставить. Покупают по {fmt(bid) if bid else '—'}, "
                f"а дешевле {fmt(floor)} я не продаю (закупка {fmt(breakeven)}). Мой ордер стоит по {fmt(price)} и ждёт покупателя.")
    else:
        text = (f"⚠️ <b>{d['coin']}</b>: цена на Gate упала ниже закупки. Продаю по {fmt(price)} "
                f"({(price / breakeven - 1) * 100:+.2f}% к закупке {fmt(breakeven)}), дешевле {fmt(floor)} не опускаю.")
    await note_once(f"selllow:{d['id']}{'x' if bid is None or bid < floor else ''}", text, every=6 * 3600)


TAIL_OVER = D("1.15")   # остаток меньше минимального ордера биржи: лимитку ставим не дороже покупателя больше чем на 15%


async def _sell_tail(d):
    """Сделка кончается, а на бирже продажи остались её монеты (меньше минимального ордера по рынку): ставим их лимиткой
    чуть дороже — так сумма дотягивает до минимума (CORE 25.12: 2.71$ при минимуме 3$). True — ордер стоит."""
    if d.get("sell_manual") or d.get("manual_sold") or d.get("sell") or d.get("sell_try") or halted() or d.get("gate_baseline") is None:
        return False
    try:
        coin, sym = d["coin"], gsym(d["coin"])
        info = await gate_symbol(sym)
        qty = round_down(await gate_free(coin) - D(d["gate_baseline"]), info["step"])
        be = deal_breakeven(d)
        if qty <= 0 or qty < info["min_qty"] or not be or qty * be < D("0.3"):
            return False
        bids, _ = await gate_depth(sym)
        if not bids:
            return False
        price = max(bids[0][0], round_up(be, info["tick"]))
        if qty * price < info["min_value"]:
            price = round_up(info["min_value"] / qty, info["tick"])
        if price > bids[0][0] * TAIL_OVER:
            return False
        oid = await gate_place(sym, "sell", "gtc", qty, price, cid="tail" + uuid.uuid4().hex[:16])
    except Exception as e:
        print(f"[arb] {d['coin']}: остаток не выставил: {_err(e)[:120]}", flush=True)
        return False
    tails = arb.setdefault("tails", [])
    tails.append({"t": time.time(), "c": coin, "v": d.get("venue") or "gate", "id": oid})
    del tails[:-30]
    d["tail"] = f"Остаток {fmt(qty)} шт. выставил лимиткой по {fmt(price)}: по рынку он меньше минимального ордера биржи."
    return True


# ---------- остатки прошлых сделок на бирже продажи ----------
#
# Монеты, которые не дали продать (меньше минимального ордера), раньше так и лежали: следующая сделка считает их «чужими».
# Теперь записываем и, как только по монете набралось на ордер, ставим одной лимиткой по закупке или лучше.

LEFT_EVERY = 120


async def left_add(d):
    """Сделка кончается, а её монеты остались на бирже продажи и ордера на них нет — запомнить."""
    if d.get("tail") or d.get("sell_manual") or d.get("manual_sold") or d.get("abandoned") or d.get("gate_baseline") is None:
        return
    be, q = deal_breakeven(d), _dd(d, "forwarded") - _dd(d, "sold_qty")
    try:
        q = min(q, await gate_free(d["coin"]) - D(d["gate_baseline"]))
    except Exception as e:
        print(f"[arb] {d['coin']}: остаток не проверил: {_err(e)[:100]}", flush=True)
    if not be or q * be < D("0.2"):
        return
    r = arb.setdefault("left", {}).setdefault(f"{d.get('venue') or 'gate'}:{d['coin']}", {"q": "0", "cost": "0"})
    r["q"], r["cost"] = str(D(r["q"]) + q), str(D(r["cost"]) + q * be)


async def left_step(key):
    venue, coin = key.split(":", 1)
    r, sym = arb["left"][key], gsym(coin)
    with in_venue(venue):
        info = await gate_symbol(sym)
        if r.get("oid"):
            o = await gate_order(sym, r["oid"])
            dq, dc = o["filled"] - D(r.get("filled") or 0), o["quote"] - D(r.get("quote") or 0)
            if dq > 0:
                unit = D(r["cost"]) / D(r["q"])
                r.update(filled=str(o["filled"]), quote=str(o["quote"]), q=str(D(r["q"]) - dq), cost=str(D(r["cost"]) - dq * unit))
                if venue != "gate":  # продажи на Gate отчёт видит сам
                    arb.setdefault("by_sells", []).append({"t": time.time(), "c": coin, "q": str(dq), "usd": str(dc), "ex": venue_title(venue)})
                await save()
            if o["status"] == "NEW" or o["status"] == "PARTIALLY_FILLED":
                if D(r["q"]) - (D(r["placed"]) - o["filled"]) < info["step"] or coin in deals or halted():
                    return
                r["self"] = 1
                await gate_cancel(sym, r["oid"])  # добавились новые остатки — переставим одним ордером (в следующий проход)
                return
            done = o["filled"]
            for k in ("oid", "filled", "quote"):
                r.pop(k, None)
            if o["status"] == "FILLED":
                await notify(f"🧹 <b>{coin}</b>: остатки прошлых сделок проданы на {venue_title(venue)}: {fmt(done)} шт. на {fmt(o['quote'].quantize(D('0.01')))}$.")
                if D(r["q"]) * D(r["price"]) < D("0.2"):
                    arb["left"].pop(key)
            elif not r.pop("self", None) and not r.pop("halt", None):
                arb["left"].pop(key)  # ордер снял человек — дальше он сам
            await save()
            return
        if coin in deals or halted() or arb["dry_run"]:
            return  # баланс монеты сейчас меряет сделка
        free = await gate_free(coin)
        unit = D(r["cost"]) / D(r["q"]) if D(r["q"]) > 0 else D(0)
        if free < D(r["q"]) * D("0.05") or unit <= 0:
            print(f"[arb] остатки {key}: записано {r['q']}, а на бирже {fmt(free)} — уже проданы или выведены, забываю", flush=True)
            arb["left"].pop(key)  # продал или вывел сам
            await save()
            return
        q = round_down(min(D(r["q"]), free), info["step"])
        bids, _ = await gate_depth(sym)
        price = max(bids[0][0] if bids else D(0), round_up(unit, info["tick"]))
        if q < info["min_qty"] or q * price < info["min_value"] or coin in deals:
            if r.get("seen") != str(q):
                r["seen"] = str(q)
                print(f"[arb] остатки {key}: {fmt(q)} шт. (записано {r['q']}, на бирже {fmt(free)}) — на ордер от {fmt(info['min_value'])}$ не хватает", flush=True)
            return
        r.update(q=str(q), cost=str(q * unit))
        r["oid"] = await gate_place(sym, "sell", "gtc", q, price, cid="left" + uuid.uuid4().hex[:16])
        r.update(placed=str(q), price=str(price))
        await save()
        await notify(f"🧹 <b>{coin}</b>: на {venue_title(venue)} накопились остатки прошлых сделок, {fmt(q)} шт. (закупка ~{fmt((q * unit).quantize(D('0.01')))}$). "
                     f"Поставил на продажу по {fmt(price)}" + (f", сейчас покупают по {fmt(bids[0][0])}" if bids and bids[0][0] < price else "") + ".")


async def left_loop():
    await asyncio.sleep(30)
    while True:
        if store["loaded"]:
            if arb.get("left_seed", 0) < 2:  # восемь партий CORE, застрявших на Gate 27–28.12, — до этого учёта
                arb["left_seed"] = 2
                if (arb.get("coins") or {}).get("CORE"):
                    arb.setdefault("left", {}).setdefault("gate:CORE", {"q": "1749", "cost": "13.66"})
            if arb["left_seed"] < 3:  # последние партии, брошенные в пути 30.12 (TLOS — две, THETA — одна): дошли, но не проданы
                arb["left_seed"] = 3
                for key, q, cost in (("bybit:THETA", "75.38", "7.62"), ("bingx:TLOS", "745.97", "4.78")):
                    if key.split(":")[1] in (arb.get("coins") or {}):
                        r = arb.setdefault("left", {}).setdefault(key, {"q": "0", "cost": "0"})
                        r["q"], r["cost"] = str(D(r["q"]) + D(q)), str(D(r["cost"]) + D(cost))
                await save()
            for key in list(arb.get("left") or {}):
                try:
                    await left_step(key)
                except Exception as e:
                    print(f"[arb] остатки {key}: {type(e).__name__} {_err(e)[:150]}", flush=True)
        await asyncio.sleep(LEFT_EVERY)


UNSETTLED_CHECK_SEC = 300       # сделки без найденных продаж: как часто перепроверять историю Gate
UNSETTLED_GIVE_UP_SEC = 2 * 86400  # и сколько всего ждать


def _px(usd, qty):
    """Средняя цена: 5 значащих цифр без экспоненты (у NFT цена 0.00000015771)."""
    return dstr(D(f"{D(usd) / D(qty):.4e}")) if D(qty) > 0 else "?"


TAIL_WAIT_SEC = 3 * 3600  # сколько ждать зачисления маленькой последней партии


@by_deal
async def finish_deal(d, recheck=False):
    """Итог сделки. True — итог отправлен (или считать нечего). False — продаж в истории Gate пока нет:
    сделка ждёт в arb["unsettled"], история перепроверяется каждые 5 мин. (и в /arb_stats)."""
    cost = _dd(d, "cost")
    if d.get("too_small"):
        return True  # продать нельзя — об этом уже написали
    if _dd(d, "qty") <= 0:
        return True  # ничего не вывели (или вывод не прошёл — тогда итог даст аварийная продажа)
    # Продано — по истории Gate: спот (бот или ты вручную) + «Конвертация».
    try:
        sold, proceeds = await deal_sales(d, until=(d.get("until_cap") or (deals.get(d["coin"]) or {}).get("started"))
                                          if recheck else None)
        # Свои продажи бот знает точно (по ордерам). История Gate сразу после продажи бывает неполной
        # (SCR: продано 9262 шт. на 154.46$, а в истории нашлось 5966 шт. — итог вышел −52$ вместо +2.5$).
        # Поэтому берём то, где продано больше: история нужна, чтобы увидеть ещё и твои ручные продажи.
        if _dd(d, "sold_qty") > sold:
            sold, proceeds = _dd(d, "sold_qty"), _dd(d, "proceeds")
    except Exception as e:
        print(f"[arb] итог {d['coin']}: история Gate не прочиталась: {_err(e)[:120]}", flush=True)
        sold, proceeds = _dd(d, "sold_qty"), _dd(d, "proceeds")
        if sold <= 0:
            sold = None  # история не прочиталась — это не «продаж нет», перепроверим
    out_q = D(d.get("gate_withdrawn") or 0)
    out_note = (f"\n{fmt(out_q)} шт. выведено с Gate — их продажу (на другой бирже) бот не видит."
                if out_q > 0 else "")
    if recheck and sold and sold + out_q < _dd(d, "forwarded") * D("0.9") and not d.get("until_cap") \
            and time.time() - d.get("unsettled_since", 0) < UNSETTLED_GIVE_UP_SEC / 2:
        return False  # продаёшь частями — итог, когда продашь всё
    if not sold or sold <= 0:
        if out_q >= _dd(d, "forwarded") * D("0.9") > 0:
            await notify(f"ℹ️ <b>{d['coin']}</b>: монеты сделки выведены с Gate — продажу на другой бирже бот "
                         f"не видит, итог не считаю. Куплено на {buy_ex_title(d)} за {fmt(cost)}$.{out_note}")
            return True
        pend = arb.setdefault("unsettled", [])
        if not recheck:
            d["unsettled_since"] = time.time()
            pend.append(json.loads(json.dumps(d, default=_json_default)))  # в arb:config — только JSON-типы
            del pend[:-30]
            await notify(f"⏳ <b>{d['coin']}</b>: монеты сделки ушли с Gate, но продаж в истории Gate пока не видно "
                         f"(ни спот, ни «Конвертация»). Итог пришлю, как только продажа появится в истории — "
                         f"проверяю каждые 5 мин. и при /arb_stats. Куплено на {buy_ex_title(d)} за {fmt(cost)}$.{out_note}")
        return False
    fwd = _dd(d, "forwarded")
    full_cost = cost
    if out_q > 0 and fwd > 0 and sold < fwd * D("0.97"):
        cost = cost * sold / fwd  # часть монет вывели с Gate — итог только по проданной на Gate доле
        out_note = f"\nИтог — по проданной на Gate доле (её закупка {fmt(cost)}$)." + out_note
    elif out_q <= 0 and fwd > 0 and not d.get("sell_manual") and sold < fwd * D("0.97"):
        cost = cost * sold / fwd  # непроданное не пропало: в убыток его не пишем
        out_note = (f"\n📦 Не продано {fmt(fwd - sold)} шт. (закупка {fmt((full_cost - cost).quantize(D('0.01')))}$) — остались на Gate, "
                    f"продам отдельно. В итог они не входят.")
    d["sold_qty"] = str(sold)
    mine = _dd(d, "qty")
    if fwd > mine * D("1.01") and sold > mine * D("1.01"):
        # На кошельке лежали ещё монеты не этой сделки — уехали и продались вместе (DKA 24.12: +41 375 шт., итог вышел
        # +98$ вместо +11$). В итог — только своя доля.
        extra = proceeds * (sold - mine) / sold
        proceeds -= extra
        out_note += (f"\nВместе с ними продано {fmt(sold - mine)} шт., которые уже лежали на кошельке, за {fmt(extra)}$ — "
                     f"в итог сделки они не входят.")
        sold = mine
        d["sold_qty"] = str(sold)
    gas, gas_line = await deal_gas(d)
    pnl = proceeds - cost - gas
    _dl_add("deal", lambda: {"c": d["coin"], "ex": d.get("buy_ex") or "htx", "ven": d.get("venue") or "gate", "id": d["id"], "start": round(d["started"], 1), "end": round(time.time(), 1),
                             "pct": d["cfg"].get("pct"), "net": d["cfg"].get("net"), "auto": bool(d["cfg"].get("auto")),
                             "cost": float(cost), "proceeds": float(proceeds), "gas": float(gas), "pnl": float(pnl),
                             "bought_q": float(_dd(d, "bought_qty")), "qty": float(_dd(d, "qty")),
                             "fwd_q": float(_dd(d, "forwarded")), "sold_q": float(sold), "credit_at": d.get("credit_at"),
                             "wd_fee": d.get("wd_fee"),
                             "batches": [{k: b.get(k) for k in ("at", "ok_at", "fwd_at", "amount", "cost", "ok")}
                                         for b in d["batches"]]})
    if d.get("venue") in ("bybit", "bingx"):  # для /arb_stats: продажи на Bybit и BingX в истории HTX/Gate не видны
        log = arb.setdefault("by_sells", [])
        log.append({"t": time.time(), "c": d["coin"], "q": str(sold), "usd": str(proceeds), "ex": venue_title(d["venue"])})
        del log[:-1000]
    if d.get("venue") == "bingx":
        out_note += (f"\n💵 USDT от продажи на BingX — выведу сам, когда накопится {arb.get('bx_sweep_min', 600):g}$ (/money)." if arb.get("bx_sweep", True)
                     else "\n💵 USDT от продажи остались на BingX, вывод выключен (/money).")
    elif d.get("venue") == "bybit":
        out_note += ("\n💵 USDT от продажи на Bybit — выведу сам (/money)." if arb.get("by_sweep", True)
                     else "\n💵 USDT от продажи лежат на Bybit — на HTX их переводишь сам.")
    bought = sum(D(b.get("bought", b["qty"])) for b in d["batches"] if b["ok"])
    hist = arb.setdefault("history", [])
    hist.append({"t": time.time(), "coin": d["coin"], "cost": str(cost), "proceeds": str(proceeds), "gas": str(gas)})
    del hist[:-500]
    if abs(pnl) < NOTE_MIN_USD and not recheck and not deal_shown(d):
        print(f"[arb] {d['coin']}: сделка завершена, итог {pnl:+.3f}$ — меньше {NOTE_MIN_USD}$, в чат не пишу", flush=True)
        return True
    await notify(
        f"🏁 <b>{d['coin']}</b>: сделка завершена.\n"
        f"Куплено на {buy_ex_title(d)}: {fmt(bought)} шт. "
        f"за {fmt(full_cost)}$ (по {_px(full_cost, bought)})\n"
        f"Выведено с {buy_ex_title(d)} (после комиссий): {fmt(d['qty'])} шт., дошло до Gate: {fmt(d['forwarded'])} шт.\n"
        f"Продано на Gate: {fmt(d['sold_qty'])} шт. за {fmt(proceeds)}$ (по {_px(proceeds, sold)})\n{gas_line}"
        f"Итог: <b>{pnl:+.2f}$</b> ({(pnl / cost * 100 if cost else 0):+.2f}%)" + out_note
        + (f"\n🏷 {d['tail']}" if d.get("tail") else "")
        + ("\n<i>Итог найден при повторной проверке истории Gate.</i>" if recheck else ""))
    return True


_unsettled_lock = asyncio.Lock()


async def recheck_unsettled(force=False):
    """Сделки, закрытые без найденных продаж: перепроверка истории Gate. Возвращает монеты, по которым
    итог найден (и отправлен). Одна перепроверка за раз: цикл и /arb_stats иначе прислали бы итог дважды."""
    async with _unsettled_lock:
        return await _recheck_unsettled(force)


@by_deal
async def _coins_back(d):
    """Сделку закрыли сами («монеты ушли с Gate»), а они лежат на Gate — продолжаем её: продаём. True — продолжена."""
    coin = d["coin"]
    if not d.get("closed_by_hist") or coin in deals or d.get("until_cap"):
        return False
    try:
        free = await gate_free(coin) - D(d.get("gate_baseline") or 0)
    except Exception:
        return False
    if free < _dd(d, "forwarded") * D("0.5"):
        return False
    x = json.loads(json.dumps(d, default=_json_default))
    x.update(sell_manual=False, sell=None, hist_check_at=time.time())
    for k in ("manual_sold", "manual_seen", "closed_by_hist", "gone_since", "unsettled_since", "unsettled_at", "gate_withdrawn"):
        x.pop(k, None)
    deals[coin] = x
    await notify(f"🔎 <b>{coin}</b>: монеты сделки нашлись на Gate — {fmt(free)} шт., продаю.")
    spawn(run_deal(x))
    return True


async def _recheck_unsettled(force):
    pend = arb.get("unsettled") or []
    done, found = [], []
    for d in list(pend):
        if not force and time.time() - d.get("unsettled_at", 0) < UNSETTLED_CHECK_SEC:
            continue
        d["unsettled_at"] = time.time()
        if await _coins_back(d):
            done.append(d)
        elif await finish_deal(d, recheck=True):
            done.append(d)
            found.append(d["coin"])
        elif time.time() - d.get("unsettled_since", 0) > UNSETTLED_GIVE_UP_SEC:
            done.append(d)
            await notify(f"ℹ️ <b>{d['coin']}</b>: за 2 дня продаж монет сделки в истории Gate так и не нашёл "
                         f"(ни спот, ни «Конвертация») — итог не считаю. Куплено на HTX за {fmt(_dd(d, 'cost'))}$.")
    if done:
        arb["unsettled"] = [d for d in pend if all(d is not x for x in done)]
        await save()
    return found


async def unsettled_loop():
    while True:
        await asyncio.sleep(60)
        try:
            await recheck_unsettled()
        except Exception as e:
            print(f"[arb] перепроверка итогов: {_err(e)[:200]}", flush=True)


# ---------- аварийная продажа на HTX ----------

# Аварийная продажа на HTX, если вывод не прошёл: (сек. от начала, скидка от цены
# Gate в %). Со скидкой продаём, только если цена всё ещё ≥ закупки + RESCUE_MIN_PROFIT%;
# после последней ступени — в безубыток.
RESCUE_STEPS = [(0, 0), (300, 1.5), (480, 2.0), (780, 2.5)]
RESCUE_BREAKEVEN_AFTER = 1080
RESCUE_MIN_PROFIT = 1.0


def rescue_price(gate_bid, breakeven, elapsed, tick):
    """Цена аварийной продажи на HTX: (цена, описание ступени)."""
    if breakeven > 0 and elapsed >= RESCUE_BREAKEVEN_AFTER:
        return round_up(breakeven, tick), "в безубыток"
    disc = 0
    for start, pct in RESCUE_STEPS:
        if elapsed >= start:
            disc = pct
    price = round_down(gate_bid * (1 - D(disc) / 100), tick)
    if disc and breakeven > 0:
        min_price = round_up(breakeven * (1 + D(RESCUE_MIN_PROFIT) / 100), tick)
        if price < min_price:
            return min_price, f"Gate −{disc:g}% ниже закупки +{RESCUE_MIN_PROFIT:g}% — держу закупка +{RESCUE_MIN_PROFIT:g}%"
    return price, ("= цена покупки на Gate" if not disc else f"= Gate −{disc:g}%")


async def run_rescue(r):
    """Вывод не прошёл: продаём монету на HTX вслед за ценой покупки на Gate —
    5 мин. по цене Gate, потом 3 мин. −1,5%, 5 мин. −2%, 5 мин. −2,5% (но не ниже
    закупки +1%), дальше — в безубыток. Спам — сразу. Если спам
    остановили (/stop или кнопка) — бот «забивает» на монету: ордер не трогает и
    не торгует ею PAUSE_SEC сек. или до /arb_resume."""
    coin, sym = r["coin"], r.get("symbol") or f"{r['coin']}usdt"
    mcoin = r.get("sell_coin") or r.get("mexc_coin") or coin
    aid, stopped = None, False
    try:
        while True:
            try:
                info = await htx_symbol(sym)
                free, _ = await htx_balance(coin)
                break
            except Exception as e:
                if not _is_net_error(e):
                    raise
                await asyncio.sleep(5)  # связь моргнула — аварийную продажу из-за этого не бросаем
        aid = alarm_start(f"<b>{mcoin}</b>: куплено {fmt(free)} шт. на HTX, но вывод не прошёл: {r['reason']}\n"
                          f"Продаю на HTX по цене Gate.", pause_coin=mcoin)
        while True:
            try:
                if r.get("retry"):
                    return  # «Исправил»: монеты забирает wd_fixed — снимет ордер и выведет
                if alarms.get(aid, {}).get("acked"):
                    return  # спам остановлен — «забили» на монету, ордер оставляем как есть
                if not r["order_id"] and r.get("cid"):  # ответ на постановку не дошёл — ищем ордер по нашему номеру
                    try:
                        x = await htx_req("GET", "/v1/order/orders/getClientOrder", {"clientOrderId": r["cid"]})
                    except ExchangeError as e:
                        if _is_net_error(e):
                            raise
                        x = None
                    if x and x.get("id"):
                        r["order_id"] = str(x["id"])
                    elif time.time() - r.get("cid_at", 0) < 15:
                        await asyncio.sleep(5)
                        continue
                    r.pop("cid")
                    await save()
                if halted():
                    if not r.get("halted"):
                        if r["order_id"]:
                            r["self_cancel"] = True
                            await save()
                            await htx_cancel(r["order_id"])
                        r["halted"] = time.time()
                        await save()
                    await asyncio.sleep(2)
                    continue
                if r.get("halted"):
                    r["created"] += time.time() - r.pop("halted")  # время остановки в ступени скидки не входит
                if r["order_id"]:
                    o = await htx_order(r["order_id"])
                    if o["state"] == "filled":
                        # Ордер мог быть урезан лимитом HTX на один ордер — остаток продаём следующим.
                        r["sold"] = str(D(r.get("sold") or 0) + o["filled"])
                        r["sold_cash"] = str(D(r.get("sold_cash") or 0) + o["cash"])
                        r["order_id"], r["price"] = None, None
                        await save()
                        free, _ = await htx_balance(coin)
                        rest = min(free, D(r["qty"]) - D(r["sold"])) if r.get("qty") else free
                        if rest <= 0 or rest * D(str(o["cash"] / o["filled"] if o["filled"] else 0)) < info["min_value"]:
                            await notify(f"✅ <b>{mcoin}</b>: монеты, которые не удалось вывести, проданы на HTX: "
                                         f"{fmt(D(r['sold']))} шт. на {fmt(D(r['sold_cash']))}$.")
                            r["done"] = True
                            return
                        continue
                    if o["state"] in ("canceled", "partial-canceled") and not r.get("self_cancel"):
                        await notify(f"ℹ️ <b>{mcoin}</b>: ордер на продажу на HTX отменён вручную "
                                     f"(продано {fmt(o['filled'])} шт.). Дальше — вручную.")
                        return
                    if o["state"] in HTX_FINAL:  # сняли сами, но дочитать не успели (обрыв, перезапуск)
                        r["sold"] = str(D(r.get("sold") or 0) + o["filled"])
                        r["sold_cash"] = str(D(r.get("sold_cash") or 0) + o["cash"])
                        r["order_id"], r["price"], r["self_cancel"] = None, None, False
                        await save()
                # Цена продажи = текущая лучшая цена покупки на Gate.
                bids, _ = await gate_depth(gsym(mcoin))
                if not bids:
                    await asyncio.sleep(5)
                    continue
                price, stage = rescue_price(bids[0][0], D(r.get("breakeven") or 0),
                                            time.time() - r["created"], info["tick"])
                if not r["order_id"] or price != (D(r["price"]) if r["price"] else None):
                    if r["order_id"]:
                        r["self_cancel"] = True
                        await save()  # чтобы после перезапуска своя отмена не выглядела ручной
                        await htx_cancel(r["order_id"])
                        o = await htx_wait_final(r["order_id"], timeout=5)
                        if o["state"] not in HTX_FINAL:
                            await asyncio.sleep(5)
                            continue  # HTX ещё не сняла — второй ордер рядом не ставим
                        r["sold"] = str(D(r.get("sold") or 0) + o["filled"])
                        r["sold_cash"] = str(D(r.get("sold_cash") or 0) + o["cash"])
                        r["order_id"], r["price"], r["self_cancel"] = None, None, False
                        await save()
                    free, _ = await htx_balance(coin)
                    if r.get("qty"):  # продаём монеты сделки (и что уже продано — не повторяем)
                        sold = D(r.get("sold") or 0)
                        free = min(free, D(r["qty"]) - sold)
                    qty = round_down(free, info["step"])
                    if qty <= 0 or qty * price < info["min_value"]:
                        await notify(f"✅ <b>{mcoin}</b>: на HTX больше нечего продавать.")
                        r["done"] = True
                        return
                    qty = clamp_qty(info, qty, price, side="sell")  # лимит HTX на ордер; остаток — следующим
                    r["cid"], r["cid_at"], r["price"] = "rsc" + uuid.uuid4().hex[:20], time.time(), str(price)
                    await save()
                    out = {}
                    try:
                        r["order_id"] = await htx_place(sym, "sell-limit", qty, price, client_id=r["cid"], out=out)
                    except Exception as e:
                        if isinstance(e, ExchangeError) and not _is_net_error(e):
                            r.pop("cid")  # биржа явно отказала — ордера нет
                        elif out.get("cid"):
                            r["cid"] = out["cid"]
                        raise
                    r.pop("cid")
                    await save()
                    alarm_update(aid, f"<b>{mcoin}</b>: куплено {fmt(qty)} шт. на HTX, но вывод не прошёл: {r['reason']}\n"
                                      f"Ордер на продажу на HTX: {fmt(qty)} шт. по {fmt(price)} ({stage}), "
                                      f"закупка {fmt(D(r.get('breakeven') or 0))}. Переставляю вслед за Gate.")
                await asyncio.sleep(5)
            except Exception as e:
                if not _is_net_error(e):
                    raise
                print(f"[arb] аварийная продажа {coin}: {_err(e)[:120]} — повторю", flush=True)
                await asyncio.sleep(5)
    except Exception as e:
        print(f"[arb] rescue {coin}: {traceback.format_exc()}", flush=True)
        text = (f"<b>{mcoin}</b>: вывод с HTX не прошёл, и продать на HTX не получилось: <code>{e}</code>. "
                f"Нужны ручные действия!")
        if aid is None or aid not in alarms:
            aid = alarm_start(text, pause_coin=mcoin)
        else:
            alarm_update(aid, text)
        while aid in alarms and not alarms[aid]["acked"]:
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        stopped = True  # бот останавливается — продажа не закончена, продолжим после запуска
        raise
    finally:
        if aid:
            alarm_end(aid)
        if not stopped:
            if r in rescues:
                rescues.remove(r)
            left = D(r.get("qty") or 0) - D(r.get("sold") or 0)
            if left > 0 and not r.get("done"):  # бросили по /stop, «Исправил» или ошибка: помним, чтобы вывести по кнопке
                arb.setdefault("wd_failed", {})[mcoin] = {"qty": str(left), "unit": str(r.get("breakeven") or 0),
                                                          "order_id": r.get("order_id"), "t": time.time()}
            else:
                arb.get("wd_failed", {}).pop(mcoin, None)
            await save()


BOT_SELL_IDS = ("rsc", "csl", "csn")  # так начинаются номера наших ордеров на продажу на HTX


async def stray_coins(coin):
    """Монеты на HTX, которые бот сейчас не ведёт (бросил после неудачного вывода): (шт., цена закупки или None). None — таких нет."""
    cfg = arb["coins"].get(coin)
    if not cfg or coin in deals or coin in arb.get("carry", {}) or coin in _csell() or _in_rescue(coin, cfg):
        return None
    free, frozen = await htx_balance(hcoin(coin, cfg))
    unit = D((arb.get("wd_failed", {}).get(coin) or {}).get("unit") or 0) or None
    return (free + frozen, unit) if free + frozen > 0 else None


async def _last_buys_unit(sym, qty):
    """Средняя цена последних покупок на HTX, которыми набраны эти монеты; не нашли — None."""
    got, cost = D(0), D(0)
    rows = [r for r in await htx_trades(sym, time.time() - 14 * 86400, time.time()) if str(r.get("type", "")).startswith("buy")]
    for r in sorted(rows, key=lambda r: -r.get("created-at", 0)):
        take = min(D(str(r["filled-amount"])), qty - got)
        got, cost = got + take, cost + take * D(str(r["price"]))
        if got >= qty * D("0.99"):
            break
    return cost / got if got > 0 else None


_fix_busy = set()
FIX_IN_DEAL = "ничего нажимать не нужно"


def _fix_in_deal(d):
    """По монете уже идёт сделка: что будет с монетами, оставшимися на HTX."""
    if not is_bx(d) and (d["buying"] or _dd(d, "unw_qty") > 0):
        return f"их заберёт и выведет сделка, которая уже идёт, — {FIX_IN_DEAL}"
    return "прошлая партия ещё едет или продаётся, эти монеты выведу после неё — нажми, когда та сделка закончится"


async def wd_fixed(coin):
    """Кнопка «Исправил»: снять аварийную продажу, забрать остаток и вывести его снова. Возвращает, почему не вышло."""
    cfg = arb["coins"].get(coin)
    if not cfg:
        return "монеты нет в списке автоарбитража, добавь её снова"
    if coin in deals:
        return _fix_in_deal(deals[coin])
    if coin in _fix_busy:
        return "уже вывожу"
    _fix_busy.add(coin)
    try:
        hc, sym = hcoin(coin, cfg), hsym(coin, cfg)
        r = next((x for x in rescues if (x.get("sell_coin") or x.get("coin")) == coin), None)
        if r:
            r["retry"] = True
            for _ in range(40):
                if r not in rescues:
                    break
                await asyncio.sleep(1)
            else:
                r.pop("retry", None)
                return "аварийная продажа ещё ждёт ответа HTX, нажми через минуту"
        rec = arb.get("wd_failed", {}).get(coin) or {}
        # Свои ордера на продажу этой монеты снимаем; твои ручные не трогаем.
        rows = await htx_req("GET", "/v1/order/openOrders", {"account-id": str(await htx_account_id()), "symbol": sym.lower(),
                                                             "side": "sell", "size": 500}) or []
        mine = {str(x["id"]) for x in rows if str(x.get("client-order-id") or "").startswith(BOT_SELL_IDS)
                or str(x.get("id")) == str(rec.get("order_id"))}
        for oid in mine:
            await htx_cancel(oid)
            if (await htx_wait_final(oid, timeout=8))["state"] not in HTX_FINAL:
                return "HTX ещё не сняла ордер на продажу, нажми через минуту"
        free = D(0)
        for _ in range(6):  # монеты размораживаются не мгновенно
            free, frozen = await htx_balance(hc)
            if not mine or free >= frozen and free > 0:
                break
            await asyncio.sleep(1)
        qty = min(free, D(rec["qty"])) if rec.get("qty") else free
        unit = D(rec.get("unit") or 0) or (await _last_buys_unit(sym, qty) if qty > 0 else None) or await _venue_bid(coin)
        for bad in arb.get("addr_bad", {}).values():
            if hc.upper() in bad:
                bad.remove(hc.upper())
        if qty * unit < 1:
            arb.get("wd_failed", {}).pop(coin, None)
            await save()
            return "на HTX этих монет уже нет (проданы или выведены). Адрес считаю исправленным, покупать снова буду"
        if coin in deals:
            return _fix_in_deal(deals[coin])
        arb.get("paused", {}).pop(coin, None)
        arb.get("wd_failed", {}).pop(coin, None)
        _carry_put(coin, {"qty": str(qty), "cost": str(qty * unit), "ratio": None, "pct": cfg.get("pct"), "t": time.time()})
        await save()
        return await flush_carry(coin, cfg, force=True)
    except Exception as e:
        return f"HTX не ответила, нажми ещё раз: {_err(e)[:120]}"
    finally:
        _fix_busy.discard(coin)


def _fix_btn(coin):
    return InlineKeyboardButton(text=f"✅ {coin}: исправил, вывести снова", callback_data=f"arbfix:{coin}")


def _alarm_kb():
    """Кнопки под тревогой: остановить спам и — если не прошёл вывод — «Исправил»."""
    coins = [a["pause_coin"] for a in alarms.values() if not a["acked"] and a.get("pause_coin")]
    return InlineKeyboardMarkup(inline_keyboard=[[_fix_btn(c)] for c in dict.fromkeys(coins)] + STOP_KB.inline_keyboard)


@router.callback_query(F.data.startswith("arbfix:"))
async def cb_wd_fixed(callback: types.CallbackQuery):
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    coin = callback.data.split(":", 1)[1]
    if halted():
        await callback.answer(f"{coin}: {HALT_WHY}", show_alert=True)
        return
    await callback.answer(f"✅ {coin}: снимаю продажу и вывожу снова")
    why = await wd_fixed(coin)
    if why and FIX_IN_DEAL in why:
        await notify(f"✅ <b>{coin}</b>: монеты, что остались на HTX: {html.escape(why)}.")
    elif why:
        await notify(f"⚠️ <b>{coin}</b>: не вывел — {html.escape(why)}.",
                     kb=None if "уже" in why else InlineKeyboardMarkup(inline_keyboard=[[_fix_btn(coin)]]))


# ================= ПОИСК НОД (RPC) =================
#
# EVM: открытый реестр сетей Chainlist (ethereum-lists) — там у каждой сети
# список публичных RPC. Cosmos Hub: официальный Cosmos Chain Registry (REST).
# Каждую ноду проверяем: отвечает ли, та ли сеть (chain id), высота блока, пинг.

CHAINLIST_URL = "https://chainid.network/chains.json"
EVM_CHAIN_IDS = {"eth": 1, "bsc": 56, "monad": 143, "base": 8453}
_chainlist = {"ts": 0.0, "data": []}


async def chainlist():
    if time.time() - _chainlist["ts"] > 86400 or not _chainlist["data"]:
        async with http().get(CHAINLIST_URL, timeout=aiohttp.ClientTimeout(total=30)) as r:
            data = await r.json(content_type=None)
        _chainlist.update(ts=time.time(), data=data if isinstance(data, list) else [])
    return _chainlist["data"]


_TESTNET_RE = re.compile(r"test|devnet|rinkeby|goerli|sepolia|holesky|hoodi|kovan|ropsten|fuji|mumbai|amoy|"
                         r"chiado|makalu|staging", re.I)


async def pick_chain_for_coin(cands, coin):
    """Из нескольких похожих сетей выбирает ту, где живёт монета с Gate:
      * токен — его контракт с Gate реально есть в сети (eth_getCode через её ноду);
      * иначе — название сети совпадает с названием сети монеты на Gate
        («Arbitrum One» ↔ «Arbitrum One(ARB)»), а для родной монеты — газ сети.
    Возвращает сеть или None, если однозначно выбрать нельзя."""
    nets = await gate_networks(coin)
    contracts = {(n.get("contract") or "").strip() for n in nets}
    contracts = [c for c in contracts if re.fullmatch(r"0x[0-9a-fA-F]{40}", c)]

    async def has_contract(chain):
        cid = chain.get("chainId")
        for u in evm_rpc_candidates(chain)[:5]:
            if not (await probe_evm(u, cid))["ok"]:
                continue
            for ca in contracts:
                try:
                    code = await _rpc_once(u, "?", "eth_getCode", [ca, "latest"])
                except Exception:
                    continue
                if code and code not in ("0x", "0x0"):
                    return True
            return False
        return False

    if contracts:
        found = await asyncio.gather(*[has_contract(c) for c in cands])
        hits = [c for c, ok in zip(cands, found) if ok]
        if len(hits) == 1:
            return hits[0]
        cands = hits or cands
    squash = lambda x: re.sub(r"[^a-z0-9]", "", str(x or "").lower())
    gate_names = [squash(n.get("name")) + " " + squash(n.get("chain")) for n in nets]
    by_name = [c for c in cands if squash(c.get("name")) and any(squash(c.get("name")) in m for m in gate_names)]
    if len(by_name) == 1:
        return by_name[0]
    native = [c for c in cands if str((c.get("nativeCurrency") or {}).get("symbol", "")).upper() == coin.upper()]
    return native[0] if len(native) == 1 else None


async def find_evm_chain(query, chain_id=None):
    """Сеть из Chainlist по chain id или по названию/символу монеты газа. Тестнеты
    пропускаем. Возвращает (сеть, похожие) — сеть None, если однозначно не нашлась."""
    q = str(query or "").lower()
    chains = [c for c in await chainlist() if not _TESTNET_RE.search(str(c.get("name", "")))]
    if chain_id is not None:
        hit = [c for c in chains if c.get("chainId") == chain_id]
        return (hit[0] if hit else None), hit
    # По убыванию точности: у тестнета поле chain часто то же («MAPO»), что у основной.
    exact = [c for c in chains if str(c.get("shortName", "")).lower() == q]
    if not exact:
        exact = [c for c in chains if str(c.get("name", "")).lower() == q]
    if not exact:
        exact = [c for c in chains if str(c.get("chain", "")).lower() == q]
    if not exact:
        exact = [c for c in chains if str((c.get("nativeCurrency") or {}).get("symbol", "")).lower() == q]
    if not exact:  # «map» → «MAP Protocol» (целое слово), а не «MAPO Makalu»
        exact = [c for c in chains if q in re.findall(r"[a-z0-9]+", str(c.get("name", "")).lower())]
    if not exact:
        exact = [c for c in chains if re.sub(r"[^a-z0-9]", "", str(c.get("name", "")).lower()) == q]
    if not exact:
        exact = [c for c in chains if str(c.get("name", "")).lower().startswith(q)]
    return (exact[0] if len(exact) == 1 else None), exact


def evm_rpc_candidates(chain):
    """Публичные https-RPC из реестра (без тех, что требуют API-ключ)."""
    return [u for u in chain.get("rpc", []) if u.startswith("https://") and "${" not in u and "{" not in u]


async def probe_evm(url, expect_chain_id=None):
    t0 = time.time()
    try:
        body = [{"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []},
                {"jsonrpc": "2.0", "id": 2, "method": "eth_blockNumber", "params": []}]
        async with http().post(url, json=body, timeout=aiohttp.ClientTimeout(total=8)) as r:
            data = await r.json(content_type=None)
        res = {x.get("id"): x.get("result") for x in data} if isinstance(data, list) else {}
        cid, block = int(res[1], 16), int(res[2], 16)
        ok = expect_chain_id is None or cid == expect_chain_id
        return {"url": url, "ok": ok, "chain_id": cid, "block": block, "ms": int((time.time() - t0) * 1000),
                "err": None if ok else f"другая сеть (chain id {cid})"}
    except Exception as e:
        return {"url": url, "ok": False, "err": str(e)[:80] or type(e).__name__, "ms": None}


async def discover_network(query, coin=None):
    """Находит EVM-сеть по названию сети или монеты газа и добавляет её с
    проверенными нодами. Защита от «не той» ноды:
      1) сеть в реестре Chainlist должна найтись однозначно (тестнеты отброшены);
      2) каждая нода сама должна вернуть тот же chain id, что в реестре;
      3) ноды должны сходиться по высоте блока (отстающие/чужие отбрасываются);
      4) сверка с биржей: для токена его контракт с Gate должен существовать в
         этой сети (eth_getCode), для родной монеты — совпасть монета газа.
    Возвращает код сети или бросает ExchangeError с понятной причиной."""
    q = re.sub(r"[^a-z0-9_]", "", str(query).lower())
    try:
        chain, similar = await find_evm_chain(q)
    except Exception as e:
        raise ExchangeError(f"реестр сетей недоступен: {e}")
    picked = False
    if not chain and similar and coin:
        try:
            chain = await pick_chain_for_coin(similar[:8], coin)
            picked = chain is not None
        except Exception:
            chain = None
    if not chain:
        if similar:
            opts = "; ".join(f"{c.get('name')} (газ {c.get('nativeCurrency', {}).get('symbol')})" for c in similar[:6])
            raise ExchangeError(f"под «{query}» подходит несколько сетей: {opts}. Напиши название целиком, "
                                f"можно с пробелом, например «{similar[0].get('name')}»")
        raise ExchangeError(f"сеть «{q}» не нашлась в реестре EVM-сетей")
    cid = chain.get("chainId")
    native = str((chain.get("nativeCurrency") or {}).get("symbol") or "").upper()
    if not evm_rpc_candidates(chain):
        raise ExchangeError(f"сеть {chain.get('name')} в реестре есть, но публичных нод у неё там нет ни одной — "
                            f"подключиться не к чему. Если знаешь адрес EVM-ноды: "
                            f"/arb_net add {q} https://адрес-ноды {str((chain.get('nativeCurrency') or {}).get('symbol') or '').upper()}")
    probes = await asyncio.gather(*[probe_evm(u, cid) for u in evm_rpc_candidates(chain)[:12]])
    good = [p for p in probes if p["ok"]]
    top = max((p["block"] for p in good), default=0)
    good = sorted([p for p in good if p["block"] >= top - 50], key=lambda p: p["ms"])
    if not good:
        raise ExchangeError(f"нашёл сеть {chain.get('name')}, но ни одна её публичная нода не ответила правильно")

    # Выбрали из нескольких похожих — называем сеть по ней самой («arbitrumone»), а не по запросу.
    name = re.sub(r"[^a-z0-9]", "", str(chain.get("name", q)).lower()) if picked else q
    if name in NET_TITLES:
        name = re.sub(r"[^a-z0-9_]", "", str(chain.get("shortName", name)).lower())
    if name in BUILTIN_NETS:
        raise ExchangeError(f"сеть {NET_TITLES[name]} уже встроена в бота — добавлять не нужно")
    aliases = sorted(_own_aliases(name, [q, chain.get("chain"), chain.get("shortName"), native]))
    RPC_URLS[name] = good[0]["url"]
    # Сверка с биржей: та ли это сеть, где живёт монета.
    if coin:
        coin = coin.upper()
        if coin != native:
            nets = await gate_networks(coin)
            register_net(name, good[0]["url"], native, aliases)
            mx = [n for n in nets if matches_net(name, *gate_net_names(n))]
            token = (mx[0].get("contract") or "").strip() if mx else ""
            if not token:
                unregister_net(name)
                raise ExchangeError(f"у {coin} на Gate нет сети {chain.get('name')} с контрактом — не добавляю")
            code = await rpc(name, "eth_getCode", [token, "latest"])
            if not code or code in ("0x", "0x0"):
                unregister_net(name)
                raise ExchangeError(f"контракт {coin} с Gate ({token}) не найден в сети {chain.get('name')} — "
                                    f"значит, это не та сеть, не добавляю")
    arb.setdefault("networks", {})[name] = {"rpc": good[0]["url"], "rpcs": [p["url"] for p in good[:5]],
                                            "native": native, "aliases": aliases, "chain_id": cid}
    register_net(name, good[0]["url"], native, aliases)
    NET_TITLES[name] = chain.get("name") or name.upper()
    await save()
    return name, chain, good


# ================= КОМАНДЫ =================

def _is_admin(user_id):
    return user_id in ADMIN_IDS


async def _guard(message: types.Message):
    if not ADMIN_IDS:
        await message.answer(
            "🔒 Автоарбитраж выключен: не задана переменная окружения <code>ARB_ADMIN_IDS</code>.\n"
            f"Твой Telegram id: <code>{message.from_user.id}</code> — впиши его туда.",
            parse_mode="HTML")
        return False
    if not _is_admin(message.from_user.id):
        await message.answer("🔒 Нет доступа.")
        return False
    ctx.chat_set(message.chat.id)
    return True


def _safe_addr(net):
    try:
        return f"<code>{wallet_address(net)}</code>"
    except Exception as e:
        return f"не задан ({e})"


def _aptos_addr_text():
    try:
        return f"<code>{aptos_keys()[2]}</code>"
    except Exception as e:
        return f"не задан ({e})"


def _keys_text():
    def mark(ok):
        return "✅" if ok else "❌"
    evm, sui = "не задан", "не задан"
    try:
        evm = f"<code>{evm_account().address}</code>" if EVM_PRIVATE_KEY else evm
    except Exception as e:
        evm = f"ошибка ключа: {e}"
    try:
        sui = f"<code>{sui_keys()[2]}</code>" if SUI_PRIVATE_KEY else sui
    except Exception as e:
        sui = f"ошибка ключа: {e}"
    try:
        cosmos = f"<code>{cosmos_keys()[2]}</code>" if (COSMOS_PRIVATE_KEY or EVM_PRIVATE_KEY) else "не задан"
    except Exception as e:
        cosmos = f"ошибка ключа: {e}"
    own = ["eth", "bsc", "monad", "base"] + [n for n in arb.get("networks", {}) if n in NET_TITLES and n not in EVM_NET_KEYS]
    return (f"{mark(HTX_API_KEY and HTX_API_SECRET)} ключ HTX · "
            f"{mark(GATE_API_KEY and GATE_API_SECRET)} ключ Gate\n"
            f"👛 {', '.join(html.escape(NET_TITLES[n]) for n in own)} — один адрес: {evm}\n"
            f"👛 Sui: {sui}\n"
            f"👛 Cosmos Hub: {cosmos}\n"
            f"👛 Solana: {_safe_addr('sol')}\n"
            f"👛 Tron: {_safe_addr('trx')}\n"
            f"👛 Waves (тот же EVM-ключ, адрес 3P…): {_safe_addr('waves')}\n"
            f"👛 MultiversX (EGLD): {_safe_addr('egld')}\n"
            f"👛 eCash (XEC, тот же EVM-ключ): {_safe_addr('xec')}\n"
            f"👛 Ultima (ULTIMA, тот же EVM-ключ): {_safe_addr('ultima')}\n"
            f"👛 BandChain (BAND, тот же EVM-ключ): {_safe_addr('band')}\n"
            f"👛 XION (VERONA, тот же EVM-ключ): {_safe_addr('verona')}\n"
            f"👛 Akash (AKT, тот же EVM-ключ): {_safe_addr('akt')}\n"
            f"👛 Mina (MINA): {_safe_addr('mina')}\n"
            f"👛 IOST: {_safe_addr('iost')}\n"
            f"👛 Telos Zero (TLOS): {_safe_addr('telos')}\n"
            f"👛 Aptos (пополнение HTX в USDT): {_aptos_addr_text()}"
            + "".join(f"\n👛 {NET_TITLES.get(n, n)} (свой ключ): {_safe_addr(n)}" for n in EVM_NET_KEYS))


async def cmd_arb(message: types.Message):
    """Всё об автоарбитраже одной командой: живой спред по каждой монете,
    текущая сделка, балансы, тревоги и настройки."""
    if not await _guard(message):
        return
    lines = [
        "🤖 <b>Автоарбитраж HTX → кошелёк → Gate</b>",
        f"{'▶️ ВКЛ' if arb['enabled'] else '⏸ ВЫКЛ'} · "
        f"{'🧪 тест' if arb['dry_run'] else '💸 реальные сделки'} · "
        f"цикл был {_ago(engine_state['last_pass'])} назад (каждые {arb['poll_sec']:g} сек)",
    ]
    if _store_warning():
        lines.append(_store_warning())

    # --- Спреды сейчас (стаканы тянем заново, параллельно по всем монетам) ---
    async def spread_now(coin, cfg):
        if not cfg.get("htx_symbol"):
            return coin, cfg, None, "пара на HTX ещё не найдена"
        try:
            (gbids, _), (_, hasks) = await asyncio.gather(gate_depth(gsym(coin)), htx_depth(hsym(coin, cfg)))
            if not gbids or not hasks:
                return coin, cfg, None, "пустой стакан"
            return coin, cfg, (gbids[0][0] - hasks[0][0]) / hasks[0][0] * 100, None
        except Exception as e:
            return coin, cfg, None, str(e)[:80]

    lines.append("\n<b>Спред HTX→Gate сейчас:</b>")
    if not arb["coins"]:
        lines.append("— список пуст (/arb_add)")
    for coin, cfg, sp, err in await asyncio.gather(*[spread_now(c, cfg) for c, cfg in arb["coins"].items()]):
        pair = f" ({cfg['htx_coin']} на HTX)" if cfg.get("htx_coin") and cfg["htx_coin"] != coin else ""
        if sp is None:
            lines.append(f"• <b>{coin}</b>{pair}: ⚠️ {err}")
        else:
            mark = "🟢" if sp >= cfg["pct"] else "⚪"
            lines.append(f"• {mark} <b>{coin}</b>{pair}: <b>{sp:+.2f}%</b> (порог {cfg['pct']}%, "
                         f"{NET_TITLES.get(cfg['net'], cfg['net'])}"
                         + (f", проба {cfg['probe']:g}$" if cfg.get("probe") else "") + ")")
        # Почему не покупал в последние 10 минут (причины, которые в чат приходят редко).
        for key in (coin, "*"):
            w = why_not.get(key)
            if w and time.time() - w[0] < 600 and coin not in deals:
                lines.append(f"   ↳ не купил {_ago(w[0])} назад: {html.escape(w[1][:300])}")

    # --- Сделка ---
    lines.append("\n<b>Сделки:</b>")
    if not deals:
        lines.append("нет — ждёт спред" if arb["enabled"] else "нет")
    for d in list(deals.values()):
        lines.append(f"\n<b>{d['coin']}</b> · идёт {_ago(d.get('started'))}" + (f" · BingX → {'Bybit' if d.get('venue') == 'bybit' else 'Gate'}" if is_bx(d) else ""))
        o = d.get("order")
        if o:
            lines.append(f"📌 ордер на покупку HTX: {fmt(o['amount'])} шт. по {fmt(o['price'])}, "
                         f"исполнено {fmt(o['filled'])}")
        elif d.get("buying"):
            lines.append("покупка: ждёт возможности" + (f" (проба, осталось {fmt(d['probe_left'])}$)"
                                                        if d.get("probe_left") is not None else ""))
        else:
            lines.append("покупка закончена")
        lines.append(f"куплено всего: {fmt(d['bought_qty'])} шт. на {fmt(d['bought_cost'])}$; "
                     f"ещё не выведено {fmt(d['unw_qty'])} шт.")
        checking = [b for b in d["batches"] if not b["ok"]]
        on_way = [b for b in d["batches"] if b["ok"] and not b["fwd"]]
        if checking or on_way:
            lines.append(f"партии: на проверке вывода {len(checking)}, идут на кошелёк {len(on_way)}")
        be = deal_breakeven(d)
        if be:
            lines.append(f"выведено {fmt(d['qty'])} шт. (безубыток {fmt(be)}), на Gate отправлено {fmt(d['forwarded'])}")
        if _dd(d, "sold_qty") > 0 or d.get("sell"):
            lines.append(f"продано на Gate: {fmt(d['sold_qty'])} шт. на {fmt(d['proceeds'])}$"
                         + (f"; лесенка {fmt(d['sell']['qty'])} шт. по {fmt(d['sell']['price'])}" if d.get("sell") else ""))
    for c in [c for c, v in arb.get("carry", {}).items() if D(v["cost"]) < 1 and c not in _csell()]:
        arb["carry"].pop(c)  # пыль — не показываем и не храним
    for c, v in arb.get("carry", {}).items():
        lines.append(f"📦 {c}: на HTX лежит {fmt(D(v['qty']))} шт. (куплено на {fmt(D(v['cost']))}$) — "
                     f"коплю: выведу одной партией, когда комиссии вывода и сети перестанут съедать твой процент"
                     + (f"; пока продаю там же по {fmt(D(_csell()[c]['price']))}" if c in _csell() else ""))
    now_paused = {c: u for c, u in arb.get("paused", {}).items() if u > time.time()}
    if now_paused:
        lines.append("⏸ На паузе: " + ", ".join(f"{c} (ещё {int((u - time.time()) // 60) + 1} мин.)"
                                                for c, u in now_paused.items()) + " — /arb_resume")
    if rescues:
        lines.append(f"⚠️ Аварийных продаж на HTX: {len(rescues)} ({', '.join(r['coin'] for r in rescues)})")
    active_alarms = [a for a in alarms.values() if not a["acked"]]
    if alarms:
        lines.append(f"🚨 Тревог: {len(alarms)} (спамит: {len(active_alarms)})")

    # --- Балансы ---
    lines.append("\n<b>Балансы:</b>")
    try:
        lines.append(f"HTX: {fmt((await htx_balance('usdt'))[0])} USDT")
    except Exception as e:
        lines.append(f"HTX: ошибка — {str(e)[:80]}")
    try:
        lines.append(f"Gate: {fmt(await gate_free('USDT'))} USDT")
    except Exception as e:
        lines.append(f"Gate: ошибка — {str(e)[:80]}")

    # --- Настройки ---
    lines += [
        "",
        "<b>Настройки:</b>",
        f"продажа на Gate без цели: если покупателей ≥{SELL_MIN_BIDS} — по их ценам "
        f"({SELL_HOLD_SEC} сек. на лучшем, потом на следующем не ниже −{arb['step_pct']}%, "
        f"пауза {SELL_PAUSE_SEC} сек.); иначе лесенка −{arb['step_pct']}% каждые {arb['step_sec']} сек.; "
        f"пол −{arb['floor_pct']}% от безубытка, ниже лучшего покупателя не ставит",
        f"проверка вывода HTX через {arb['check_sec']} сек. · стакан Gate при покупке: "
        f"{'учитывается' if arb.get('book_depth', True) else 'только лучшая цена'}",
        f"покупка на HTX только у продавцов по цене с твоим %, своих ордеров в стакане нет · "
        f"твой % проверяется при покупке (с комиссией вывода); после покупки — вывод без условий по %: "
        f"во время покупки частями, если комиссия ≤{FEE_NEGLIGIBLE_PCT}%, после — всё разом (от "
        f"{arb.get('batch_usd', 15):g}$, если комиссия ≤{FEE_SANE_PCT}%)",
        (f"пополнение HTX: держу ≥{arb.get('topup_usd'):g} USDT (BNB / Arbitrum / Avalanche / Aptos), проверка раз в минуту; "
         + (f"последняя {_ago(topup_status['t'])} назад: " if topup_status["t"] else "")
         + html.escape(topup_status["text"])
         if arb.get("topup_usd") else "пополнение HTX с кошелька: выкл"),
        "",
        _amb_text(),
        "",
        _keys_text(),
        "",
        "Команды: /arb_help",
    ]
    for chunk in _chunks(lines):
        await message.answer(chunk, parse_mode="HTML")


def _chunks(lines, limit=3900):
    """Строки → сообщения не длиннее лимита Telegram (4096): режем только между строками,
    чтобы HTML-теги внутри строки не разорвались."""
    out, cur = [], ""
    for ln in lines:
        ln = ln if len(ln) <= limit else ln[:limit - 1] + "…"
        if cur and len(cur) + len(ln) + 1 > limit:
            out.append(cur)
            cur = ""
        cur += ("\n" if cur else "") + ln
    if cur:
        out.append(cur)
    return out


# ================= СТАТИСТИКА (/arb_stats) =================
#
# Считаем по истории САМИХ бирж, а не по памяти бота: так попадают и ручные
# покупки/продажи, и всё, что бот мог «потерять» при перезапуске.
#
# Учёт — единый по монете на ОБЕИХ биржах (купил на HTX, продал на Gate или наоборот —
# неважно где): покупка добавляет монеты, продажа и комиссии их списывают, перевод
# между биржами (HTX → кошелёк → Gate) — лишь перемещение, только его потери (комиссия
# вывода, газ) списываются как расход. Каждая продажа списывает последние купленные
# до неё монеты (арбитраж продаёт то, что только что купил; старые запасы не трогает).
# Затем сверка: по каждой монете куплено = продано + комиссии + остаток, а остаток
# по истории сверяется с реальными балансами бирж — так видно, если что-то не учтено.

STATS_DAYS = 40   # история грузится с запасом: продажам в начале месяца нужны их покупки
STABLES = {"USDT", "USDC", "FDUSD", "TUSD", "DAI", "BUSD", "USDE", "USD1", "PYUSD", "USDD", "UST", "HUSD"}

_hist_lock = asyncio.Lock()
_hist_next = {"t": 0.0, "gap": 0.6}  # следующий запрос истории не раньше t; пауза gap подстраивается
_hist_cache = {}          # "htx|пара|начало|конец" → строки; только окна, закончившиеся давно
_hist_loaded = {"ok": False}
_hist_progress = {"done": 0, "total": 0}
_HIST_FIELDS = ("id", "created-at", "type", "filled-amount", "price", "filled-fees", "fee-currency")


def _is_rate_limit(e):
    t = str(e).lower()
    return "rate" in t or "too many" in t or "too_many" in t or "429" in t


async def _hist_req(fn, *args):
    """Запрос истории через общую очередь: не чаще раза в gap сек. При отказе
    «слишком часто» замолкает ВСЯ очередь (а не один запрос) и ждёт всё дольше —
    лимит у биржи общий с торговлей, долбить его бесполезно."""
    for attempt in range(10):
        async with _hist_lock:
            wait = _hist_next["t"] - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            _hist_next["t"] = time.time() + _hist_next["gap"]
        try:
            res = await fn(*args)
            _hist_next["gap"] = max(0.6, _hist_next["gap"] * 0.97)  # проходит — понемногу ускоряемся
            return res
        except (asyncio.TimeoutError, aiohttp.ClientError) as e:
            if attempt >= 4:
                raise ExchangeError(f"сеть: {type(e).__name__} {e}".strip())
            await asyncio.sleep(2 * (attempt + 1))  # обрыв/таймаут — повторяем
            continue
        except ExchangeError as e:
            if not _is_rate_limit(e) or attempt == 9:
                raise
            pause = min(5 * (attempt + 1), 30)
            _hist_next["t"] = max(_hist_next["t"], time.time() + pause)
            _hist_next["gap"] = min(_hist_next["gap"] * 1.3, 5.0)  # биржа против — дальше реже


async def _hist_cache_load():
    if _hist_loaded["ok"] or not ctx.redis:
        return
    try:
        raw = await ctx.redis("GET", "arb:hist")
    except Exception:
        return  # не прочитали — и не пишем: старую историю HTX уже не отдаст
    _hist_loaded["ok"] = True
    try:
        if raw:
            _hist_cache.update(json.loads(raw))
    except Exception:
        pass


HIST_KEEP = 200 * 86400  # окна старше не нужны ни статистике (40 дн.), ни /arb_data hist (до 180 дн.)


async def _hist_cache_save():
    if not ctx.redis or not _hist_loaded["ok"]:
        return
    old = time.time() - HIST_KEEP
    for k in [k for k in _hist_cache if k.count("|") == 3 and float(k.rsplit("|", 1)[1]) < old]:
        _hist_cache.pop(k, None)
    raw = json.dumps(_hist_cache, separators=(",", ":"))
    try:
        await ctx.redis("SET", "arb:hist", raw)
    except Exception as e:
        # Раньше ошибка глоталась молча — и история каждый раз качалась заново, как в первый раз.
        print(f"[arb] история сделок не сохранилась ({len(raw) // 1024} КБ): {_err(e)}", flush=True)


# ---------- загрузка истории ----------

async def htx_trades(symbol, since, until, idle=False):
    """Все исполнения по паре на HTX за [since, until] (сек.). HTX отдаёт окнами по 48 ч."""
    out, seen = [], set()
    # Окна выравниваем по сетке 48 ч — тогда прошедшие окна одинаковые от запуска к запуску
    # и их можно не качать заново.
    step = 48 * 3600
    t = since - since % step
    while t < until:
        end = t + step  # окна встык (без зазора), повторы отсеиваем по id
        key = f"htx|{symbol}|{int(t)}|{int(end)}"
        _hist_progress["done"] += 1
        cached = _hist_cache.get(key)
        if cached is not None and len(cached) >= 500 and t > time.time() - 119 * 86400:
            cached = None  # сохранено старым способом, мог обрезаться на 500 — перекачиваем
        if cached is not None:
            rows_all = cached
        elif idle and end > until:
            rows_all = []  # по монете за последние 48 ч сделок не было — текущее окно пустое, запрос не нужен
        else:
            rows_all = await _htx_window(symbol, t, end)
            if end < time.time() - 600:  # окно закончилось — больше не изменится
                _hist_cache[key] = [{k: r.get(k) for k in _HIST_FIELDS} for r in rows_all]
        for r in rows_all:
            if r.get("id") not in seen and since <= r.get("created-at", 0) / 1000 <= until:
                seen.add(r.get("id"))
                out.append(r)
        t = end
    return out


async def _htx_window(symbol, t, end):
    """Одно окно истории HTX (до 48 ч) целиком. HTX отдаёт не больше 500 сделок за запрос и не
    описывает, в какую сторону листать (from/direct), — поэтому полное окно (500) делим пополам
    и качаем половины, пока каждая не влезет в один запрос."""
    rows = await _hist_req(htx_req, "GET", "/v1/order/matchresults", {
        "symbol": symbol, "start-time": int(t * 1000), "end-time": int(end * 1000) - 1, "size": 500}) or []
    if len(rows) < 500 or end - t < 1:
        return rows
    mid = t + (end - t) / 2
    out, seen = [], set()
    for r in await _htx_window(symbol, t, mid) + await _htx_window(symbol, mid, end):
        if r.get("id") not in seen:
            seen.add(r.get("id"))
            out.append(r)
    return out


WEEK = 7 * 86400
_GATE_FIELDS = ("id", "create_time", "create_time_ms", "side", "amount", "price", "fee", "fee_currency")
_MEXC_FIELDS = ("id", "orderId", "time", "qty", "quoteQty", "commission", "commissionAsset", "isBuyer")


async def _windowed(prefix, sym, since, until, fetch, fields, ts, uid, live=None):
    """История по паре окнами по 7 дней на общей сетке: прошедшие окна одинаковые от запуска к запуску,
    поэтому закончившиеся запоминаем (как у HTX) и повторно не качаем. fetch(t, end) — одно окно;
    ts(r) — время строки в сек., uid(r) — ключ для отсева повторов."""
    out, seen = [], set()
    t = since - since % WEEK
    while t < until:
        end = t + WEEK
        key = f"{prefix}|{sym}|{int(t)}|{int(end)}"
        _hist_progress["done"] += 1
        rows = _hist_cache.get(key)
        if rows is None and live is not None and end > until:
            rows = live.get(sym, [])  # текущую неделю уже получили одним запросом по всем парам
        if rows is None:
            rows = await fetch(t, end)
            if end < time.time() - 600:  # окно закончилось — больше не изменится
                _hist_cache[key] = [{k: r.get(k) for k in fields if k in r} for r in rows]
        for r in rows:
            k = uid(r)
            if k not in seen and since <= ts(r) <= until:
                seen.add(k)
                out.append(r)
        t = end
    return out


async def mexc_trades(sym, since, until):
    """Все исполнения по паре на MEXC за [since, until] (сек.), окнами по 7 дней (прошедшие — из памяти)."""
    async def fetch(t, end):
        out, seen, start = [], set(), int(t * 1000)
        while True:
            rows = await _hist_req(mexc_req, "GET", "/api/v3/myTrades", {"symbol": sym, "startTime": start,
                                                                         "endTime": int(end * 1000), "limit": 100}) or []
            new = [r for r in rows if (r.get("id"), r.get("orderId")) not in seen]
            for r in new:
                seen.add((r.get("id"), r.get("orderId")))
            out += new
            if len(rows) < 100 or not new:
                return out
            start = max(int(r["time"]) for r in rows)  # та же мс могла не влезть — повторы отсеем
    return await _windowed("mexc", sym, since, until, fetch, _MEXC_FIELDS,
                           lambda r: int(r.get("time") or 0) / 1000, lambda r: (r.get("id"), r.get("orderId")))


_HTX_BAD_STATES = {"canceled", "reject", "wallet-reject", "repealed", "failed", "confirm-error", "orphan",
                   "unknown", "verify-reject"}


async def htx_transfers(since, currencies=()):
    """Депозиты и выводы HTX с момента since: общий запрос по всем монетам плюс
    отдельно по каждой из currencies — общий HTX отдаёт не всегда целиком.
    Повторы (одна запись из обоих запросов) отсеиваем по id."""
    seen, out = set(), []

    async def query(kind, currency):
        frm = None
        while True:
            params = {"type": kind, "size": 500, "direct": "next"}  # next — от новых к старым
            if currency:
                params["currency"] = currency.lower()
            if frm:
                params["from"] = frm
            rows = await _hist_req(htx_req, "GET", "/v1/query/deposit-withdraw", params) or []
            for r in rows:
                t = r.get("created-at", 0) / 1000
                key = (kind, r.get("id"))
                if key in seen or t < since or str(r.get("state", "")).lower() in _HTX_BAD_STATES:
                    continue
                seen.add(key)
                amt, fee = D(str(r.get("amount") or 0)), D(str(r.get("fee") or 0))
                # С HTX списывается сумма + комиссия сверху (так выводит и бот).
                out.append({"ex": "HTX", "kind": kind, "asset": str(r.get("currency", "")).upper(), "t": t,
                            "amount": amt + fee if kind == "withdraw" else amt,
                            "fee": fee if kind == "withdraw" else D(0)})
            if len(rows) < 500 or not rows or min(r.get("created-at", 0) for r in rows) / 1000 < since:
                break
            frm = min(r["id"] for r in rows) - 1

    for kind in ("withdraw", "deposit"):
        try:
            await query(kind, None)
        except ExchangeError:
            pass  # без currency HTX может и отказать — тогда только по монетам
        for c in currencies:
            try:
                await query(kind, c)
            except ExchangeError:
                pass  # «currency not open» и т.п. — монеты нет на HTX, у неё и выводов нет
    return out


async def mexc_transfers(since, until):
    """Все депозиты и выводы MEXC (по всем монетам) за [since, until], окнами по 7 дней."""
    out = []
    t = since
    while t < until:
        end = min(t + 7 * 86400, until)
        p = {"startTime": int(t * 1000), "endTime": int(end * 1000), "limit": 1000}
        for r in await _hist_req(mexc_req, "GET", "/api/v3/capital/deposit/hisrec", dict(p)) or []:
            if int(r.get("status", 0)) == 5:  # 5 — зачислен
                out.append({"ex": "MEXC", "kind": "deposit", "asset": str(r.get("coin", "")).upper(),
                            "t": int(r.get("insertTime", 0)) / 1000, "amount": D(str(r.get("amount") or 0))})
        for r in await _hist_req(mexc_req, "GET", "/api/v3/capital/withdraw/history", dict(p)) or []:
            if int(r.get("status", 0)) not in (8, 9):  # 8 — ошибка, 9 — отменён
                # На MEXC комиссия вывода входит в сумму: списывается amount.
                out.append({"ex": "MEXC", "kind": "withdraw", "asset": str(r.get("coin", "")).upper(),
                            "t": int(r.get("applyTime", 0)) / 1000, "amount": D(str(r.get("amount") or 0)),
                            "fee": D(str(r.get("transactionFee") or 0))})
        t = end
    return out


@_bybit("by_transfers")
async def gate_transfers(since, until):
    """Депозиты и выводы Gate (по всем монетам) за [since, until]: Gate отдаёт окнами ≤30 дней."""
    out = []
    t = since
    while t < until:
        end = min(t + 29 * 86400, until)
        for kind, path in (("deposit", "/wallet/deposits"), ("withdraw", "/wallet/withdrawals")):
            offset = 0
            while True:
                rows = await _hist_req(gate_req, "GET", path, {"from": int(t), "to": int(end), "limit": 500,
                                                               "offset": offset}) or []
                for r in rows:
                    st = str(r.get("status", "")).upper()
                    if kind == "deposit" and st not in ("DONE", "DEP_CREDITED"):
                        continue
                    if kind == "withdraw" and st in ("CANCEL", "FAIL", "INVALID"):
                        continue
                    x = {"ex": "Gate", "kind": kind, "asset": str(r.get("currency", "")).upper(),
                         "t": float(r.get("timestamp") or 0), "amount": D(str(r.get("amount") or 0))}
                    if kind == "withdraw":
                        x["fee"] = D(str(r.get("fee") or 0))
                    out.append(x)
                if len(rows) < 500:
                    break
                offset += 500
        t = end
    return out


async def gate_all_balances():
    return {c: free + locked for c, (free, locked) in (await _gate_balances()).items() if free + locked > 0}


async def htx_all_balances():
    acc = await htx_account_id()
    data = await htx_req("GET", f"/v1/account/accounts/{acc}/balance")
    out = {}
    for item in (data or {}).get("list", []):
        v = D(str(item.get("balance") or 0))
        if v > 0:
            c = str(item.get("currency", "")).upper()
            out[c] = out.get(c, D(0)) + v
    return out


async def mexc_all_balances():
    data = await mexc_req("GET", "/api/v3/account")
    out = {}
    for b in data.get("balances", []):
        v = D(str(b.get("free") or 0)) + D(str(b.get("locked") or 0))
        if v > 0:
            out[str(b.get("asset", "")).upper()] = v
    return out


async def htx_recent_assets():
    """Монеты, которыми торговали на HTX за последние 48 ч (по всем парам сразу)."""
    now = time.time()
    rows = await htx_req("GET", "/v1/order/history", {"start-time": int((now - 48 * 3600 + 60) * 1000),
                                                      "end-time": int(now * 1000), "size": 1000}) or []
    _hist_progress["recent_cut"] = len(rows) >= 1000  # список неполный — по нему не судим, кто не торговался
    out = set()
    for r in rows:
        sym = str(r.get("symbol", "")).lower()
        if sym.endswith("usdt") and float(r.get("field-amount") or r.get("filled-amount") or 0) > 0:
            out.add(sym[:-4].upper())
    return out


async def track_assets_loop():
    """Раз в час запоминает монеты, которыми торговали на HTX, — чтобы /arb_stats не
    пропустил ручные сделки по монетам вне автоарбитража (HTX по всем парам сразу
    отдаёт историю только за 48 ч)."""
    while True:
        try:
            htx2asset = {cfg["htx_coin"].upper(): c.upper() for c, cfg in arb["coins"].items() if cfg.get("htx_coin")}
            found = {htx2asset.get(a, a) for a in await htx_recent_assets()}
            known = arb.setdefault("stats_coins", {})  # монета → когда последний раз видели сделку
            new = [a for a in found if a not in STABLES and (known.get(a) or 0) < time.time() - 86400]
            for a in new:
                known[a] = time.time()
            if new:
                await save()
        except Exception as e:
            print(f"[arb] track assets: {e}", flush=True)
        await asyncio.sleep(3600)


# ---------- учёт ----------

def _trade_events(asset, htx_rows, htx_coin, gate_rows, mexc_rows=()):
    """Сделки бирж в едином виде: (время, биржа, сторона, монет, $, комиссия монетами).
    MEXC — только старая история (до переезда на Gate)."""
    ev = []
    for r in htx_rows:
        q, p = D(str(r["filled-amount"])), D(str(r["price"]))
        fee, fc = D(str(r.get("filled-fees") or 0)), str(r.get("fee-currency") or "").upper()
        side = "buy" if str(r.get("type", "")).startswith("buy") else "sell"
        usd, coin_fee = q * p, D(0)
        if fc == "USDT":
            usd = usd + fee if side == "buy" else usd - fee
        elif fc == htx_coin.upper():
            coin_fee = fee
        ev.append((r["created-at"] / 1000, "HTX", side, q, usd, coin_fee))
    for r in gate_rows:
        q = D(str(r["amount"]))
        usd = q * D(str(r["price"]))
        fee, fc = D(str(r.get("fee") or 0)), str(r.get("fee_currency") or "").upper()
        side = "buy" if r.get("side") == "buy" else "sell"
        coin_fee = D(0)
        if fc == "USDT":
            usd = usd + fee if side == "buy" else usd - fee
        elif fc == asset.upper():
            coin_fee = fee
        t = float(r.get("create_time_ms") or 0) / 1000 or float(r.get("create_time") or 0)
        ev.append((t, "Gate", side, q, usd, coin_fee))
    for r in mexc_rows:
        q, usd = D(str(r["qty"])), D(str(r["quoteQty"]))
        fee, fc = D(str(r.get("commission") or 0)), str(r.get("commissionAsset") or "").upper()
        side = "buy" if r.get("isBuyer") else "sell"
        coin_fee = D(0)
        if fc == "USDT":
            usd = usd + fee if side == "buy" else usd - fee
        elif fc == asset.upper():
            coin_fee = fee
        ev.append((int(r["time"]) / 1000, "MEXC", side, q, usd, coin_fee))
    return ev


def asset_ledger(trades, transfer_ops):
    """Единый учёт монеты на обеих биржах. Партии: [кол-во, цена|None, время].
    Покупка → партия (кол-во уже без комиссии монетами). Продажа, комиссия, вывод
    «насовсем» списывают ПОСЛЕДНИЕ партии до этого момента; если партий нет — это
    монеты, бывшие до начала истории («старые запасы», цена неизвестна).
    Возвращает (списания, партии-остаток, сколько списано из старых запасов)."""
    items = []
    for t, ex, side, q, usd, coin_fee in trades:
        if side == "buy":
            items.append((t, 0, {"kind": "buy", "ex": ex, "q": q - coin_fee, "gross": q, "usd": usd}))
        else:
            items.append((t, 2, {"kind": "sell", "ex": ex, "q": q, "usd": usd}))
            if coin_fee > 0:
                items.append((t, 3, {"kind": "fee", "q": coin_fee, "why": "торговая комиссия монетой"}))
    for o in transfer_ops:
        if o["kind"] == "in":
            items.append((o["t"], 1, {"kind": "in", "q": o["q"]}))
        elif o["kind"] in ("fee", "out"):
            items.append((o["t"], 3, dict(o)))
    items.sort(key=lambda x: (x[0], x[1]))
    lots, uses, opening = [], [], D(0)
    for t, _, o in items:
        if o["kind"] in ("buy", "in"):
            if o["q"] > 0:
                lots.append([o["q"], (o["usd"] / o["q"]) if o["kind"] == "buy" else None, t])
            continue
        need = o["q"]
        while need > 0 and lots:
            lot = lots[-1]
            k = min(need, lot[0])
            uses.append({"t": t, "kind": o["kind"], "ex": o.get("ex"), "q": k, "lot_t": lot[2],
                         "cost": None if lot[1] is None else k * lot[1],
                         "usd": o["usd"] * k / o["q"] if o["kind"] == "sell" else D(0)})
            lot[0] -= k
            need -= k
            if lot[0] <= 0:
                lots.pop()
        if need > 0:
            opening += need
            uses.append({"t": t, "kind": o["kind"], "ex": o.get("ex"), "q": need, "lot_t": None, "cost": None,
                         "usd": o["usd"] * need / o["q"] if o["kind"] == "sell" else D(0)})
    return uses, lots, opening


def asset_period(trades, uses, since):
    """Итог монеты за период + сверка количества купленного за период."""
    r = {"buy_q": D(0), "buy_usd": D(0), "buy_n": 0, "sell_q": D(0), "sell_usd": D(0), "sell_n": 0,
         "buy_ex": set(), "sell_ex": set(), "pnl": D(0), "cost": D(0), "fee_cost": D(0),
         "unm_q": D(0), "unm_usd": D(0), "early_q": D(0),
         # куда делось купленное ЗА ПЕРИОД (по количеству):
         "p_bought": D(0), "p_sold": D(0), "p_fee": D(0), "p_out": D(0)}
    for t, ex, side, q, usd, coin_fee in trades:
        if t < since:
            continue
        k = "buy" if side == "buy" else "sell"
        r[k + "_q"] += q
        r[k + "_usd"] += usd
        r[k + "_n"] += 1
        r[k + "_ex"].add(ex)
        if side == "buy":
            r["p_bought"] += q - coin_fee
    for u in uses:
        if u["t"] >= since:
            if u["kind"] == "sell":
                if u["cost"] is None:
                    r["unm_q"] += u["q"]
                    r["unm_usd"] += u["usd"]
                else:
                    r["pnl"] += u["usd"] - u["cost"]
                    r["cost"] += u["cost"]
                    if u["lot_t"] < since:
                        r["early_q"] += u["q"]
            elif u["kind"] == "fee" and u["cost"] is not None:
                r["pnl"] -= u["cost"]
                r["fee_cost"] += u["cost"]
        if u["lot_t"] is not None and u["lot_t"] >= since and u["cost"] is not None:
            r["p_" + {"sell": "sold", "fee": "fee", "out": "out"}[u["kind"]]] += u["q"]
    r["p_left"] = r["p_bought"] - r["p_sold"] - r["p_fee"] - r["p_out"]
    return r


def _left_short(left, places):
    """Непроданное из купленного за период: сколько лежит (HTX / Gate / BingX / в пути), сколько ушло мимо продажи."""
    have = min(left, sum(places.values(), D(0)))
    out = []
    if have > left * D("0.01"):
        out.append(f"⏳ {_qty(have)} шт.")
    if left - have > left * D("0.01"):
        out.append(f"↗️ {_qty(left - have)} шт.")
    return " ".join(out)


def _money(x):
    return f"{x:,.2f}".replace(",", " ")


def _qty(x):
    return f"{x:,.4f}".rstrip("0").rstrip(".").replace(",", " ")


async def usdt_capital(patient=False, htx_bal=None):
    """USDT, доступный боту сейчас: HTX + Gate + кошельки бота (BNB, Arbitrum, Avalanche, Aptos) +
    промежуточный кошелёк цепочки. Возвращает (сумма, [(где, сколько)], [что не посчиталось]).
    patient — для отчёта в фоне: если BingX закрыл запросы, дождаться.
    htx_bal — уже прочитанные балансы HTX: USDT и монеты должны быть из одного ответа, иначе покупка между ними теряется."""
    parts, errs = [], []

    async def one(name, coro):
        try:
            parts.append((name, D(str(await coro))))
        except Exception as e:
            errs.append(f"{name}: {_err(e)[:60]}")

    async def htx_usdt():
        if htx_bal is not None:
            return htx_bal.get("USDT", D(0))
        free, frozen = await htx_balance("usdt")
        return free + frozen

    async def evm_usdt(cid, query, token, acct=None):
        net = await _evm_net_by_chain_id(cid, query)
        dec = await evm_decimals(net, token)
        return D(await evm_balance(net, token, acct)) / D(10) ** dec

    async def apt_usdt():
        return D(await aptos_usdt_balance()) / D(10) ** 6

    jobs = [one("HTX", htx_usdt()), one("Gate", gate_total("USDT"))]
    titles = {56: "кошелёк BNB", 42161: "кошелёк Arbitrum", 43114: "кошелёк Avalanche"}
    for cid, query, token in TOPUP_NETS:
        jobs.append(one(titles.get(cid, query), evm_usdt(cid, query, token)))
    if APTOS_PRIVATE_KEY or EVM_PRIVATE_KEY:
        jobs.append(one("кошелёк Aptos", apt_usdt()))
    if RELAY["acct"]:
        jobs.append(one("промежуточный", evm_usdt(42161, "Arbitrum One", ARB_USDT, RELAY["acct"])))

        async def relay_apt():
            return D(await aptos_usdt_balance(relay_aptos_keys())) / D(10) ** 6
        jobs.append(one("промежуточный Aptos", relay_apt()))
    if exchanges.BINGX["key"]:
        async def bx_usdt():
            (free, locked), fund = await asyncio.gather(bx_balance("USDT"), bxs_fund("USDT"))
            return free + locked + fund
        jobs.append(one("BingX", bx_patient(bx_usdt) if patient else bx_usdt()))
    if exchanges.BYBIT["key"]:
        async def by_usdt():
            return sum(await by_accounts("USDT"))
        jobs.append(one("Bybit", by_usdt()))
    await asyncio.gather(*jobs)
    return sum((v for _, v in parts), D(0)), parts, errs


async def bid_prices():
    """Цены покупателя (лучший bid) всех пар к USDT одним запросом с каждой биржи:
    ({монета HTX: bid}, {монета Gate: bid}, [ошибки])."""
    hx, gt, errs = {}, {}, []
    try:
        async with http().get("https://api.huobi.pro/market/tickers", headers=HTX_HEADERS, timeout=TIMEOUT) as r:
            data = await r.json(content_type=None)
        for t in (data or {}).get("data") or []:
            s = str(t.get("symbol") or "")
            if s.endswith("usdt") and t.get("bid"):
                hx[s[:-4].upper()] = D(str(t["bid"]))
    except Exception as e:
        errs.append(f"цены HTX: {type(e).__name__}")
    try:
        async with http().get("https://api.gateio.ws/api/v4/spot/tickers", timeout=TIMEOUT) as r:
            data = await r.json(content_type=None)
        for t in data if isinstance(data, list) else []:
            cp = str(t.get("currency_pair") or "")
            if cp.endswith("_USDT") and t.get("highest_bid"):
                gt[cp[:-5].upper()] = D(str(t["highest_bid"]))
    except Exception as e:
        errs.append(f"цены Gate: {type(e).__name__}")
    return hx, gt, errs


async def deals_in_transit(gate_bal, htx_bal=None, bx_bal=None):
    """Монеты идущих сделок, которые ушли с биржи покупки, но ещё не зачислены на биржу продажи: {монета: кол-во}.
    Балансы — {монета: свободно + в ордерах}. Партию считаем с момента вывода, а не после его проверки: с HTX монеты уходят
    раньше, и до проверки их не было видно нигде."""
    out = {}
    for coin, d in list(deals.items()):
        if d.get("manual_sold") or (d.get("sell_manual") and d.get("manual_seen")):
            continue  # продаёшь сам и монеты уже дошли до биржи — дальше они на ней (или уже не наши)
        sent = sum((D(b["amount"]) for b in d.get("batches") or [] if b.get("ok") or not is_bx(d)), D(0))
        if sent <= 0:
            continue
        arrived = _dd(d, "sold_qty")
        there = {"gate": gate_bal, "bingx": bx_bal}.get(d.get("venue") or "gate")
        if d.get("gate_baseline") is not None and there:
            arrived += max(D(0), D(there.get(coin.upper(), 0)) - D(d["gate_baseline"]))
        left = sent - arrived
        if left > 0 and not is_bx(d):
            # Вывод ещё обрабатывается — монеты партии пока на HTX и посчитаны там (кроме купленных после неё и отложенных).
            here = D((htx_bal or {}).get(hcoin(coin, d["cfg"]).upper(), 0))
            left -= max(D(0), here - _dd(d, "unw_qty") - D((arb.get("carry", {}).get(coin) or {}).get("qty") or 0))
        if left > 0:
            out[coin.upper()] = out.get(coin.upper(), D(0)) + left
    return out


async def coins_capital(htx_bal, gate_bal, bx_bal=None):
    """Монеты (не USDT) на HTX, на Gate, на BingX и в пути между ними — по текущей цене покупателя.
    Возвращает (сумма $, [(где, $)], [(монета, кол-во, $, где)], [ошибки])."""
    hx, gt, errs = await bid_prices()
    items = []

    def add(coin, q, price, where):
        if price and q > 0:
            items.append((coin, q, q * price, where))

    for c, q in (htx_bal or {}).items():
        if c != "USDT":
            add(c, q, hx.get(c) or gt.get(c), "HTX")
    for c, q in (gate_bal or {}).items():
        c = str(c).upper()
        if c != "USDT":
            add(c, q, gt.get(c) or hx.get(c), "Gate")
    for c, q in (bx_bal or {}).items():
        if c != "USDT":
            add(c, q, gt.get(c) or hx.get(c), "BingX")
    try:
        for c, q in (await deals_in_transit({str(k).upper(): v for k, v in (gate_bal or {}).items()}, htx_bal, bx_bal)).items():
            add(c, q, gt.get(c) or hx.get(c), "в пути")
    except Exception as e:
        errs.append(f"монеты в пути: {_err(e)[:60]}")
    if htx_bal is None:
        errs.append("монеты на HTX")
    if gate_bal is None:
        errs.append("монеты на Gate")
    places = {}
    for _, _, usd, where in items:
        places[where] = places.get(where, D(0)) + usd
    return sum(places.values(), D(0)), list(places.items()), sorted(items, key=lambda x: -x[2]), errs


async def day_read():
    """Замер всего капитала (биржи, кошельки, монеты, в пути) в таблицу по дням. Возвращает (USDT, где лежат, что не посчиталось)."""
    async def quiet(coro):
        try:
            return await coro
        except Exception:
            return None
    with_bx = bool(exchanges.BINGX["key"])
    hb, gb, bxb = await asyncio.gather(quiet(htx_all_balances()), quiet(gate_all_balances()),
                                       quiet(bx_patient(bx_all_balances)) if with_bx else asyncio.sleep(0, None))
    (usdt, parts, errs), (coins, _, _, cerr) = await asyncio.gather(
        usdt_capital(patient=True, htx_bal=hb), coins_capital(hb, gb, bxb))
    if await daybook.load(ctx.redis):
        daybook.add_read(usdt + coins, coins, errs or cerr or (with_bx and bxb is None))
        await daybook.save(ctx.redis)
    return usdt, parts, errs


@router.message(Command("arb_days"))
async def cmd_days(message: types.Message):
    """Баланс и прибыль по дням."""
    if not await _guard(message):
        return
    text, kb = await days_screen()
    await message.answer(text, parse_mode="HTML", reply_markup=kb)


async def days_screen(month=""):
    if not await daybook.load(ctx.redis):
        return "⚠️ Таблица не прочиталась, попробуй ещё раз через минуту.", None
    text, months = daybook.text(month)
    b = lambda t, d: InlineKeyboardButton(text=t, callback_data=d)
    nav = [b(daybook.MONTHS[int(m[5:]) - 1].capitalize(), f"p:days:{m}") for m in months[-6:]]
    return text, InlineKeyboardMarkup(inline_keyboard=[nav[i:i + 3] for i in range(0, len(nav), 3)] + [
        [b("📄 Файл Excel", "p:do:daysfile")], [b("⬅️ Прибыль", "p:stats"), b("🏠 Главная", "p:home")]])


async def cmd_days_file(message):
    if not await _guard(message):
        return
    if not await daybook.load(ctx.redis):
        await message.answer("⚠️ Таблица не прочиталась, попробуй ещё раз через минуту.")
        return
    await message.answer_document(types.BufferedInputFile(daybook.xlsx(), filename=f"balans_{daybook.day_of(time.time())}.xlsx"),
                                  caption="📅 Баланс и прибыль по дням")


# ---------- полный отчёт: считается сам раз в час, показывается сразу ----------

STATS_EVERY = 3600
_stats = {"t": 0.0, "msgs": [], "loaded": False, "lock": None}


async def _stats_load():
    """Последний готовый отчёт (переживает перезапуск)."""
    if _stats["loaded"] or not ctx.redis:
        return
    try:
        raw = await ctx.redis("GET", "arb:stats")
    except Exception:
        return
    _stats["loaded"] = True
    if raw and not _stats["t"]:
        try:
            got = json.loads(raw)
            if got.get("v") == STATS_V:
                _stats.update(t=float(got["t"]), msgs=list(got["msgs"]))
        except Exception:
            pass


async def stats_refresh(say=None):
    """Пересчитать отчёт. Уже считается — дождаться и взять тот же."""
    asked = time.time()
    _stats["lock"] = _stats["lock"] or asyncio.Lock()
    async with _stats["lock"]:
        if _stats["t"] < asked or not _stats["msgs"]:
            msgs = await build_stats(say)
            _stats.update(t=time.time(), msgs=msgs)
            if ctx.redis:
                try:
                    await ctx.redis("SET", "arb:stats", json.dumps({"t": _stats["t"], "msgs": msgs, "v": STATS_V}, ensure_ascii=False))
                except Exception as e:
                    print(f"[arb] отчёт не сохранился: {_err(e)[:100]}", flush=True)
    return _stats["msgs"]


async def stats_loop():
    await asyncio.sleep(120)  # после запуска — сначала сделки
    while True:
        try:
            await _stats_load()
            busy = any(d.get("buying") for d in deals.values())  # лимит запросов у бирж общий с торговлей
            age = time.time() - _stats["t"]
            if store["loaded"] and age >= STATS_EVERY and (not busy or age >= STATS_EVERY * 1.5):
                t = time.time()
                await stats_refresh()
                print(f"[arb] отчёт пересчитан за {time.time() - t:.0f} с", flush=True)
        except Exception as e:
            print(f"[arb] отчёт раз в час: {type(e).__name__} {_err(e)[:150]}", flush=True)
            await asyncio.sleep(600)
        await asyncio.sleep(60)


@router.message(Command("arb_stats"))
async def cmd_stats(message: types.Message):
    """Полный отчёт: готовый — сразу; ещё не считался — посчитать сейчас."""
    if not await _guard(message):
        return
    await _stats_load()
    if _stats["msgs"]:
        await _stats_show(message)
    else:
        await cmd_stats_now(message)


async def _stats_show(message):
    msk = datetime.datetime.fromtimestamp(_stats["t"], datetime.timezone(datetime.timedelta(hours=3)))
    msgs = list(_stats["msgs"])
    msgs[-1] += f"\n🕐 Посчитан в {msk:%H:%M} ({_ago(_stats['t'])} назад), обновляется раз в час"
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📅 По дням", callback_data="p:days"),
                                                InlineKeyboardButton(text="🔄 Посчитать заново", callback_data="p:do:statsnow")],
                                               [InlineKeyboardButton(text="📦 Данные и выгрузка", callback_data="p:stats"),
                                                InlineKeyboardButton(text="🏠 Главная", callback_data="p:home")]])
    for i, m in enumerate(msgs):
        await message.answer(m, parse_mode="HTML", reply_markup=kb if i == len(msgs) - 1 else None)


async def cmd_stats_now(message):
    if not await _guard(message):
        return
    wait = await message.answer("⏳ Собираю историю по всем монетам… Обычно 2–3 минуты, первый раз дольше.")

    async def say(text):
        try:
            await wait.edit_text(text)
        except Exception:
            pass
    await stats_refresh(say)
    try:
        await wait.delete()
    except Exception:
        pass
    await _stats_show(message)


STATS_V = 2         # вид отчёта: сохранённый в прежнем виде не показываем, считаем заново
STATS_MAX = 3950    # знаков в отчёте без разметки (у Телеграма предел 4096; запас — на строку «Посчитан в»)


def _tg_len(text):
    """Длина сообщения, как её считает Телеграм: без тегов, эмодзи — за два знака."""
    return len(html.unescape(re.sub(r"<[^>]+>", "", text)).encode("utf-16-le")) // 2


def stats_text(head, periods, tail):
    """Отчёт одним сообщением: head, сделки по периодам, tail. periods — [(название, [(прибыль, строка)])], строки по
    убыванию важности. Не помещается — убираем самые мелкие монеты, начиная с самого длинного списка."""
    keep = [len(rows) for _, rows in periods]

    def render():
        out = [head]
        for i, (title, rows) in enumerate(periods):
            lines = [line for _, line in rows[:keep[i]]]
            if keep[i] < len(rows):
                cut = rows[keep[i]:]
                lines.append(f"… ещё монет: {len(cut)}, вместе {sum((x[0] for x in cut), D(0)):+.2f}$")
            body = "\n".join(lines) or "сделок не было"
            # Сутки видны сразу, неделя и месяц свёрнуты — раскрываются нажатием.
            out.append(f"\n📅 <b>{title}</b>\n" + (body if i == 0 or len(lines) < 5 else f"<blockquote expandable>{body}</blockquote>"))
        return "\n".join(out + [tail])
    text = render()
    while _tg_len(text) > STATS_MAX and max(keep, default=0) > 3:
        keep[max(range(len(keep)), key=lambda i: (keep[i], i))] -= 1
        text = render()
    return text


async def build_stats(say=None):
    """Сделки и прибыль за сутки / неделю / месяц по истории бирж — по всем монетам. Возвращает сообщения отчёта."""
    # Сначала — сверка идущих сделок с историей Gate: монеты, проданные вручную (или выведенные)
    # мимо бота, закрывают сделку, чтобы она не висела «в пути» и не держала монету.
    settled, settle_err = [], []
    for coin, d in list(deals.items()):
        if d.get("manual_sold"):
            continue
        try:
            if await settle_from_history(d, force=True):
                settled.append(coin)
        except Exception as e:
            settle_err.append(f"{coin}: {_err(e)[:60]}")
    if settled:
        await save()
    try:  # сделки, закрытые без найденных продаж, — ещё раз по истории Gate (спот + «Конвертация»)
        resettled = await recheck_unsettled(force=True)
    except Exception as e:
        resettled = []
        settle_err.append(f"итоги без продаж: {_err(e)[:60]}")
    now = time.time()
    since_all = now - STATS_DAYS * 86400
    periods = [("Сутки", now - 86400), ("Неделя", now - 7 * 86400), ("Месяц", now - 30 * 86400)]
    await _hist_cache_load()
    problems = []

    # --- какие монеты: всё, что встречается на биржах ---
    htx2asset = {}  # тикер на HTX → тикер на Gate (MONAD → MON)
    for c, cfg in arb["coins"].items():
        if cfg.get("htx_coin"):
            htx2asset[cfg["htx_coin"].upper()] = c.upper()
    asset2htx = {v: k for k, v in htx2asset.items()}

    async def safe(name, coro):
        try:
            return await coro
        except Exception as e:
            problems.append(f"{name}: {(str(e) or type(e).__name__)[:100]}")
            return None

    old_mexc = bool(MEXC_API_KEY and MEXC_API_SECRET)  # старая история MEXC — если ключ ещё задан

    async def quiet(coro):
        """Старая история MEXC: ключ могли уже отключить — тогда просто без неё."""
        try:
            return await coro
        except Exception:
            return None

    with_bx = bool(exchanges.BINGX["key"])
    gate_tr, mexc_tr, hb, gb, recent, flash, bx_tr, bxb = await asyncio.gather(
        safe("Gate депозиты/выводы", gate_transfers(since_all, now)),
        quiet(mexc_transfers(since_all, now)) if old_mexc else asyncio.sleep(0, None),
        safe("HTX балансы", htx_all_balances()), safe("Gate балансы", gate_all_balances()),
        safe("HTX сделки за 48 ч", htx_recent_assets()),
        quiet(gate_flash_orders(since_all)),  # «Конвертация» Gate: нет прав у ключа — просто без неё
        safe("BingX депозиты/выводы", bx_patient(lambda: bxs_transfers(since_all, now))) if with_bx else asyncio.sleep(0, None),
        safe("BingX балансы", bx_patient(bx_all_balances)) if with_bx else asyncio.sleep(0, None))
    def norm(a):  # PROPY → PRO, MONAD → MON; MAGIC-ARB, ZIL-ZILEVM, USDT-BSC — та же монета в другой сети
        a = str(a).upper().split("-")[0]
        return htx2asset.get(a, a)
    balances = {}
    for c, v in (hb or {}).items():
        balances[norm(c)] = balances.get(norm(c), D(0)) + v
    for c, v in (gb or {}).items():
        c = str(c).upper().split("-")[0]
        balances[c] = balances.get(c, D(0)) + v
    # Монеты — только те, где за период было движение: список автоарбитража, депозиты/выводы (в каждой
    # сделке монета уходит с HTX и приходит на Gate) и сделки HTX за 48 ч. Раньше сюда шла каждая монета,
    # что когда-либо встречалась (и пыль на балансах), — список только рос, и /arb_stats шёл всё дольше.
    known = arb.setdefault("stats_coins", {})
    for k in [k for k, ts in known.items() if not ts or ts < since_all]:
        known.pop(k)  # давно без сделок (или запомнено старой версией без времени) — не нужна
    assets = {norm(c) for c in arb["coins"]} | {norm(c) for c in (recent or set())} | {norm(c) for c in known}
    assets |= {str(x["asset"]).upper().split("-")[0] for x in (gate_tr or []) + (mexc_tr or [])}
    assets |= {c for _, c, _, _, _ in flash or []}
    assets = {a for a in assets if a and a not in STABLES}
    htx_tr = await safe("HTX депозиты/выводы",
                        htx_transfers(since_all, sorted(asset2htx.get(a, a) for a in assets)))
    # Вывод с HTX без депозита на Gate (монету продали на HTX, вывели в другое место) — тоже движение.
    assets |= {norm(x["asset"]) for x in (htx_tr or []) if norm(x["asset"]) not in STABLES}
    transfers = []
    for x in (htx_tr or []) + (gate_tr or []) + (mexc_tr or []) + (bx_tr or []):
        x["asset"] = norm(x["asset"]) if x["ex"] == "HTX" else str(x["asset"]).upper().split("-")[0]
        transfers.append(x)
    assets |= {x["asset"] for x in transfers if x["asset"] not in STABLES}
    bx_buys = [b for b in arb.get("bx_buys") or [] if b["t"] >= since_all]
    assets |= {b["c"] for b in bx_buys}
    by_sells = [b for b in arb.get("by_sells") or [] if b["t"] >= since_all]
    assets |= {b["c"] for b in by_sells}
    # Историю BingX спрашиваем только по монетам, которые туда приходили, уходили оттуда или бот ими там торговал.
    on_bx = ({x["asset"] for x in bx_tr or []} | {b["c"] for b in bx_buys}
             | {b["c"] for b in by_sells if b.get("ex") == "BingX"}) - set(STABLES) if with_bx else set()
    if with_bx and bx_tr is None:
        on_bx |= assets  # депозиты BingX не прочитались — спросим её историю по всем монетам
    assets |= {x["asset"] for x in bx_tr or [] if x["asset"] not in STABLES}
    assets = sorted(a for a in assets if a)

    step = 48 * 3600
    per = (int((now - (since_all - since_all % step)) // step) + 1) \
        + (int((now - (since_all - since_all % WEEK)) // WEEK) + 1) * (2 if old_mexc else 1)
    _hist_progress.update(done=0, total=len(assets) * per)

    gate_live = await gate_trades_live(now)
    # Кто торговался на HTX за 48 ч (и у кого сейчас стоят ордера — их исполнения в истории ордеров видны не сразу).
    quiet_htx = None if recent is None or _hist_progress.get("recent_cut") else \
        {norm(c) for c in recent} | set(deals) | set(_amb_orders()) | set(_csell()) | set(arb.get("carry", {})) | {norm(r["coin"].upper()) for r in rescues}

    async def load(asset):
        hc = asset2htx.get(asset, asset)
        hsymb = (arb["coins"].get(asset) or {}).get("htx_symbol")
        if not hsymb:
            try:
                hsymb = await htx_usdt_pair(hc)
            except Exception as e:
                problems.append(f"{asset}: не узнал пару на HTX ({type(e).__name__} {str(e)[:60]})")
                return asset, None
        hrows, grows, mrows = [], [], []
        if hsymb:
            idle = quiet_htx is not None and asset not in quiet_htx
            hrows = await safe(f"{asset} HTX сделки", htx_trades(hsymb, since_all, now, idle=idle))
            if hrows is None:
                return asset, None
        try:
            grows = await gate_trades(gsym(asset), since_all, now, live=gate_live)
        except ExchangeError as e:
            if not re.search(r"INVALID_CURRENCY|INVALID_PARAM", str(e)):  # пары нет на Gate — просто нет сделок
                problems.append(f"{asset} Gate сделки: {str(e)[:100]}")
                return asset, None
        if old_mexc:
            mrows = await quiet(mexc_trades(f"{asset}USDT", since_all, now)) or []
        ev = _trade_events(asset, hrows, hc, grows, mrows)
        ev += [(t, "Gate", side, q, usd, D(0)) for t, c, side, q, usd in flash or [] if c == asset]
        bev = []
        if asset in on_bx:
            try:
                bev = _bx_events(asset, await _bx_fills(asset, since_all, now, strict=False))
            except Exception as e:
                if _is_rate_limit(e):
                    problems.append(f"{asset}: BingX просит подождать с историей — нажми «Прибыль» ещё раз через 5 минут")
                elif not re.search(r"symbol.{0,40}(not|invalid|exist)|invalid.{0,20}symbol|109425|109418|100421|100490", str(e), re.I):  # пары нет на BingX — сделок нет
                    problems.append(f"{asset} BingX сделки: {_err(e)[:100]}")
        ev += bev
        # Свои записи бота о BingX нужны, только если биржа этих сделок уже не отдаёт (старше её истории).
        old = {side: min((x[0] for x in bev if x[2] == side), default=now) for side in ("buy", "sell")}
        ev += [(b["t"], "BingX", "buy", D(b["q"]), D(b["usd"]), D(0)) for b in bx_buys if b["c"] == asset and b["t"] < old["buy"] - 60]
        ev += [(b["t"], b.get("ex", "Bybit"), "sell", D(b["q"]), D(b["usd"]), D(0)) for b in by_sells
               if b["c"] == asset and (b.get("ex") != "BingX" or b["t"] < old["sell"])]
        return asset, ev

    async def progress():
        last = ""
        while True:
            await asyncio.sleep(10)
            txt = (f"⏳ Собираю историю… монет: {len(assets)}, загружено {_hist_progress['done']} из "
                   f"~{_hist_progress['total']} кусков истории HTX и Gate. Прошлые дни запоминаются — повторно быстро."
                   + (f"\nBingX просит подождать ещё {int(_bx_hist['next'] - time.time())} сек." if _bx_hist["next"] - time.time() > 5 else ""))
            if txt != last:
                last = txt
                if say:
                    await say(txt)

    prog = asyncio.ensure_future(progress())
    try:
        loaded = await asyncio.gather(*[load(a) for a in assets])
    finally:
        prog.cancel()
    await _hist_cache_save()

    books = {}
    for asset, trades in loaded:
        if trades is None:
            continue
        # Переводы между биржами монет не меняют — учитываем только комиссии вывода (монетами).
        tops = [{"t": x["t"], "kind": "fee", "q": x["fee"]} for x in transfers
                if x["asset"] == asset and x["kind"] == "withdraw" and x.get("fee", 0) > 0]
        if not trades:
            continue
        uses, lots, opening = asset_ledger(trades, tops)
        books[asset] = (trades, tops, uses, lots, opening)

    where_all = "HTX, Gate и BingX" if with_bx else "HTX и Gate"
    blocks = []
    # Балансы читаем заново: история собиралась минуты, за это время бот покупал и продавал.
    hb2, gb2, bxb2 = await asyncio.gather(safe("Балансы HTX", htx_all_balances()), quiet(gate_all_balances()),
                                          quiet(bx_patient(bx_all_balances)) if with_bx else asyncio.sleep(0, None))
    hb, gb, bxb = hb2 if hb2 is not None else hb, gb2 if gb2 is not None else gb, bxb2 if bxb2 is not None else bxb
    (usdt, cap_parts, cap_err), (coins_usd, coin_places, coin_items, coin_err) = await asyncio.gather(
        usdt_capital(patient=True, htx_bal=hb2), coins_capital(hb, gb, bxb))
    capital = usdt + coins_usd
    if await daybook.load(ctx.redis):
        daybook.add_read(capital, coins_usd, cap_err or coin_err or hb2 is None or gb2 is None or (with_bx and bxb2 is None))
        daybook.add_pnl(daybook.pnl_by_day(books, arb.get("gas_log")), bool(problems))
        await daybook.save(ctx.redis)
    shown = [x for x in coin_items if x[2] >= 1][:12]
    rest = coins_usd - sum((x[2] for x in shown), D(0))
    coins_txt = [f"{c} {_money(v)}$ ({w})" for c, q, v, w in shown] + ([f"мелочь {_money(rest)}$"] if rest >= D("0.01") else [])
    blocks.append(f"\n💼 Капитал сейчас: <b>{_money(capital)}$</b>"
                  f"\n• USDT {_money(usdt)}$: " + ", ".join(f"{k} {_money(v)}" for k, v in cap_parts if v >= D("0.01"))
                  + f"\n• монеты {_money(coins_usd)}$" + (": " + ", ".join(coins_txt) if coins_txt else "")
                  + (f"\n⚠️ Не посчитал: {html.escape(', '.join(cap_err + coin_err)[:300])}" if cap_err or coin_err else ""))
    # Где непроданные монеты сейчас на самом деле: HTX, Gate, в пути. Чего там нет — ушло с бирж мимо
    # продажи на HTX/Gate (вывели на другую биржу, продали там) — так и пишем, а не «не продано».
    held = {}
    for c, q in (hb or {}).items():
        held.setdefault(norm(c), {}).setdefault("HTX", D(0))
        held[norm(c)]["HTX"] += q
    for c, q in (gb or {}).items():
        c = str(c).upper().split("-")[0]
        held.setdefault(c, {}).setdefault("Gate", D(0))
        held[c]["Gate"] += q
    for c, q in (bxb or {}).items():
        c = str(c).split("-")[0]
        held.setdefault(c, {}).setdefault("BingX", D(0))
        held[c]["BingX"] += q
    for c, q, _, w in coin_items:
        if w == "в пути":
            held.setdefault(c, {})["в пути"] = q
    if settled:
        blocks.append("🔄 Сверил сделки с историей Gate: <b>" + ", ".join(settled) + "</b> — монеты уже ушли с Gate "
                      "(продано вручную или выведено), а бот считал сделку идущей. Закрываю, итог — отдельным сообщением.")
    if resettled:
        blocks.append("🔄 Нашёл в истории Gate продажи по закрытым без итога сделкам: <b>" + ", ".join(resettled)
                      + "</b> — итог отдельным сообщением.")
    waiting = [d["coin"] for d in arb.get("unsettled") or []]
    if waiting:
        blocks.append("⏳ Жду продаж в истории Gate (итог пока не посчитан): " + ", ".join(f"<b>{c}</b>" for c in waiting))
    active = [(c, deal_stage(d)) for c, d in deals.items() if c not in settled]
    if active:
        blocks.append("⏳ Идут сделки: " + "; ".join(f"<b>{c}</b> — {st}" for c, st in sorted(active)))
    if settle_err:
        blocks.append("⚠️ Не смог сверить с историей Gate: " + html.escape("; ".join(settle_err)[:300]))
    if problems:
        blocks.append("⚠️ <b>Не удалось получить</b> (итог может быть неполным): " + html.escape("; ".join(problems)[:500]))
    totals, lists = [], []
    for title, since in periods:
        rows, tot = [], {"pnl": D(0), "cost": D(0), "buy_usd": D(0), "sell_usd": D(0)}
        for asset, (trades, tops, uses, lots, opening) in books.items():
            r = asset_period(trades, uses, since)
            if not (r["buy_n"] or r["sell_n"]):
                continue
            gas = sum((D(g["usd"]) for g in arb.get("gas_log") or [] if g["c"] == asset and since <= g["t"] <= now), D(0))
            r["pnl"] -= gas
            for k in ("pnl", "cost", "buy_usd", "sell_usd"):
                tot[k] += r[k]
            pct = f" ({r['pnl'] / r['cost'] * 100:+.2f}%)" if r["cost"] else ""
            line = f"• {asset} {r['pnl']:+.2f}${pct} · {_money(r['buy_usd'])} → {_money(r['sell_usd'])}$"
            if r["unm_q"] > r["sell_q"] * D("0.001"):
                line += f" ⚠️ {_qty(r['unm_q'])} шт. старые, не в прибыли"
            if r["p_left"] > r["p_bought"] * D("0.002") and r["buy_q"]:
                line += " " + _left_short(r["p_left"], held.get(asset) or {})
            rows.append((r["pnl"], line))
        pct = f" ({tot['pnl'] / capital * 100:+.2f}%)" if capital > 0 else ""
        totals.append(f"{title}: <b>{tot['pnl']:+.2f}$</b>{pct} · оборот {_money(tot['buy_usd'])} → {_money(tot['sell_usd'])}$")
        lists.append((title, sorted(rows, key=lambda x: -abs(x[0]))))
    head = "\n".join([f"📊 <b>Прибыль</b> ({where_all}{', старая MEXC' if mexc_tr is not None else ''})"] + totals + blocks)
    tail = ("\n<i>Монета, прибыль, куплено → продано в $. Все комиссии уже вычтены, % в итогах — от капитала. "
            "⏳ не продано, ↗️ ушло с бирж без продажи там.</i>")
    return [stats_text(head, lists, tail)]


@router.message(Command("arb_list"))
async def cmd_list(message: types.Message):
    """Монеты в автоарбитраже с настройками — мгновенно, без запросов к биржам."""
    if not await _guard(message):
        return
    if not arb["coins"]:
        await message.answer(_store_warning() or "Список автоарбитража пуст. Добавить: /arb_add PEPE 3 bsc")
        return
    lines = [f"📋 <b>Монеты в автоарбитраже ({len(arb['coins'])})</b> · "
             f"{'▶️ ВКЛ' if arb['enabled'] else '⏸ ВЫКЛ'} · {'🧪 тест' if arb['dry_run'] else '💸 реальные сделки'}", ""]
    for coin, c in sorted(arb["coins"].items()):
        net = c["net"]
        flags = []
        if c.get("htx_coin") and c["htx_coin"] != coin:
            flags.append(f"на HTX {c['htx_coin']}")
        if c.get("probe"):
            flags.append(f"проба {c['probe']:g}$")
        km = ctx.spreader.known_markets(coin) if getattr(ctx, "spreader", None) else None
        if km:
            flags.append(f"спот-рынков: {km[0]}{' (только HTX и Gate)' if km[0] <= 2 else ''} ({_ago(km[1])} назад)")
        if c.get("auto"):
            flags.append("🤖 автоарбитраж рынка")
        if c.get("temp_until"):
            flags.append(f"⚡ отработать сейчас — уберётся через {max(0, int((c['temp_until'] - time.time()) // 60))} мин. "
                         f"без сделки")
        if coin_paused(coin):
            flags.append("🛑 остановлена (/arb_resume)" if coin_stopped(coin) else f"⏸ пауза ещё {int((arb['paused'][coin] - time.time()) // 60) + 1} мин.")
        if coin in deals:
            flags.append("🔄 покупает" if deals[coin].get("buying") else "🔄 доводит сделку")
        try:
            key = _addr_key(wallet_address(net))
            if coin.upper() in arb.get("addr_bad", {}).get(key, []) or \
                    (c.get("htx_coin") or "").upper() in arb.get("addr_bad", {}).get(key, []):
                flags.append("⛔ HTX отклонил адрес")
        except Exception:
            pass
        lines.append(f"• <b>{coin}</b> — от {c['pct']:g}% · {NET_TITLES.get(net, net)}"
                     + (f" · {', '.join(flags)}" if flags else ""))
        lines.append(f"   <code>/arb_add {coin} {c['pct']:g} {net}{' ' + format(c['probe'], 'g') if c.get('probe') else ''}</code>")
    lines.append("\nИзменить — отправь строку с новым процентом · убрать: /arb_del МОНЕТА · спред сейчас: /arb")
    for chunk in _chunks(lines):
        await message.answer(chunk, parse_mode="HTML")


@router.message(Command("arb_help"))
async def cmd_help(message: types.Message):
    if not await _guard(message):
        return
    import help_text  # здесь, а не наверху: help_text и сканер импортируют этот модуль
    await message.answer(help_text.section("coins", nets_list_text()), parse_mode="HTML",
                         reply_markup=help_text.keyboard("coins"))


@router.message(Command("arb_add"))
async def cmd_add(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    args = (command.args or "").split()
    try:
        coin = re.sub(r"[^A-Z0-9]", "", args[0].upper())
        if coin.endswith("USDT"):
            coin = coin[:-4]
        pct = abs(float(args[1].replace(",", ".")))
        rest = args[2:]
        # Сеть можно не писать, если монета — родная монета сети и называется так
        # же (ATOM → atom, SUI → sui, MON → monad, MAPO → mapo…): /arb_add ATOM 2
        net = parse_net(rest[0]) if rest else None
        if net:
            rest = rest[1:]
        elif rest and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{1,20}", rest[0]) and "=" not in rest[0]:
            # Незнакомая сеть (можно в несколько слов: «Arbitrum One») — ищем её сами
            # и сверяем с контрактом монеты на Gate.
            words = []
            while rest and re.fullmatch(r"[A-Za-z][A-Za-z0-9_\-]*", rest[0]) and "=" not in rest[0]:
                words.append(rest.pop(0))
            query = " ".join(words)
            try:
                net, chain, _ = await discover_network(query, coin)
            except ExchangeError as e:
                await message.answer(f"❌ Сеть «{query}»: {e}")
                return
            await message.answer(f"🔎 Добавил сеть <b>{net}</b>: {chain.get('name')} (chain id {chain.get('chainId')}), "
                                 f"ноду нашёл и проверил сам.", parse_mode="HTML")
        else:
            net = net_for_coin(coin)
            if not net:
                # Может, это родная монета ещё не добавленной сети (MAPO, AVAX…).
                try:
                    net, chain, _ = await discover_network(coin, coin)
                    await message.answer(f"🔎 Добавил сеть <b>{net}</b>: {chain.get('name')} "
                                         f"(chain id {chain.get('chainId')}), ноду нашёл и проверил сам.",
                                         parse_mode="HTML")
                except ExchangeError:
                    await message.answer(
                        f"❌ Для <b>{coin}</b> укажи сеть: /arb_add {coin} {pct:g} bsc\n"
                        f"Сети: {nets_list_text()} — или любое название EVM-сети, бот найдёт её сам.",
                        parse_mode="HTML")
                    return
        if not coin or pct <= 0:
            raise ValueError
        cfg = {"pct": pct, "net": net, "probe": 0, "htx_chain": None, "gate_net": None}
        for a in rest:
            if a.lower().startswith("htxcoin="):
                cfg["htx_coin"] = re.sub(r"[^A-Z0-9]", "", a[8:].upper()) or None
                cfg["htx_coin_manual"] = bool(cfg["htx_coin"])
            elif a.lower().startswith("htx="):
                cfg["htx_chain"] = a[4:]
            elif a.lower().startswith("gate="):
                cfg["gate_net"] = a[5:].upper()
            else:
                cfg["probe"] = abs(float(a.replace(",", ".")))
    except Exception:
        await message.answer("❌ Пример: /arb_add PEPE 3 bsc  ·  /arb_add PEPE 3 bsc 150  ·  /arb_add ATOM 2\n"
                             f"Сети: {nets_list_text()}", parse_mode="HTML")
        return
    _unstop(coin)
    await message.answer(await add_coin(coin, cfg), parse_mode="HTML")


@by_coin
async def add_coin(coin, cfg):
    """Добавляет монету в автоарбитраж (или обновляет её настройки) и возвращает
    отчёт: пара на HTX, сети, контракт, адресная книга. Общая для /arb_add и
    кнопки «В автоарбитраж» под сигналом сканера."""
    net, pct = cfg["net"], cfg["pct"]
    arb.setdefault("stats_coins", {})[coin] = time.time()
    text = f"✅ <b>{coin}</b>: от {pct:g}% · {NET_TITLES[net]} · " + \
           (f"проба {cfg['probe']:g}$ → весь баланс" if cfg["probe"] else "сразу весь баланс")
    # Тикер пишется как на Gate (там продаём). Нет пары на Gate — не добавляем.
    try:
        await gate_symbol(gsym(coin))
    except CoinNotOnGate:
        return (f"❌ <b>{coin}</b> не добавлена: пары {coin}/USDT нет на Gate.\n"
                f"Пиши тикер как на Gate — если на HTX он другой, бот найдёт его сам.")
    except Exception as e:
        return f"❌ <b>{coin}</b> не добавлена: Gate не ответил ({html.escape(_err(e))}). Попробуй ещё раз."
    arb["coins"][coin] = cfg
    # Повторный /arb_add — «попробуй снова»: забываем прошлый отказ HTX по адресу.
    for bad in arb.get("addr_bad", {}).values():
        for c in (coin, (cfg.get("htx_coin") or coin)):
            if c.upper() in bad:
                bad.remove(c.upper())
    await save()
    try:
        res = await resolve_coin(coin, cfg)
        await save()  # сопоставление сетей/тикера, найденное при проверке
        if res["htx_ticker_auto"]:
            if res["htx_ticker"] != coin:
                text += f"\n🔎 На HTX эта монета — <b>{res['htx_ticker']}</b> (нашёл сам: {res['htx_ticker_auto']})"
        text += f"\nПара на HTX: <code>{res['htx_pair']}</code> · на Gate: <code>{gsym(coin)}</code>"
        text += (f"\nHTX сеть: <code>{res['htx_chain']}</code> (вывод {'открыт' if res['htx_withdraw_ok'] else 'ЗАКРЫТ'} по API)"
                 f"\nGate сеть: <code>{res['gate_net']['chain']}</code>"
                 f"\n{contract_line(coin, cfg, res)}")
        try:
            addr = wallet_address(net)
            saved, how = await htx_address_status(res["htx_ticker"], res["htx_chain"], addr)
            if saved is True:
                text += f"\n✅ Адрес бота для вывода с HTX подтверждён: {how}"
            elif saved is False:
                text += "\n⛔ " + address_book_hint(res["htx_ticker"], res["htx_chain"], addr) + \
                        f" ({how}). Пока так, бот по этой монете не покупает."
            else:
                text += f"\n❔ Адрес для вывода с HTX {how}"
        except Exception as e:
            text += f"\n❔ Адрес бота: {e}"
    except Exception as e:
        text += f"\n⚠️ Проверка сетей: {html.escape(str(e))}"
    return text


FORCE_SEC = 10 * 60  # «⚡ Всё равно отработать»: столько минут ждём сделку с пониженным процентом
AUTO_TTL = 30 * 60  # монета из автоарбитража убирается, если сигналов по ней нет столько времени


def _venue_movable(coin, venue):
    """Монета в списке временно (сигнал или ⚡) и продаётся на другой бирже, но сделки, остатка и заявки по ней нет —
    можно перевести на биржу нового сигнала."""
    cfg = arb["coins"].get(coin)
    return bool(cfg and (cfg.get("auto") or cfg.get("temp_until")) and (cfg.get("sell_ex") or "gate") != venue and coin not in deals
                and coin not in arb.get("carry", {}) and coin not in _amb_orders())


def _venue_forget(coin):
    """Биржа продажи монеты сменилась — прежние стаканы, свечи и проверки не годятся."""
    for memo in (_books, _spike, _spike_day, _spike_week, _amb_elig, _opp_since, _live_bid):
        memo.pop(coin, None)


async def auto_offer(coin, net, route_contract, halal_v, spread, net_spread, gate_bid, htx_ask, trade_fees, venue="gate"):
    """Сигнал сканера HTX → Gate (или → Bybit / BingX: venue) → брать ли монету в автоарбитраж всего рынка."""
    args = (coin, net, route_contract, halal_v, spread, net_spread, gate_bid, htx_ask, trade_fees, venue)
    if venue == "gate":
        return await _auto_offer(*args)  # монете может быть вручную задан Bybit — биржу выберет venue_of
    with in_venue(venue):
        return venue_text(await _auto_offer(*args))


async def _auto_offer(coin, net, route_contract, halal_v, spread, net_spread, gate_bid, htx_ask, trade_fees, venue):
    """Возвращает строку для сигнала («🤖 …») или "" — если монета уже в списке вручную."""
    head = "🤖 Автоарбитраж: "
    if coin in hold_coins():
        return head + "эту монету покупаю отдельно и не вывожу (/arb_hold)"
    cfg0 = arb["coins"].get(coin)
    if cfg0 is not None and not (cfg0.get("auto") and _venue_movable(coin, venue)):
        now_on = "\u2060" + venue_title(venue_of(coin))
        if not cfg0.get("auto"):  # добавлена вручную — покупаем по её проценту
            if venue == "gate":
                if cfg0.get("sell_ex_until") and coin not in deals:
                    venue_for_a_while(coin, "gate", 0)  # спред снова на Gate
                return ""
            if coin in deals:
                return head + "по монете уже идёт сделка"
            if coin_stopped(coin):
                return head + f"не беру — {STOP_WHY} (/arb_resume {coin})"
            if (arb.get("sell_ex") or {}).get(coin) not in (None, venue):
                return head + f"не беру — ты сам задал этой монете продажу на {now_on} (/arb_sell {coin} auto — пусть решает бот)"
            if not venue_key(venue) or route_contract == "mismatch":
                return head + "не беру — нет ключа биржи или контракты разные"
            venue_for_a_while(coin, venue, FORCE_SEC)
            return head + f"монета из твоего списка — {FORCE_SEC // 60} мин. покупаю её с продажей на {venue_title(venue)}, от её {cfg0['pct']:g}%"
        if (cfg0.get("sell_ex") or "gate") != venue:
            return head + f"монета уже в работе с продажей на {now_on}"
        cfg0["auto_until"] = time.time() + AUTO_TTL
        return head + "монета уже в работе"
    if not venue_key(venue):
        return head + "не беру — ключ Gate не задан (/arb_key)"
    if coin_stopped(coin):
        return head + f"не беру — {STOP_WHY} (/arb_resume {coin})"
    if not arb["enabled"]:
        return head + "не беру — автоарбитраж выключен (/arb on)"
    if not net:
        return head + "не беру — сеть монеты бот не поддерживает"
    if route_contract == "mismatch":
        return head + "не беру — контракты на HTX и Gate разные"
    if not halal_v or halal_v.get("status") != "halal":
        why = (halal_v or {}).get("note") or ("харам" if (halal_v or {}).get("status") == "haram"
                                             else "халяль-проверка выключена или не настроена (/halal)")
        return head + "не беру — не подтверждено халяль (%s)" % html.escape(why)
    need = D(str(arb.get("auto_net_pct", 3)))
    if net_spread is None or D(str(net_spread)) < need:
        return head + "не беру — чистый спред %s ниже порога %s%% (/arb_auto)" % (
            "неизвестен или только на сумме меньше 10$," if net_spread is None else "не больше %.2f%%, это" % net_spread, fmt(need))
    sp = await ctx.spreader.check(coin, ref=float(htx_ask)) if getattr(ctx, "spreader", None) else {"status": "unknown",
                                                                               "note": "юзербот не настроен"}
    if sp["status"] != "ok":
        return head + "не беру — цены по рынку не получил (%s)" % html.escape(sp.get("note") or "")
    ok, why = spreader.verdict(sp, float(gate_bid), float(spread), arb.get("auto_markets") or None,
                               float(arb.get("auto_median_share", 50)))
    if not ok:
        return head + "не беру — рынок: %s" % html.escape(why)
    cfg = {"pct": float(need) + float(trade_fees), "net": net, "probe": 0, "htx_chain": None, "gate_net": None,
           "auto": True, "auto_until": time.time() + AUTO_TTL}
    if venue != "gate":
        cfg["sell_ex"] = venue
    try:
        await gate_symbol(gsym(coin))
        res = await resolve_coin(coin, cfg)
    except Exception as e:
        return head + "не беру — %s" % html.escape(_err(e)[:150])
    if res["contract_status"] not in ("ok", "native"):
        return head + "не беру — контракт на HTX и Gate не совпал автоматически"
    if not res["htx_withdraw_ok"] or not res["gate_deposit_ok"]:
        return head + "не беру — вывод HTX или депозит Gate в сети %s закрыт" % NET_TITLES[net]
    if coin in arb["coins"] and not _venue_movable(coin, venue):
        return head + "монета уже в работе"  # пока проверяли, по ней началась сделка или встала заявка
    _venue_forget(coin)
    arb["coins"][coin] = cfg
    arb.setdefault("stats_coins", {})[coin] = time.time()
    await save()
    return (head + "<b>взял в работу</b> — %s, покупаю при чистом спреде ≥ %s%%%s.\nРынок: %s" % (
        NET_TITLES[net], fmt(need), "" if not arb["dry_run"] else " (🧪 тестовый режим)", html.escape(why)))


def coin_expired(cfg, now=None):
    """У монеты автоарбитража рынка / «⚡ Отработать» вышло время."""
    until = cfg.get("auto_until", 0) if cfg.get("auto") else cfg.get("temp_until")
    return bool(until) and (now or time.time()) > until


def auto_cleanup():
    """Убирает монеты автоарбитража рынка и «⚡ Отработать», у которых вышло время и нет сделки/остатка/заявки."""
    now, gone = time.time(), []
    for coin, cfg in list(arb["coins"].items()):
        if coin_expired(cfg, now) and coin not in deals and coin not in arb.get("carry", {}) \
                and coin not in _amb_orders():  # заявку сначала снимет ambush_pass и учтёт её исполнения
            arb["coins"].pop(coin, None)
            gone.append(coin)
    return gone


def _buy_ref(opp):
    """Цена покупки на HTX для выбора монеты в Spreader: лучший продавец, иначе Gate минус спред."""
    if opp.get("asks"):
        return float(opp["asks"][0][0])
    return float(opp["gate_bid"]) / (1 + float(opp.get("spread") or 0) / 100)


_market_ref = {}  # монета → (когда, цена рынка: медиана Spreader или медиана цен по биржам)


def _remember_market(coin, sp):
    try:
        if sp.get("median"):
            _market_ref[coin] = (time.time(), D(str(sp["median"])))
            return
        px = sorted(r["price"] for r in sp.get("rows") or []
                    if r.get("ex") not in ("gate", "htx") and r.get("quote") in spreader.USD_QUOTES and r.get("price"))
        if px:
            _market_ref[coin] = (time.time(), D(str(px[len(px) // 2])))
    except Exception:
        pass


async def median_check(coin, opp):
    """Сверка с медианой цены по рынку (@SpreaderApp): медиана не ниже Gate больше доли спреда. (ok, почему нет)."""
    if not getattr(ctx, "spreader", None) or not ctx.spreader.ub.ready:
        return False, "юзербот не подключён — медиану рынка не проверить"
    sp = await ctx.spreader.check(coin, ref=_buy_ref(opp))  # цена покупки на HTX, не проверяемая Gate
    if sp["status"] != "ok":
        return False, "цены по рынку не получил (%s)" % sp.get("note")
    _remember_market(coin, sp)
    return spreader.verdict(sp, float(opp["gate_bid"]), float(opp["spread"]), None,
                            float(arb.get("auto_median_share", 50)))


async def auto_recheck(coin, cfg, opp, market=True):
    """Перед покупкой монеты из автоарбитража: всё ещё халяль и рынок подтверждает цену. (ok, почему нет).
    market=False — только халяль (окно ⚡)."""
    hv = ctx.halal.cached(coin) if getattr(ctx, "halal", None) else None
    if not hv or hv.get("status") != "halal":
        return False, "нет свежего вердикта «халяль»"
    if not market:
        return True, ""
    if not getattr(ctx, "spreader", None):
        return False, "юзербот не настроен — цены по рынку не проверить"
    sp = await ctx.spreader.check(coin, ref=_buy_ref(opp))  # цена покупки на HTX, не проверяемая Gate
    if sp["status"] != "ok":
        return False, "цены по рынку не получил (%s)" % sp.get("note")
    _remember_market(coin, sp)
    ok, why = spreader.verdict(sp, float(opp["gate_bid"]), float(opp["spread"]), arb.get("auto_markets") or None,
                               float(arb.get("auto_median_share", 50)))
    return ok, ("" if ok else "рынок: " + why)


def net_from_names(*names):
    """Код сети бота по названиям сети на биржах ('ERC20', 'BEP20(BSC)', 'SUI'…) или None."""
    for net in NET_TITLES:
        if matches_net(net, *names):
            return net
    return None


# Кнопка под сигналом сканера: монета и сеть уже известны, процент (и пробу)
# пишешь сам — ответом на сообщение бота. {chat_id: {"coin", "net", "ts"}}
pending_add = {}


@router.callback_query(F.data.startswith("arbmanual:"))
async def cb_manual_sell(callback: types.CallbackQuery):
    """Кнопка под «отправил на Gate»: бот не продаёт эти монеты, продаёшь сам."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    did = callback.data.split(":", 1)[1]
    d = next((x for x in deals.values() if x["id"] == did), None)
    if not d:
        await callback.answer("Сделка уже закончена")
        return
    d["manual_request"] = True  # обработает цикл сделки: снимет лимитку и перестанет продавать
    await callback.answer("Ок, продажу на Gate останавливаю")
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass


@router.callback_query(F.data.startswith("arbadd:"))
async def cb_add(callback: types.CallbackQuery):
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        coin, net = callback.data.split(":")[1:3]
        if net not in NET_TITLES:
            raise ValueError
    except Exception:
        await callback.answer("Не разобрал кнопку")
        return
    chat_id = callback.message.chat.id
    ctx.chat_set(chat_id)
    ctx.clear_ask(chat_id)
    pending_add[chat_id] = {"coin": coin, "net": net, "ts": time.time()}
    await callback.answer()
    await ctx.bot.send_message(
        chat_id,
        f"➕ <b>{coin}</b> в автоарбитраж, сеть {NET_TITLES[net]}.\n"
        f"Напиши процент арбитража (и пробу в $, если нужна): <code>2.5</code> или <code>2.5 20</code>\n"
        f"<i>= /arb_add {coin} &lt;процент&gt; {net}</i>",
        parse_mode="HTML",
        reply_markup=types.ForceReply(input_field_placeholder=f"{coin}: процент, например 2.5"))


def coin_pct(cfg, coin=None):
    """Процент монеты; в окно «⚡ Всё равно отработать» — пониженный (до первой сделки). С coin — ещё и с учётом
    рывка цены на Gate (spike_need, по последним известным свечам)."""
    if (cfg.get("force_until") or 0) > time.time() and cfg.get("force_pct"):
        return D(str(cfg["force_pct"]))
    pct = D(str(cfg["pct"]))
    return max(pct, spike_need(coin, cfg)) if coin else pct


def _force_kb(coin, net_now, ratio=None):
    """Кнопка «⚡ Всё равно отработать»: одна сделка при чистом спреде, который есть сейчас. ratio — цена рынка
    (MEXC / медиана) к Gate: процент с кнопки считается от неё, а не от задранной Gate."""
    net = D(net_now).quantize(D("0.01"), rounding=ROUND_DOWN)
    if net <= 0:
        return None
    data = f"arbforce:{coin}:{net}" + (f":{D(ratio).quantize(D('0.00001'), rounding=ROUND_DOWN)}"
                                        if ratio is not None and D(ratio) < 1 else "")
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text=f"⚡ Всё равно отработать (от {fmt(net)}% с учётом комиссии)", callback_data=data[:64])]])


@router.callback_query(F.data.startswith("arbforce:"))
async def cb_force(callback: types.CallbackQuery):
    """«⚡ Всё равно отработать»: одна сделка (в ближайшие 10 мин.) при меньшем проценте — том чистом
    спреде, что был в отказе. Комиссия вывода учитывается как обычно, остальные проверки тоже."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        parts = callback.data.split(":")
        coin, pct = parts[1], float(parts[2])
        ratio = float(parts[3]) if len(parts) > 3 else None
        if pct <= 0 or (ratio is not None and not 0.5 < ratio <= 1):
            raise ValueError
    except ValueError:
        await callback.answer("Не разобрал кнопку")
        return
    cfg = arb["coins"].get(coin)
    if not cfg:
        await callback.answer(f"{coin} уже нет в списке автоарбитража", show_alert=True)
        return
    _unstop(coin)
    cfg["force_until"], cfg["force_pct"] = time.time() + FORCE_SEC, pct
    if ratio is not None:
        cfg["force_ratio"] = ratio
    else:
        cfg.pop("force_ratio", None)
    await save()
    await _alert(callback, f"⚡ {coin}: {FORCE_SEC // 60} мин. покупаю от {pct:g}% после комиссии вывода (вместо "
                           f"{cfg['pct']:g}%): продавцы есть — выкупаю, нет — ставлю заявку первым в покупателях. "
                           f"Сверки с рынком больше не делаю." + _html_to_text(await spike_warn(coin)))


async def _alert(callback, text):
    """Всплывающее окно у кнопки: Telegram берёт не больше 200 символов (длиннее — MESSAGE_TOO_LONG,
    и человек вообще ничего не видит). Длинное — обрезаем, а целиком шлём сообщением в чат."""
    if len(text) <= 200:
        await callback.answer(text, show_alert=True)
        return
    await callback.answer(text[:197] + "…", show_alert=True)
    try:
        await callback.message.answer(html.escape(text))
    except Exception:
        pass


@router.callback_query(F.data.startswith("arbgo:"))
async def cb_go(callback: types.CallbackQuery):
    """Кнопка «⚡ Отработать сейчас» под сигналом: монета сразу в работу на AUTO_TTL с процентом
    из кнопки (порог сигнала + торговые комиссии). Проверки перед покупкой — как у всех монет."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        coin, net, pct = callback.data.split(":")[1:4]
        pct = float(pct)
        if net not in NET_TITLES or not 0 < pct <= 100:
            raise ValueError
    except Exception:
        await callback.answer("Не разобрал кнопку")
        return
    chat_id = callback.message.chat.id
    ctx.chat_set(chat_id)
    venue = _go_venue(callback.data)
    no = _go_other_venue(coin, venue, FORCE_SEC)
    if no:
        await _alert(callback, no)
        return
    _unstop(coin)
    if coin in deals:
        text = _reopen_text(coin, deals[coin], pct, FORCE_SEC, venue)
        await save()
        await _alert(callback, _html_to_text(text + await spike_warn(coin)))
        return
    cfg0 = arb["coins"].get(coin)
    if cfg0 is not None:
        if cfg0.get("temp_until"):
            cfg0["temp_until"] = time.time() + AUTO_TTL
        # Монета уже в списке: раньше кнопка только говорила «бот и так её торгует» — и ничего не делала,
        # хотя её процент выше спреда сигнала (WAVES: 3.5% в списке, сигнал 1.4%). Теперь — как «⚡ Всё равно
        # отработать»: одна сделка в ближайшие FORCE_SEC с процентом кнопки; свой процент монеты не меняется.
        if cfg0.get("auto"):
            cfg0["auto_until"] = max(cfg0.get("auto_until", 0), time.time() + FORCE_SEC)
        if pct < float(cfg0.get("pct") or 0):
            cfg0["force_until"], cfg0["force_pct"] = time.time() + FORCE_SEC, pct
            cfg0.pop("force_ratio", None)
            await save()
            msg = (f"⚡ {coin}: {FORCE_SEC // 60} мин. покупаю от {pct:g}% (вместо её {cfg0['pct']:g}%): "
                   f"продавцы есть — выкупаю, нет — ставлю заявку первым в покупателях. Сверки с рынком не делаю.")
        else:
            cfg0["spike_ok_until"] = time.time() + FORCE_SEC
            await save()
            msg = (f"⚡ {coin}: её процент в списке ({cfg0['pct']:g}%) и так не выше {pct:g}% — "
                   f"покупаю, как только спред до него дойдёт.")
        if not arb["enabled"]:
            msg += " ⚠️ Автоарбитраж выключен — /arb on"
        elif arb["dry_run"]:
            msg += " 🧪 Тестовый режим (/arb on)."
        await _alert(callback, msg + _html_to_text(await spike_warn(coin)))
        return
    await callback.answer("⚡ Беру в работу")
    cfg = {"pct": pct, "net": net, "probe": 0, "htx_chain": None, "gate_net": None,
           "temp_until": time.time() + AUTO_TTL, "spike_ok_until": time.time() + AUTO_TTL}
    text = await _go_add(coin, cfg, venue)
    if coin in arb["coins"]:
        text += (f"\n⚡ Отрабатываю сейчас: покупаю, пока спред ≥ {pct:g}% (чистыми ≈ порог сигнала). "
                 f"Если за {AUTO_TTL // 60} мин. сделки не будет — монета уберётся из списка сама.")
        text += await spike_warn(coin)
        if not arb["enabled"]:
            text += "\n⚠️ Автоарбитраж выключен — включи /arb on, иначе покупки не будет"
        elif arb["dry_run"]:
            text += "\n🧪 Тестовый режим — бот только напишет, что купил бы (/arb on — реальные сделки)"
    await ctx.bot.send_message(chat_id, text, parse_mode="HTML")


def _go_venue(data):
    """Кнопки ⚡ HTX: «arbgo:МОНЕТА:СЕТЬ:ПРОЦЕНТ» — продажа на Gate, с «:bx» в конце — на BingX, с «:by» — на Bybit."""
    return {"bx": "bingx", "by": "bybit"}.get(data.rsplit(":", 1)[-1], "gate")


def _go_other_venue(coin, venue, secs):
    """⚡ под сигналом с другой биржей продажи, чем у монеты в списке: на время ⚡ переводим монету на биржу сигнала.
    Сделка по ней уже идёт — докупим в неё (_reopen_text). '' — можно продолжать, иначе почему нельзя."""
    if not venue_key(venue):
        return f"⚡ {coin}: ключ {venue_title(venue)} не задан — /arb_key {venue}"
    if coin in deals or coin not in arb["coins"] or venue_of(coin) == venue \
            or (venue == "gate" and not arb["coins"][coin].get("sell_ex")):
        return ""
    if _venue_movable(coin, venue):
        arb["coins"].pop(coin)
        _venue_forget(coin)
    else:
        venue_for_a_while(coin, venue, secs)
    return ""


def reopen_buying(d, pct, secs):
    """«⚡» по монете, сделка по которой уже идёт (монеты едут на Gate / продаются): докупаем в неё же secs сек.
    с процентом pct. Новые монеты — отдельная партия вывода, продаются вместе с остальными по средней цене;
    цель продажи (cfg["pct"]) не меняется. Продаёшь сам — не докупаем (None)."""
    if d.get("sell_manual") or d.get("manual_sold") or d.get("closing"):
        return None
    if not d["buying"] and not is_bx(d) and any(x is not d and x.get("buying") and not is_bx(x) for x in deals.values()):
        return False  # на HTX сейчас покупает другая сделка — весь USDT её; две покупки сразу делят одни деньги
    d["buy_pct"], d["buy_until"] = pct, time.time() + secs
    if not d["buying"]:
        d["buying"], d["idle_since"], d["probe_left"] = True, None, None
    return True


def _reopen_text(coin, d, pct, secs, want="gate"):
    r = reopen_buying(d, pct, secs)
    if r is None:
        return f"⚡ <b>{coin}</b>: по ней идёт сделка, где продаёшь сам — докупать в неё не буду."
    if r is False:
        busy = next((c for c, x in deals.items() if x is not d and x.get("buying") and not is_bx(x)), "?")
        return (f"⚡ <b>{coin}</b>: сейчас на HTX покупает сделка по <b>{busy}</b> — деньги её, докупать {coin} "
                f"одновременно не буду. Нажми ⚡ ещё раз, когда та покупка закончится.")
    there = "\u2060" + venue_title(d.get("venue"))
    return (f"⚡ <b>{coin}</b>: сделка по ней уже идёт — докупаю в неё {secs // 60} мин. от {pct:g}%: новые монеты "
            f"выведу отдельной партией и продам на {there} вместе с остальными."
            + (f" Покупаю, пока и на {there} выходит от {pct:g}%." if want != "gate" and want != (d.get("venue") or "gate") else ""))


CUSTOM_GO_SEC = 20 * 60  # «⚡ Свой %»: столько минут бот отрабатывает монету с процентом, который ты написал
pending_go = {}  # chat_id → {"coin", "net", "fees", "ts"}: ждём процент после кнопки «⚡ Свой %»


@router.callback_query(F.data.startswith("arbgox:"))
async def cb_go_custom(callback: types.CallbackQuery):
    """Кнопка «⚡ Свой %» под сигналом: спрашиваем процент (чистыми), отрабатываем CUSTOM_GO_SEC."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        coin, net, fees = callback.data.split(":")[1:4]
        fees = float(fees)
        if net not in NET_TITLES or not 0 <= fees < 10:
            raise ValueError
    except Exception:
        await callback.answer("Не разобрал кнопку")
        return
    ctx.clear_ask(callback.message.chat.id)
    pending_go[callback.message.chat.id] = {"coin": coin, "net": net, "fees": fees, "ts": time.time(),
                                              "venue": _go_venue(callback.data)}
    await callback.answer()
    await callback.message.answer(
        f"⚡ <b>{coin}</b>: от скольки % <b>чистыми</b> отрабатывать? Напиши число, например <code>0.8</code> — "
        f"действует {CUSTOM_GO_SEC // 60} мин. (торговые комиссии {fees:g}% бот добавит сам).", parse_mode="HTML",
        reply_markup=types.ForceReply(input_field_placeholder=f"{coin}: % чистыми, например 0.8"))


async def _go_add(coin, cfg, venue):
    """add_coin для ⚡: с продажей на бирже сигнала."""
    if venue == "gate":
        return await add_coin(coin, cfg)
    if not venue_key(venue):
        return f"⚡ <b>{coin}</b>: ключ {venue_title(venue)} не задан — /arb_key {venue}"
    cfg["sell_ex"] = venue
    with in_venue(venue):
        return venue_text(await add_coin(coin, cfg))


async def go_custom(chat_id, coin, net, pct, venue="gate"):
    """Отработать монету CUSTOM_GO_SEC с процентом pct (уже с торговыми комиссиями). Текст ответа."""
    until = time.time() + CUSTOM_GO_SEC
    no = _go_other_venue(coin, venue, CUSTOM_GO_SEC)
    if no:
        return no
    _unstop(coin)
    if coin in deals:
        text = _reopen_text(coin, deals[coin], pct, CUSTOM_GO_SEC, venue)
        await save()
        return text + await spike_warn(coin)
    cfg0 = arb["coins"].get(coin)
    if cfg0 is not None:
        if cfg0.get("temp_until"):
            cfg0["temp_until"] = max(cfg0["temp_until"], until)
        if cfg0.get("auto"):  # монету автоарбитража рынка чистка убирает по auto_until — продлеваем на окно «⚡»
            cfg0["auto_until"] = max(cfg0.get("auto_until", 0), until)
        cfg0["force_until"], cfg0["force_pct"] = until, pct
        cfg0.pop("force_ratio", None)
        await save()
        text = (f"⚡ <b>{coin}</b>: {CUSTOM_GO_SEC // 60} мин. покупаю от {pct:g}% (вместо её {cfg0['pct']:g}%): "
                f"продавцы есть — выкупаю, нет — ставлю заявку первым в покупателях. Сверки с рынком не делаю.")
    else:
        cfg = {"pct": pct, "net": net, "probe": 0, "htx_chain": None, "gate_net": None,
               "temp_until": until, "force_until": until, "force_pct": pct}
        text = await _go_add(coin, cfg, venue)
        if coin not in arb["coins"]:
            return text
        text += (f"\n⚡ Отрабатываю {CUSTOM_GO_SEC // 60} мин.: покупаю, пока спред ≥ {pct:g}%, сверки с рынком не делаю. "
                 f"Сделки не будет — монета уберётся из списка сама.")
    text += await spike_warn(coin)
    if not arb["enabled"]:
        text += "\n⚠️ Автоарбитраж выключен — /arb on"
    elif arb["dry_run"]:
        text += "\n🧪 Тестовый режим (/arb on — реальные сделки)"
    return text


def _bx_btn_venue(data):
    """Кнопки ⚡ BingX: «bxgo:МОНЕТА:ПРОЦЕНТ» — продажа на Gate, с «:by» в конце — на Bybit."""
    return "bybit" if data.endswith(":by") else "gate"


@router.callback_query(F.data.startswith("bxgo:"))
async def cb_bx_go(callback: types.CallbackQuery):
    """«⚡ Отработать через BingX» под сигналом BingX → Gate: покупка на BingX FORCE_SEC с процентом кнопки,
    вывод сразу на Gate, продажа на Gate."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        coin, pct = callback.data.split(":")[1:3]
        pct = float(pct)
        if not re.fullmatch(r"[A-Z0-9]{1,20}", coin) or not 0 < pct <= 100:
            raise ValueError
    except Exception:
        await callback.answer("Не разобрал кнопку")
        return
    ctx.chat_set(callback.message.chat.id)
    await callback.answer("⚡ Проверяю BingX")
    ok, text = await bx_start(coin, pct, FORCE_SEC, venue=_bx_btn_venue(callback.data))
    await ctx.bot.send_message(callback.message.chat.id, text + (await spike_warn(coin) if ok else ""), parse_mode="HTML")


@router.callback_query(F.data.startswith("bxgox:"))
async def cb_bx_go_custom(callback: types.CallbackQuery):
    """«⚡ Свой %» под сигналом BingX → Gate."""
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    try:
        coin, fees = callback.data.split(":")[1:3]
        fees = float(fees)
        if not re.fullmatch(r"[A-Z0-9]{1,20}", coin) or not 0 <= fees < 10:
            raise ValueError
    except Exception:
        await callback.answer("Не разобрал кнопку")
        return
    ctx.clear_ask(callback.message.chat.id)
    pending_go[callback.message.chat.id] = {"coin": coin, "net": None, "fees": fees, "ts": time.time(), "ex": "bingx",
                                              "venue": _bx_btn_venue(callback.data)}
    await callback.answer()
    await callback.message.answer(
        f"⚡ <b>{coin}</b> (BingX → {'Bybit' if _bx_btn_venue(callback.data) == 'bybit' else 'Gate'}): от скольки % <b>чистыми</b> отрабатывать? Напиши число, например "
        f"<code>0.8</code> — действует {CUSTOM_GO_SEC // 60} мин. (торговые комиссии {fees:g}% бот добавит сам).",
        parse_mode="HTML", reply_markup=types.ForceReply(input_field_placeholder=f"{coin}: % чистыми, например 0.8"))


@router.message(F.text.regexp(r"^\s*\d+(?:[.,]\d+)?%?(?:\s+\d+(?:[.,]\d+)?\$?)?\s*$"))
async def pending_add_reply(message: types.Message):
    """Ответ на кнопку «в автоарбитраж»: «2.5» или «2.5 20» (процент и проба); или на «⚡ Свой %»: «0.8»."""
    g, p = pending_go.get(message.chat.id), pending_add.get(message.chat.id)
    if g and time.time() - g["ts"] <= 600 and (not p or g["ts"] >= p["ts"]) and _is_admin(message.from_user.id):
        net_pct = float(message.text.replace(",", ".").replace("%", "").split()[0])
        if not 0 < net_pct <= 100:
            await message.answer("❌ Процент должен быть больше нуля")
            return
        pending_go.pop(message.chat.id, None)
        ctx.chat_set(message.chat.id)
        pct = round(net_pct + g["fees"], 4)
        if g.get("ex") == "bingx":
            ok, text = await bx_start(g["coin"], pct, CUSTOM_GO_SEC, venue=g.get("venue") or "gate")
            await message.answer(text + (await spike_warn(g["coin"]) if ok else ""), parse_mode="HTML")
            return
        await message.answer(await go_custom(message.chat.id, g["coin"], g["net"], pct, g.get("venue") or "gate"), parse_mode="HTML")
        return
    p = pending_add.get(message.chat.id)
    if not p or time.time() - p["ts"] > 600 or not _is_admin(message.from_user.id):
        return
    parts = message.text.replace(",", ".").replace("%", "").replace("$", "").split()
    pct = abs(float(parts[0]))
    probe = abs(float(parts[1])) if len(parts) > 1 else 0
    if pct <= 0:
        await message.answer("❌ Процент должен быть больше нуля")
        return
    pending_add.pop(message.chat.id, None)
    ctx.chat_set(message.chat.id)
    cfg = {"pct": pct, "net": p["net"], "probe": probe, "htx_chain": None, "gate_net": None}
    _unstop(p["coin"])
    await message.answer(await add_coin(p["coin"], cfg), parse_mode="HTML")


@router.message(Command("arb_htx"))
async def cmd_htx_check(message: types.Message, command: CommandObject):
    """Диагностика: что HTX реально отдаёт по монете (публично и через ключ)."""
    if not await _guard(message):
        return
    coin = re.sub(r"[^A-Z0-9]", "", (command.args or "").upper())
    if not coin:
        await message.answer("Пример: /arb_htx PEPE  (тикер как на HTX, например MONAD)")
        return
    c = coin.lower()
    out = [f"🔬 <b>HTX отдаёт по {coin}</b>"]

    def contract_keys(d):
        return {k: v for k, v in d.items() if v and ("contract" in k.lower() or k.lower() in ("ca", "address"))}

    try:
        data = await htx_req("GET", "/v2/reference/currencies", {"currency": c}, signed=False)
        item = next((x for x in data or [] if str(x.get("currency", "")).lower() == c), None)
        out.append("\n<b>1. Сети и статусы (публично):</b>")
        if not item:
            out.append("монета не найдена")
        for ch in (item or {}).get("chains", []):
            fee = htx_chain_fee(ch)
            out.append(
                f"• <code>{ch.get('chain')}</code> {ch.get('displayName') or ''} [{ch.get('baseChain') or ''}] "
                f"вывод: {ch.get('withdrawStatus')}, ввод: {ch.get('depositStatus')}, "
                f"комиссия: {ch.get('withdrawFeeType')} {fmt(fee) if fee else 'НЕТ ДАННЫХ'}, "
                f"мин. {ch.get('minWithdrawAmt') or '—'}"
                + (f", контракт: {contract_keys(ch)}" if contract_keys(ch) else ", контракта в ответе нет"))
    except Exception as e:
        out.append(f"1. ошибка: {e}")

    try:
        rows = await htx_req("GET", "/v1/settings/common/chains", {"currency": c}, signed=False)
        out.append("\n<b>2. Контракты (публично, /v1/settings/common/chains):</b>")
        if not rows:
            out.append("пусто")
        for row in rows or []:
            ca = row.get("ca") or row.get("contractAddress") or row.get("contract")
            out.append(f"• <code>{row.get('chain')}</code>: " + (f"контракт <code>{ca}</code>" if ca else "контракта нет"))
            # Все поля как есть — чтобы увидеть, отдаёт ли HTX тут статусы и комиссии.
            raw = ", ".join(f"{k}={v}" for k, v in row.items() if k not in ("currency", "chain", "ca"))
            if raw:
                out.append(f"   <code>{raw[:600].replace('<', '')}</code>")
    except Exception as e:
        out.append(f"\n2. ошибка: {e}")

    try:
        q = await htx_req("GET", "/v2/account/withdraw/quota", {"currency": c})
        out.append("\n<b>3. Лимиты вывода по твоему ключу:</b>")
        for ch in (q or {}).get("chains", []):
            out.append(f"• <code>{ch.get('chain')}</code>: макс. за раз {ch.get('maxWithdrawAmt')}, "
                       f"осталось на сегодня {ch.get('remainWithdrawQuotaPerDay')}")
        if not (q or {}).get("chains"):
            out.append("пусто")
    except Exception as e:
        out.append(f"\n3. ключ: {e}")

    try:
        addrs = await htx_req("GET", "/v2/account/withdraw/address", {"currency": c})
        out.append("\n<b>4. Адресная книга вывода:</b>")
        mine = set()
        for net in NET_TITLES:
            try:
                mine.add(wallet_address(net).lower())
            except Exception:
                pass
        for a in addrs or []:
            addr = str(a.get("address", ""))
            out.append(f"• <code>{a.get('chain')}</code> {addr} {'✅ кошелёк бота' if addr.lower() in mine else ''}")
            raw = ", ".join(f"{k}={v}" for k, v in a.items() if k not in ("address",))
            out.append(f"   <code>{raw[:300].replace('<', '')}</code>")
        if not addrs:
            out.append("у самой монеты адресов нет")
        try:
            evm = evm_account().address
            found, kind = await htx_find_saved(coin, None, evm)
            out.append(f"EVM-адрес бота в книге: " + (f"✅ найден ({kind}): <code>{found}</code>" if found else
                                                      "❌ через API не виден ни у монеты, ни как общий"))
            if not found:
                chains = await htx_chains(coin)
                ch = chains[0] if chains else {}
                ok, how = await htx_address_status(coin, ch.get("chain"), evm)
                out.append(("✅ " if ok else "❌ " if ok is False else "❔ ") + how)
        except Exception as e:
            out.append(f"EVM-адрес бота: проверить не удалось: {e}")
    except Exception as e:
        out.append(f"\n4. ключ: {e}")

    # Режем по строкам, а не посреди строки — иначе разорвётся HTML-тег.
    chunk = ""
    for line in out:
        if len(chunk) + len(line) > 3800:
            await message.answer(chunk, parse_mode="HTML")
            chunk = ""
        chunk += line + "\n"
    if chunk:
        await message.answer(chunk, parse_mode="HTML")


@router.message(Command("arb_confirm"))
async def cmd_confirm(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    coin = re.sub(r"[^A-Z0-9]", "", (command.args or "").upper())
    cfg = arb["coins"].get(coin)
    if not cfg:
        await message.answer("Пример: /arb_confirm PEPE (монета должна быть в /arb)")
        return
    try:
        res = await resolve_coin(coin, cfg)
    except Exception as e:
        await message.answer(f"❌ {e}", parse_mode="HTML")
        return
    if res["contract_status"] != "unknown":
        await message.answer(contract_line(coin, cfg, res) + "\nРучное подтверждение не нужно.", parse_mode="HTML")
        return
    # Запоминаем именно этот адрес: если Gate когда-нибудь сменит контракт,
    # подтверждение перестанет действовать само.
    cfg["confirmed_contract"] = res["token"]
    await save()
    await message.answer(f"✅ <b>{coin}</b>: контракт <code>{res['token']}</code> подтверждён.", parse_mode="HTML")


@router.message(Command("arb_auto"))
async def cmd_auto(message: types.Message, command: CommandObject):
    """/arb_auto — статус; on | off; /arb_auto 3 — мин. чистый спред, %."""
    if not await _guard(message):
        return
    a = (command.args or "").strip().lower().replace(",", ".").rstrip("%")
    if a in ("on", "вкл"):
        arb["auto_on"] = True
    elif a in ("off", "выкл"):
        arb["auto_on"] = False
    elif a:
        try:
            v = float(a)
            if v <= 0 or v > 100:
                raise ValueError
            arb["auto_net_pct"] = v
        except ValueError:
            await message.answer("Пример: /arb_auto on · /arb_auto off · /arb_auto 3 (мин. чистый спред, %)")
            return
    if a:
        await save()
    autos = sorted(c for c, cfg in arb["coins"].items() if cfg.get("auto"))
    mk = "медиана по всем спот-рынкам из @SpreaderApp"
    halal_ready = bool(getattr(ctx, "halal", None) and ctx.halal.ready)
    await message.answer(
        f"🤖 <b>Автоарбитраж всего рынка</b>: {'✅ ВКЛ' if arb.get('auto_on') else '⏸ ВЫКЛ'}\n"
        f"Мин. чистый спред (после торговых комиссий и вывода): <b>{fmt(D(str(arb.get('auto_net_pct', 3))))}%</b>\n"
        f"Сверка цены по биржам: {html.escape(mk)} — /arb_markets\n"
        f"Беру монету, только если: сигнал HTX→Gate, халяль подтверждён, контракт на HTX и Gate совпал, "
        f"сеть поддерживается, и медиана цены по рынку ниже Gate "
        f"не больше чем на {float(arb.get('auto_median_share', 50)):g}% от спреда (/arb_markets).\n"
        f"Юзербот (халяль + @SpreaderApp): {'✅ подключён' if halal_ready else '⚠️ не подключён — монеты брать не будет'}\n"
        f"Общий автоарбитраж: {'▶️ ВКЛ' if arb['enabled'] else '⏸ ВЫКЛ (/arb on)'} · "
        f"{'🧪 тест' if arb['dry_run'] else '💸 реальные сделки'}\n"
        f"Сигналы приходят от сканера, поэтому порог /sp тоже должен пропускать такой спред.\n"
        f"Сейчас в работе: {', '.join(autos) or 'нет'} (без сигналов {AUTO_TTL // 60} мин. — убираются сами)\n\n"
        f"/arb_auto on | off · /arb_auto 3 — порог чистого спреда",
        parse_mode="HTML")


@router.message(Command("arb_markets"))
async def cmd_markets(message: types.Message, command: CommandObject):
    """/arb_markets — правило сверки с медианой рынка; /arb_markets pct 50 — допуск в % от спреда."""
    if not await _guard(message):
        return
    a = (command.args or "").strip().lower()
    m = re.fullmatch(r"(?:pct\s+|%\s*|процент\s+)?(\d+(?:[.,]\d+)?)%?", a)
    if a and not m:
        await message.answer("Пример: /arb_markets pct 50 — медиана дешевле Gate не больше чем на 50% спреда")
        return
    if m:
        f = float(m.group(1).replace(",", "."))
        if f < 0 or f > 100:
            await message.answer("Допуск — от 0 до 100% спреда. Пример: /arb_markets pct 50")
            return
        arb["auto_median_share"] = f
        await save()
    ub_ok = bool(getattr(ctx, "spreader", None) and ctx.spreader.ub.is_configured())
    await message.answer(
        "📊 <b>Сверка с медианой рынка</b> — перед каждой покупкой, у всех монет"
        + ("" if ub_ok else " (⚠️ юзербот не настроен — сейчас сверка не делается)") + ".\n"
        "Медиана — цена монеты по всем её спот-рынкам из @SpreaderApp.\n"
        "Правило: медиана ниже Gate не больше чем на <b>"
        f"{float(arb.get('auto_median_share', 50)):g}% от спреда HTX→Gate</b> "
        "(при 50% и спреде 6% — не дешевле Gate больше чем на 3%). Иначе задрана одна Gate — не покупаю.\n"
        "Монета только на HTX и Gate — сравнивать не с чем, покупаю как обычно.\n"
        "Плюс сверка с MEXC: заданный процент монеты должен быть и до Gate, и до MEXC.\n\n"
        "/arb_markets pct 50 — допуск в % от спреда",
        parse_mode="HTML")


async def by_key_rights():
    """Что умеет ключ Bybit: строки для сообщения и список того, чего не хватает для сделок."""
    r = await by_req("/v5/user/query-api")
    perm = r.get("permissions") or {}
    need = {"спот-торговля (Spot trade)": "SpotTrade" in (perm.get("Spot") or []) and not int(r.get("readOnly") or 0),
            "перевод между счетами (Wallet → Account Transfer)": "AccountTransfer" in (perm.get("Wallet") or [])}
    can_wd = "Withdraw" in (perm.get("Wallet") or [])
    free, locked, fund = await by_accounts("USDT")
    lines = [f"Баланс Bybit: {fmt(free + locked + fund)} USDT."] + [f"{'✅' if ok else '❌'} {n}" for n, ok in need.items()]
    lines.append("✅ вывод (Wallet → Withdraw)" if can_wd else
                 "⚠️ нет права на вывод (Wallet → Withdraw) — продавать смогу, а USDT с Bybit выводить нет")
    if set(r.get("ips") or ["*"]) == {"*"}:
        lines.append("⚠️ у ключа нет привязки к IP — такой ключ Bybit отключит через 3 мес.; добавь IP сервера")
    return "\n".join(lines), [n for n, ok in need.items() if not ok]


async def _cmd_bybit_key(message, args):
    """/arb_key bybit КЛЮЧ СЕКРЕТ | check | off"""
    a = args[0].lower() if len(args) == 1 else ""
    if a == "off":
        exchanges.set_bybit_key(None, None)
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:bybit_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ Bybit удалён — новые сделки продают на Gate.")
        return
    if a == "check" and exchanges.BYBIT["key"]:
        try:
            text = (await by_key_rights())[0]
        except Exception as e:
            text = f"❌ {html.escape(_err(e)[:250])}"
        await message.answer("🔎 Ключ Bybit:\n" + text, parse_mode="HTML")
        return
    if len(args) != 2:
        await message.answer("🔑 Bybit: " + (f"<code>{_mask(exchanges.BYBIT['key'])}</code>" if exchanges.BYBIT["key"]
                                             else "не задан")
                             + "\nЗадать: <code>/arb_key bybit КЛЮЧ СЕКРЕТ</code> · проверить: <code>/arb_key bybit check</code>"
                             "\nПрава: спот-торговля, перевод между счетами и вывод (чтобы сам забирал USDT, /arb_money).", parse_mode="HTML")
        return
    try:
        await message.delete()
        gone = "сообщение с ключом удалил"
    except Exception:
        gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
    old = dict(exchanges.BYBIT)
    exchanges.set_bybit_key(args[0], args[1])
    try:
        text, lack = await by_key_rights()
    except Exception as e:
        exchanges.set_bybit_key(old["key"], old["secret"])
        await message.answer(f"❌ Bybit этот ключ не принял: <code>{html.escape(_err(e)[:250])}</code>\nНе сохранил ({gone}).",
                             parse_mode="HTML")
        return
    if ctx.redis:
        try:
            await ctx.redis("SET", "arb:bybit_key", json.dumps({"key": args[0], "secret": args[1]}))
        except Exception:
            text += "\n⚠️ не сохранился — после перезапуска задай снова"
    if not lack:
        arb.setdefault("sell_ex", {}).setdefault("WAVES", "bybit")
        await save()
        text += "\n🌊 WAVES теперь продаю на Bybit (первая сделка — проверочная). Другие монеты: /arb_sell МОНЕТА bybit"
    else:
        text += "\nДобавь ключу эти права — без них продавать на Bybit не буду."
    await message.answer(f"Ключ Bybit <code>{_mask(args[0])}</code> сохранён; {gone}.\n{text}", parse_mode="HTML")


@router.message(Command("arb_sell"))
async def cmd_arb_sell(message: types.Message, command: CommandObject):
    """/arb_sell — где продаются монеты; /arb_sell WAVES bybit | bingx | gate | auto"""
    if not await _guard(message):
        return
    args = (command.args or "").split()
    venues = arb.setdefault("sell_ex", {})
    if len(args) != 2 or args[1].lower() not in ("bybit", "bingx", "gate", "auto"):
        lines = [f"• <b>{c}</b> — {venue_title(v)}" + ("" if by_ready(c, v) else " (первая сделка — проверочная)") for c, v in venues.items()
                 if v in ("bybit", "bingx")]
        await message.answer("💱 Где продавать монеты (остальные — на Gate):\n" + ("\n".join(lines) or "• все на Gate")
                             + ("" if exchanges.BYBIT["key"] else "\n⚠️ Ключ Bybit не задан — всё продаётся на Gate (/arb_key bybit)")
                             + "\n\n<code>/arb_sell WAVES bybit</code> · <code>/arb_sell WAVES bingx</code> · <code>/arb_sell WAVES gate</code>", parse_mode="HTML")
        return
    coin, where = re.sub(r"[^A-Z0-9]", "", args[0].upper()), args[1].lower()
    note, was = "", venue_of(coin)
    if where != "bingx":
        (arb["coins"].get(coin) or {}).pop("sell_ex", None)  # выбор вручную важнее биржи из сигнала
    if where == "auto":
        venues.pop(coin, None)
        if was != venue_of(coin):
            _venue_forget(coin)
        await save()
        await message.answer(f"✅ <b>{coin}</b>: перед отправкой сам сравню {', '.join(['Gate'] + [venue_title(v) for v in AUTO_VENUES if venue_key(v)])} — где быстрее зачислят и лучше курс.", parse_mode="HTML")
        return
    if where in ("bybit", "bingx"):
        there = venue_title(where)
        if not venue_key(where):
            await message.answer(f"Сначала ключ: /arb_key {where} КЛЮЧ СЕКРЕТ (права: спот-торговля, перевод между счетами, вывод)")
            return
        try:
            cfg = arb["coins"].get(coin)
            with in_venue(where):
                await gate_symbol(gsym(coin))
                nets = await gate_networks(coin)
                if where == "bingx":
                    await gate_free(coin)  # видит ли ключ счета спота и Fund
            hit = [n for n in nets if not cfg or matches_net(cfg["net"], *gate_net_names(n))]
            if not hit:
                raise ExchangeError(f"на {there} у {coin} нет сети {NET_TITLES[cfg['net']]}" if cfg else f"монеты {coin} нет на {there}")
            if not any(n["deposit_ok"] for n in hit):
                note = f"\n⚠️ Депозит на {there} сейчас закрыт — пока не откроют, покупать не буду."
        except Exception as e:
            await message.answer(f"❌ {html.escape(_err(e)[:250])}")
            return
        venues[coin] = where
        if cfg:
            cfg.pop("sell_ex", None)
        note += "" if by_ready(coin, where) else f"\n🧪 Первая сделка — не больше {BY_TEST_USD}$: проверю зачисление на {there}."
    else:
        venues[coin] = "gate"
    _amb_elig.clear()
    _venue_forget(coin)
    await save()
    await message.answer(f"✅ <b>{coin}</b>: новые сделки продаю на {venue_title(where)}."
                         + (" Идущая сделка закончится там, где началась." if coin in deals else "") + note, parse_mode="HTML")


@router.message(Command("arb_pct"))
async def cmd_pct(message: types.Message, command: CommandObject):
    """/arb_pct PEPE 3 · /arb_pct PEPE DKA 3 · /arb_pct all 3 — новый % арбитража у монет из списка."""
    if not await _guard(message):
        return
    args = (command.args or "").replace(",", ".").replace("%", "").split()
    try:
        pct = float(args[-1])
        names = args[:-1]
        if pct <= 0 or pct > 100 or not names:
            raise ValueError
    except (ValueError, IndexError):
        await message.answer("Пример: /arb_pct PEPE 3 · /arb_pct PEPE DKA 3 · /arb_pct all 3 (все монеты, "
                             "кроме взятых автоарбитражем рынка — у них порог /arb_auto)")
        return
    if len(names) == 1 and names[0].lower() in ("all", "все", "всё"):
        coins = [c for c, cfg in arb["coins"].items() if not cfg.get("auto")]
        missing = []
    else:
        want = [re.sub(r"[^A-Z0-9]", "", n.upper()) for n in names]
        want = [c[:-4] if c.endswith("USDT") and len(c) > 4 else c for c in want]
        coins = [c for c in want if c in arb["coins"]]
        missing = [c for c in want if c and c not in arb["coins"]]
    if not coins:
        await message.answer("❌ Таких монет нет в списке автоарбитража" + (f": {', '.join(missing)}" if missing else "")
                             + " (список — /arb_list)")
        return
    changed, live = [], []
    for c in coins:
        cfg = arb["coins"][c]
        old = cfg.get("pct")
        cfg["pct"] = pct
        cfg.pop("min_markets", None)  # мин. число рынков больше не используется
        changed.append(f"{c}: без изменений" if old == pct else
                       f"{c}: {old:g}% → {pct:g}%" if isinstance(old, (int, float)) else f"{c}: {pct:g}%")
        d = deals.get(c)
        if d is not None:
            d["cfg"]["pct"] = pct  # идущая сделка тоже: докупка и цель продажи — уже по новому %
            live.append(c)
    await save()
    text = "✅ Новый процент арбитража:\n" + "\n".join(f"• {html.escape(x)}" for x in changed)
    if live:
        text += f"\nУ идущих сделок ({', '.join(live)}) — тоже сразу: докупка и цель продажи по новому %."
    if missing:
        text += f"\n❔ Нет в списке: {', '.join(missing)}"
    await message.answer(text, parse_mode="HTML")


@router.message(Command("arb_del"))
async def cmd_del(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    coin = re.sub(r"[^A-Z0-9]", "", (command.args or "").upper())
    if coin.endswith("USDT"):
        coin = coin[:-4]
    if arb["coins"].pop(coin, None):
        await save()
        await message.answer(f"🗑 <b>{coin}</b> убрана из автоарбитража", parse_mode="HTML")
    else:
        await message.answer(f"ℹ️ <b>{coin}</b> и так нет в списке", parse_mode="HTML")


@router.message(Command("arb_chains"))
async def cmd_chains(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    parts = [re.sub(r"[^A-Z0-9]", "", p) for p in (command.args or "").upper().split()]
    coin = parts[0] if parts else ""
    if not coin:
        await message.answer("Пример: /arb_chains PEPE  ·  если на HTX тикер другой: /arb_chains MON MONAD")
        return
    htx_ticker = parts[1] if len(parts) > 1 else hcoin(coin, arb["coins"].get(coin, {}))
    lines = [f"🔗 <b>{coin}</b>" + (f" (на HTX: {htx_ticker})" if htx_ticker != coin else "")]
    try:
        lines.append("<b>HTX:</b>")
        for c in await htx_chains(htx_ticker):
            lines.append(f"• <code>{c.get('chain')}</code> {c.get('displayName') or ''} "
                         f"[{c.get('baseChain') or ''} {c.get('baseChainProtocol') or ''}] "
                         f"вывод: {c.get('withdrawStatus')}, комиссия ~{fmt(htx_chain_fee(c))}, "
                         f"мин. {c.get('minWithdrawAmt')}")
    except Exception as e:
        lines.append(f"ошибка: {e}")
    try:
        lines.append("<b>Gate:</b>")
        for n in await gate_networks(coin):
            lines.append(f"• <code>{n['chain']}</code> / {n['name']} "
                         f"депозит: {'да' if n['deposit_ok'] else 'нет'}, "
                         f"контракт: <code>{n.get('contract') or '-'}</code>")
    except Exception as e:
        lines.append(f"ошибка: {e}")
    cfg = arb["coins"].get(coin)
    if cfg:
        try:
            res = await resolve_coin(coin, cfg)
            lines.append(f"\n✅ Бот использует: HTX <code>{res['htx_chain']}</code> → Gate "
                         f"<code>{res['gate_net']['chain']}</code>")
        except Exception as e:
            lines.append(f"\n⚠️ {e}")
    await message.answer("\n".join(lines), parse_mode="HTML", disable_web_page_preview=True)


@router.message(Command("arb_net"))
async def cmd_net(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    args = (command.args or "").split()
    action = args[0].lower() if args else "list"

    if action == "add" and len(args) >= 2 and (len(args) == 2 or not args[2].startswith("http")):
        # /arb_net add mapo — сеть и ноду бот находит сам.
        try:
            name, chain, good = await discover_network(" ".join(args[1:]))
        except ExchangeError as e:
            await message.answer(f"❌ {e}")
            return
        await message.answer(
            f"✅ Сеть <b>{name}</b> добавлена: {chain.get('name')}, chain id {chain.get('chainId')}, "
            f"газ в {arb['networks'][name]['native']}. Проверенных нод: {len(good)} "
            f"(если одна отвалится — перейду на другую).\nТеперь: /arb_add МОНЕТА 3 {name}",
            parse_mode="HTML")
        return

    if action == "add":
        try:
            name = args[1].lower()
            rpc_url = args[2]
            native = args[3].upper()
            if not re.fullmatch(r"[a-z0-9_]{2,20}", name) or not rpc_url.startswith("http"):
                raise ValueError
            aliases = [a for a in (args[4].upper().split(",") if len(args) > 4 else []) if a]
        except Exception:
            await message.answer(
                "Пример: /arb_net add mapo — сеть и ноду бот найдёт сам\n"
                "или вручную: /arb_net add mapo https://rpc.maplabs.io MAPO\n"
                "или с названиями сети на биржах: /arb_net add mapo https://rpc.maplabs.io MAPO MAPO,MAP")
            return
        if name in BUILTIN_NETS:
            await message.answer("❌ Это встроенная сеть, её менять не нужно.")
            return
        # Проверяем, что по адресу реально отвечает EVM-нода, до сохранения.
        RPC_URLS[name] = rpc_url
        try:
            chain_id = int(await rpc(name, "eth_chainId", []), 16)
        except Exception as e:
            if name not in arb["networks"]:
                RPC_URLS.pop(name, None)
            else:
                RPC_URLS[name] = arb["networks"][name]["rpc"]
            await message.answer(f"❌ Нода не отвечает как EVM-сеть: {e}")
            return
        arb["networks"][name] = {"rpc": rpc_url, "native": native, "aliases": aliases, "chain_id": chain_id}
        register_net(name, rpc_url, native, aliases)
        await save()
        addr = ""
        try:
            addr = f"\nАдрес кошелька бота в ней: <code>{evm_account().address}</code> (тот же, что в ETH/BNB)"
        except Exception:
            pass
        await message.answer(
            f"✅ Сеть <b>{name}</b> добавлена (chain id {chain_id}, газ в {native}).\n"
            f"Ищу её на биржах по названиям: {', '.join(sorted(NET_ALIASES[name]))}{addr}\n"
            f"Теперь: /arb_add МОНЕТА 3 {name}  ·  проверить сети монеты: /arb_chains МОНЕТА",
            parse_mode="HTML")
        return

    if action == "del":
        name = args[1].lower() if len(args) > 1 else ""
        if name not in arb["networks"]:
            await message.answer("❌ Такой своей сети нет. Список: /arb_net")
            return
        used = [c for c, cfg in arb["coins"].items() if cfg["net"] == name]
        if used:
            await message.answer(f"❌ Сеть используют монеты: {', '.join(used)}. Сначала /arb_del.")
            return
        arb["networks"].pop(name)
        unregister_net(name)
        await save()
        await message.answer(f"🗑 Сеть <b>{name}</b> удалена", parse_mode="HTML")
        return

    lines = ["🌐 <b>Сети</b>"]
    for name in NET_TITLES:
        kind = "встроенная" if name in BUILTIN_NETS else "своя EVM"
        lines.append(f"• <code>{name}</code> — {kind}, газ {NATIVE_COIN[name]}, нода {RPC_URLS[name]}")
    lines.append("\nДобавить: /arb_net add mapo https://rpc.maplabs.io MAPO")
    await message.answer("\n".join(lines), parse_mode="HTML", disable_web_page_preview=True)


@router.message(Command("arb_live"))
async def cmd_live(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    arg = (command.args or "").strip().lower()
    if arg == "on":
        arb["dry_run"] = False
        await message.answer("💸 Режим РЕАЛЬНЫХ СДЕЛОК. Бот будет покупать и выводить.")
    elif arg == "off":
        arb["dry_run"] = True
        await message.answer("🧪 Тестовый режим: бот только сообщает, что сделал бы.")
    else:
        await message.answer("Использование: /arb on — реальные сделки, /arb test — тест")
        return
    await save()


@router.message(Command("arb_set"))
async def cmd_set(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    keys = {"step": ("step_pct", float), "interval": ("step_sec", int),
            "floor": ("floor_pct", float), "check": ("check_sec", int),
            "spam": ("spam_sec", float), "poll": ("poll_sec", float),
            "batch": ("batch_usd", float), "topup": ("topup_usd", float),
            "small": ("amb_small_usd", float), "smallmax": ("amb_small_max", int),
            "livemax": ("amb_live_max", int), "livegap": ("live_gap_pct", float),
            "band": ("band_pct", float), "fastwd": ("amb_wd_share", float), "fastwdtrx": ("wd_share_trx", float),
            "forcemin": ("force_note_min_pct", float), "liveusd": ("amb_live_usd", float)}
    args = (command.args or "").split()
    if len(args) in (1, 2) and args[0].lower() == "ambush":
        if len(args) == 2 and args[1].lower() in ("on", "off"):
            arb["ambush_on"] = args[1].lower() == "on"
            await save()
        await message.answer(_amb_text(), parse_mode="HTML")
        return
    if args and args[0].lower() == "fast":
        if len(args) == 2 and args[1].lower() in ("on", "off"):
            arb["fast"] = args[1].lower() == "on"
            await save()
        await message.answer(f"⚡ Мгновенная слежка за ценами HTX: {len(_htx_top)} монет. Заранее проверяю: {', '.join(hot_coins()) or 'пока никого'}.\n"
                             "Выключить: /arb_set fast off" if arb.get("fast", True) else
                             "🐢 Мгновенная слежка выключена, цены смотрю раз в несколько секунд. Включить: /arb_set fast on")
        return
    if args and args[0].lower() == "accum":
        if len(args) == 2:
            try:
                v = args[1].lower().replace(",", ".").replace("%", "")
                v = {"on": 50.0, "off": 0.0}[v] if v in ("on", "off") else float(v)
                if not 0 <= v <= 100:
                    raise ValueError
            except ValueError:
                await message.answer("Пример: /arb_set accum 50 · /arb_set accum off")
                return
            arb["accum_from"] = v
            await save()
        v = arb.get("accum_from", 50)
        await message.answer(f"📦 Где вывод дорогой, покупаю, только если сразу набирается от {v:g}% суммы, выгодной для вывода. "
                             f"Например, вывести выгодно от 100$ — покупаю от {v:g}$." if v else
                             "📦 Коплю любыми суммами. Включить: /arb_set accum on")
        return
    if len(args) == 2 and args[0].lower() == "sweep":
        v = args[1].lower().replace(",", ".")
        if v in ("on", "off"):
            arb["gate_sweep"] = v == "on"
        else:
            try:
                arb["gate_sweep_min"] = max(float(v), float(GATE_SWEEP_FLOOR))
            except ValueError:
                await message.answer("Пример: /arb_set sweep on · /arb_set sweep off · /arb_set sweep 700")
                return
        await save()
        await message.answer(_sweep_text(), parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "bingx" and args[1].lower() in ("on", "off"):
        arb["bx_on"] = args[1].lower() == "on"
        await save()
        await message.answer("✅ Автоарбитраж BingX → Gate / Bybit по сигналам: " + (
            "включён (работает вместе с /arb_auto: те же условия и порог)" if arb["bx_on"]
            else "выключен (кнопки ⚡ под сигналами работают)"))
        return
    if len(args) == 2 and args[0].lower() == "mexc" and args[1].lower() in ("on", "off"):
        arb["mexc_check"] = args[1].lower() == "on"
        await save()
        await message.answer(f"✅ Сверка с MEXC перед покупкой: {'включена' if arb['mexc_check'] else 'выключена (только медиана рынка)'}")
        return
    if [a.lower() for a in args] == ["topup", "reset"]:
        for k in ("topup_wait", "topup_sent", "topup_try", "topup_hold_until"):
            arb.pop(k, None)
        await save()
        await message.answer("✅ Больше не жду зачисления прошлых переводов на HTX.")
        return
    if args and args[0].lower() == "htxsell":
        if len(args) == 2 and args[1].lower() in ("on", "off"):
            arb["carry_htx_sell"] = args[1].lower() == "on"
            await save()
        await message.answer("🏷 Продажа накопленного прямо на HTX: " + (
            "включена — ордер по цене Gate, но не ниже закупки с комиссиями. Выключить: /arb_set htxsell off"
            if arb.get("carry_htx_sell", True) else "выключена (ордера сниму). Включить: /arb_set htxsell on"))
        return
    if args and args[0].lower() == "spike":
        if len(args) == 2:
            v = args[1].lower().replace(",", ".").replace("%", "")
            try:
                arb["spike_pct"] = {"on": 6.0, "off": 0.0}[v] if v in ("on", "off") else float(v)
                if not 0 <= arb["spike_pct"] <= 100:
                    raise ValueError
            except ValueError:
                arb["spike_pct"] = 6.0
                await message.answer("Пример: /arb_set spike 6 · /arb_set spike off")
                return
            _spike.clear()
            await save()
        v = float(arb.get("spike_pct", 6) or 0)
        await message.answer(f"📈 Рывок на Gate: рост от {v:g}% за минуту — 30 мин. нужен спред больше обычного."
                             if v else "📈 Правило рывков выключено — /arb_set spike on")
        return
    if args:  # rise2d … rise7dslow — дни вместо часов
        args[0] = re.sub(r"^rise([1-7])d(slow)?$", lambda m: f"rise{int(m[1]) * 24}{m[2] or ''}", args[0].lower())
    if args == ["rises"]:
        await message.answer("🚀 Рост на Gate → какой чистый спред нужен (быстрые / медленные сети):\n" + "\n".join(
            f"• за {RISE_NAME[h]}, рост от {RISE_MIN[h]:g}%: {_rise_share(h):g}% / {_rise_share(h, True):g}% от роста"
            + (f", но не больше {RISE_OLD_CAP[0]:g}% / {RISE_OLD_CAP[1]:g}%" if h > 24 else "") for h in RISE_MIN))
        return
    if args and args[0].lower() in RISE_BASE:
        word = args[0].lower()
        hours, slow = int(re.sub(r"\D", "", word) or 1), word.endswith("slow")
        if len(args) == 2:
            try:
                v = args[1].lower().replace(",", ".").replace("%", "")
                v = {"on": RISE_BASE[word], "off": 0.0}[v] if v in ("on", "off") else float(v)
                if not 0 <= v <= 100:
                    raise ValueError
            except ValueError:
                await message.answer(f"Пример: /arb_set {word} {RISE_BASE[word]:g} · /arb_set {word} off")
                return
            arb[word + "_share"] = v
            _spike.clear()
            await save()
        v = _rise_share(hours, slow)
        name = f"{RISE_NAME[hours]}, {'медленные' if slow else 'быстрые'} сети"
        await message.answer(f"🚀 Рост на Gate за {name} (от {RISE_MIN[hours]:g}%): нужен чистый спред от {v:g}% роста. "
                             f"Например, выросла на 50% — от {rise_need(hours, 50, v, slow):.1f}%." if v else
                             f"🚀 Правило роста ({name}) выключено — /arb_set {word} on")
        return
    if args and args[0].lower() == "range":
        if len(args) == 2:
            try:
                v = args[1].lower().replace(",", ".").replace("%", "")
                v = {"on": 20.0, "off": 0.0}[v] if v in ("on", "off") else float(v)
                if not 0 <= v <= 100:
                    raise ValueError
            except ValueError:
                await message.answer("Пример: /arb_set range 20 · /arb_set range off")
                return
            arb["range_share"] = v
            _spike.clear()
            await save()
        v = _range_share()
        await message.answer(f"🌊 Размах цены на Gate за час: нужен спред от {v:g}% размаха (сверх обычных {RANGE_FREE:g}%). Например, при размахе "
                             f"20% — от {v / 100 * (20 - RANGE_FREE):.1f}% чистыми, в медленных сетях вдвое больше."
                             if v else "🌊 Правило размаха выключено — /arb_set range on")
        return
    if len(args) == 2 and args[0].lower() == "depth" and args[1].lower() in ("on", "off"):
        arb["book_depth"] = args[1].lower() == "on"
        await save()
        await message.answer(f"✅ Стакан Gate при покупке: {'учитывается' if arb['book_depth'] else 'только лучшая цена'}")
        return
    try:
        key, conv = keys[args[0].lower()]
        arb[key] = abs(conv(float(args[1].replace(",", "."))))
        if key == "poll_sec":
            arb[key] = max(0.5, arb[key])
    except Exception:
        await message.answer("Пример: /arb_set step 0.3 · /arb_set interval 120 · "
                             "/arb_set floor 1.2 · /arb_set check 60 · /arb_set spam 1 · /arb_set poll 1")
        return
    await save()
    await message.answer(f"✅ {args[0]} = {arb[key]}")


def _amb_text():
    o = _amb_orders()
    lines = [f"🎣 <b>Заявки первыми среди покупателей: {'включены' if arb.get('ambush_on') else 'выключены'}</b>",
             f"«Пустые» монеты (разрыв бид/аск на HTX ≥ {arb.get('live_gap_pct', 15):g}%): по "
             f"{arb.get('amb_small_usd', 45):g}$, до {arb.get('amb_small_max', 6)} штук · "
             f"«живые»: на сумму, которую Gate купит с процентом, но не больше {arb.get('amb_live_usd', 200):g}$, "
             f"до {arb.get('amb_live_max', 4)}.",
             f"Потолок HTX: из её отказа, иначе последняя цена + {arb.get('band_pct', 15):g}%. "
             f"Купленное копится на HTX и выводится, когда после всех комиссий остаётся процент монеты или комиссии "
             f"≤ {arb.get('amb_wd_share', 15):g}% прибыли (Tron — {arb.get('wd_share_trx', 25):g}%)."]
    if arb["dry_run"]:
        lines.append("🧪 Тестовый режим (/arb test) — заявки не ставятся.")
    for c, x in o.items():
        lines.append(f"• <b>{c}</b> ({'живая' if x['kind'] == 'live' else 'маленькая'}): {fmt(D(x['qty']))} шт. по "
                     f"{fmt(D(x['price']))} (~{fmt(D(x['qty']) * D(x['price']))}$), до Gate {x.get('spread', 0):+.2f}%"
                     + (f", куплено {fmt(D(x['filled']))}" if D(x["filled"]) > 0 else ""))
    if not o:
        lines.append("Сейчас заявок нет.")
    lines.append("\n<code>/arb_set ambush on|off</code> · <code>small 45</code> · <code>smallmax 6</code> · "
                 "<code>livemax 4</code> · <code>liveusd 200</code> · <code>livegap 15</code> · <code>band 15</code> · "
                 "<code>fastwd 15</code> (% прибыли на комиссии вывода и сети) · <code>fastwdtrx 25</code> (то же для Tron)")
    return "\n".join(lines)


async def outbound_ips(tries=6):
    """Исходящие IP бота: с них он ходит на биржи (у хостинга их бывает несколько —
    спрашиваем несколько раз и собираем все)."""
    ips = set()

    async def ask(url):
        try:
            async with http().get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                ip = (await r.text()).strip()
            if re.fullmatch(r"[0-9a-fA-F:.]{7,45}", ip):
                ips.add(ip)
        except Exception:
            pass

    urls = ["https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com"]
    await asyncio.gather(*[ask(urls[i % len(urls)]) for i in range(tries)])
    return sorted(ips)


def _mask(x):
    x = str(x or "")
    return x[:4] + "…" + x[-4:] if len(x) > 10 else "…"


async def _signals_key(message, args):
    """/arb_key signals API_ID API_HASH СЕССИЯ @бот — читать сигналы платного бота со второго аккаунта (signalbot.py)."""
    gone = ""
    if len(args) > 1:
        try:
            await message.delete()
            gone = "Сообщение с ключом удалил."
        except Exception:
            gone = "⚠️ Сообщение с ключом удалить не смог — удали его сам."
    if len(args) == 1 and args[0].lower() == "off":
        out = await signalbot.off()
        return await message.answer("🗑 Сигналы платного бота отключил, ключ удалил. " + (
            "Из второго аккаунта вышел." if out else "Закрой вход сам: Telegram второго аккаунта → Настройки → Устройства."))
    if len(args) == 1 and re.fullmatch(r"@\w{4,32}", args[0]):
        async def say(me):
            await message.answer(f"✅ Подключил {me}. Читаю только чат {args[0]}, ничего не отправляю и сделок по нему не делаю. "
                                 "Историю дочитаю за несколько минут: /arb_key signals")
        try:
            code = await signalbot.new_login(args[0], say)
        except Exception as e:
            return await message.answer(f"❌ Ссылку не сделал: {html.escape(str(e)[:150])}", parse_mode="HTML")
        return await message.answer(
            f"🔐 Вход второго аккаунта, чтобы читать {args[0]}. Кнопка откроет страницу на твоём сервере: введи там номер и код. "
            "Ссылка работает 20 минут. Никому её не пересылай, а код из Telegram вводи только на этой странице.",
            reply_markup=types.InlineKeyboardMarkup(inline_keyboard=[[types.InlineKeyboardButton(
                text="🔐 Войти", url=f"https://{SERVER_NAME}/ops/signin/{code}")]]))
    if len(args) == 4 and args[0].isdigit():
        wait = await message.answer(f"⏳ Подключаю второй аккаунт… {gone}")
        try:
            me = await signalbot.connect(*args)
        except Exception as e:
            text = str(e) if isinstance(e, PermissionError) else type(e).__name__  # текст ошибки может содержать ключ
            return await wait.edit_text(f"❌ Не подключил: {html.escape(text[:200])}. Ключ не сохранил. {gone}", parse_mode="HTML")
        return await wait.edit_text(f"✅ Подключил {html.escape(me)}. Читаю только чат {html.escape(args[3])}, ничего не отправляю и сделок по нему "
                                    f"не делаю. Историю дочитаю за несколько минут: /arb_key signals. {gone}", parse_mode="HTML")
    await message.answer(f"📡 Сигналы платного бота: {html.escape(signalbot.describe())}\n{gone}\n"
                         "Подключить: <code>/arb_key signals @имя_бота</code>\n"
                         "Отключить: <code>/arb_key signals off</code>", parse_mode="HTML")


@router.message(Command("arb_key"))
async def cmd_key(message: types.Message, command: CommandObject):
    """Ключ Gate без доступа к Render: /arb_key gate КЛЮЧ СЕКРЕТ. Сообщение с ключом бот
    сразу удаляет, ключ хранит в Upstash. Без аргументов — что сейчас задано и IP бота."""
    if not await _guard(message):
        return
    args = (command.args or "").split()
    if args and args[0].lower() == "signals":
        return await _signals_key(message, args[1:])
    if len(args) == 3 and args[0].lower() == "gate":
        try:
            await message.delete()  # ключ не должен висеть в переписке
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        old = (GATE_API_KEY, GATE_API_SECRET, GATE_KEY_SOURCE["from"])
        set_gate_key(args[1], args[2], "upstash")
        try:
            usdt = await gate_free("USDT")
        except Exception as e:
            set_gate_key(*old)
            await message.answer(f"❌ Gate этот ключ не принял: <code>{html.escape(_err(e)[:200])}</code>\n"
                                 f"Ключ не сохранил ({gone}). Проверь права (Спот: чтение и торговля, "
                                 f"Кошелёк: чтение) и IP — /arb_key покажет IP бота.", parse_mode="HTML")
            return
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:gate_key", json.dumps({"key": args[1], "secret": args[2]}))
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        else:
            saved = "⚠️ хранилища нет — после перезапуска задай снова"
        await message.answer(f"✅ Ключ Gate <code>{_mask(args[1])}</code> работает: на Gate {fmt(usdt)} USDT. "
                             f"Ключ {saved}; {gone}.", parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() in EVM_KEY_NETS:
        name = args[0].lower()
        cid, query = EVM_KEY_NETS[name]
        off = args[1].lower() == "off"
        gone = ""
        if not off:
            try:
                await message.delete()
                gone = "; сообщение с ключом удалил"
            except Exception:
                gone = "; ⚠️ сообщение с ключом удалить не смог — удали его сам"
        try:
            net = await _evm_net_by_chain_id(cid, query)
        except Exception as e:
            await message.answer(f"❌ Не нашёл сеть {name}: <code>{html.escape(_err(e)[:200])}</code>{gone}",
                                 parse_mode="HTML")
            return
        old = EVM_NET_KEYS.get(net)
        set_evm_net_key(net, None if off else args[1])
        try:
            addr = evm_account(net).address
            token = next(t for c, _, t in TOPUP_NETS if c == cid)
            dec = await evm_decimals(net, token)
            usdt, gas = await asyncio.gather(evm_balance(net, token), evm_balance(net, None))
        except Exception as e:
            set_evm_net_key(net, old)
            await message.answer(f"❌ Ключ не подошёл: <code>{html.escape(_err(e)[:200])}</code>. Не сохранил{gone}.\n"
                                 f"Нужен приватный ключ EVM-кошелька: 0x + 64 символа.", parse_mode="HTML")
            return
        saved = "сохранено"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:evm_keys", json.dumps(EVM_NET_KEYS))
            except Exception as e:
                saved = f"⚠️ не сохранилось ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        await message.answer(
            (f"🗑 Свой ключ для {NET_TITLES[net]} удалён — там снова общий кошелёк " if off else
             f"✅ Кошелёк бота в {NET_TITLES[net]}: ") +
            f"<code>{addr}</code>\nНа нём {fmt(D(usdt) / D(10) ** dec)} USDT и {fmt(D(gas) / D(10) ** 18)} "
            f"{NATIVE_COIN[net]} (на газ). Пополнение HTX берёт USDT и отсюда; {saved}{gone}.", parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "aptos" and args[1].lower() != "off":
        try:
            await message.delete()
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        old = (APTOS_PRIVATE_KEY, APTOS_KEY_SOURCE["from"])
        set_aptos_key(args[1], "upstash")
        try:
            addr = aptos_keys()[2]
            usdt, apt = await asyncio.gather(aptos_usdt_balance(), aptos_apt_balance())
        except Exception as e:
            set_aptos_key(*old)
            await message.answer(f"❌ Ключ Aptos не подошёл: <code>{html.escape(_err(e)[:200])}</code>\n"
                                 f"Не сохранил ({gone}). Нужен приватный ключ ed25519: 0x + 64 символа "
                                 f"или ed25519-priv-0x…", parse_mode="HTML")
            return
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:aptos_key", args[1])
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        else:
            saved = "⚠️ хранилища нет — после перезапуска задай снова"
        await message.answer(f"✅ Ключ Aptos принят. Кошелёк бота в Aptos: <code>{addr}</code>\n"
                             f"На нём {fmt(D(usdt) / D(10) ** 6)} USDT и {fmt(D(apt) / D(10) ** 8)} APT (на газ). "
                             f"Ключ {saved}; {gone}.", parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "aptos" and args[1].lower() == "off":
        env_key = (os.environ.get("APTOS_PRIVATE_KEY") or "").strip() or None
        set_aptos_key(env_key, "env")
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:aptos_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ Aptos, заданный командой, удалён. Кошелёк Aptos снова — из EVM_PRIVATE_KEY "
                             "(или APTOS_PRIVATE_KEY в Render).")
        return
    if len(args) == 3 and args[0].lower() == "iost":
        try:
            await message.delete()
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        old = dict(IOST)
        try:
            set_iost_key(args[1].lower(), args[2])
            _iost_ok["t"] = 0.0
            await iost_ready()
            acc = await iost_account(IOST["name"])
        except Exception as e:
            IOST.update(old)
            await message.answer(f"❌ IOST не подключил: {html.escape(_err(e)[:250])}\nНе сохранил ({gone}).", parse_mode="HTML")
            return
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:iost_key", f"{args[1].lower()} {args[2]}")
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        else:
            saved = "⚠️ хранилища нет — после перезапуска задай снова"
        await message.answer(f"✅ Аккаунт IOST <code>{IOST['name']}</code>: ключ подходит и {saved}; {gone}.\n"
                             f"На нём {fmt(D(iost_raw(acc)) / D(10) ** 8)} IOST, газа {float(acc['gas_info']['current_total']):,.0f} "
                             f"(на перевод нужно ~10 000).\n"
                             f"Теперь добавь этот адрес в адресную книгу вывода HTX: монета IOST, адрес <code>{IOST['name']}</code>, без memo.\n"
                             f"⚠️ Своих IOST на нём не держи: бот пересылает на биржу всё, что там лежит.", parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "iost" and args[1].lower() == "off":
        busy = sorted(c for c, d in deals.items() if d["cfg"].get("net") == "iost")
        if busy:
            await message.answer(f"❌ Идёт сделка {', '.join(busy)}: без ключа монеты застрянут. Убери ключ, когда она закончится.")
            return
        set_iost_key(None, None)
        _iost_ok["t"] = 0.0
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:iost_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ IOST удалён, бот IOST больше не покупает.")
        return
    if len(args) == 2 and args[0].lower() == "relay" and args[1].lower() != "off":
        try:
            await message.delete()
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        try:
            set_relay_key(args[1])
        except Exception:
            await message.answer(f"❌ Это не приватный ключ EVM-кошелька ({gone}).")
            return
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:relay_key", RELAY["key"])
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        arb["gate_sweep"] = True
        await save()
        await message.answer(f"✅ Промежуточный кошелёк <code>{RELAY['acct'].address}</code>: ключ {saved}; {gone}.\n\n"
                             + _sweep_text(), parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "relay" and args[1].lower() == "off":
        set_relay_key(None)
        arb["gate_sweep"] = False
        await save()
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:relay_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ промежуточного кошелька удалён, цепочка USDT Gate → кошелёк выключена.")
        return
    if len(args) == 3 and args[0].lower() == "bingx":
        try:
            await message.delete()
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        old = (exchanges.BINGX["key"], exchanges.BINGX["secret"], exchanges.BINGX["from"])
        exchanges.set_bingx_key(args[1], args[2], "upstash")
        try:
            rows = await exchanges.bingx_signed(http(), "/openApi/wallets/v1/capital/config/getall")
        except Exception as e:
            exchanges.set_bingx_key(*old)
            await message.answer(f"❌ BingX этот ключ не принял: <code>{html.escape(_err(e)[:200])}</code>\n"
                                 f"Не сохранил ({gone}). Если в ключе белый список IP — добавь IP бота (/arb_key).",
                                 parse_mode="HTML")
            return
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:bingx_key", json.dumps({"key": args[1], "secret": args[2]}))
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        await message.answer(f"✅ Ключ BingX <code>{_mask(args[1])}</code> работает: вижу сети {len(rows or [])} монет. "
                             f"Ключ {saved}; {gone}. Теперь сигналы с BingX учитывают депозит, вывод и комиссии.\n"
                             + await bx_key_rights(), parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "bingx" and args[1].lower() == "check":
        if not exchanges.BINGX["key"]:
            await message.answer("Ключ BingX не задан — /arb_key bingx КЛЮЧ СЕКРЕТ")
            return
        await message.answer("🔎 Ключ BingX:\n" + await bx_key_rights(), parse_mode="HTML")
        return
    if len(args) == 2 and args[0].lower() == "bingx" and args[1].lower() == "off":
        exchanges.set_bingx_key(None, None, None)
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:bingx_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ BingX удалён — сети BingX в сигналах снова неизвестны.")
        return
    if args and args[0].lower() == "bybit":
        await _cmd_bybit_key(message, args[1:])
        return
    if len(args) == 2 and args[0].lower() == "gate" and args[1].lower() == "off":
        set_gate_key(None, None, None)
        if ctx.redis:
            try:
                await ctx.redis("DEL", "arb:gate_key")
            except Exception:
                pass
        await message.answer("🗑 Ключ Gate, заданный командой, удалён. Торговля на Gate остановится, "
                             "пока не задашь новый.")
        return
    if args:
        try:
            await message.delete()  # похоже на попытку ввести ключ — в переписке ему не место
            gone = "Сообщение удалил — в нём мог быть ключ.\n"
        except Exception:
            gone = "⚠️ Удали своё сообщение — в нём мог быть ключ.\n"
        await message.answer(gone + "Gate — три части через пробел: <code>/arb_key gate API_KEY SECRET</code> "
                             "(API Key и Secret — две строки, которые Gate показал при создании ключа).\n"
                             "Aptos — <code>/arb_key aptos ПРИВАТНЫЙ_КЛЮЧ</code>, Avalanche — "
                             "<code>/arb_key avax ПРИВАТНЫЙ_КЛЮЧ</code>.\n"
                             "Удалить: <code>/arb_key gate off</code> · <code>/arb_key aptos off</code>",
                             parse_mode="HTML")
        return
    wait = await message.answer("⏳ Узнаю IP бота…")
    ips = await outbound_ips()
    src = {"env": "из Render (GATE_API_KEY)", "upstash": "задан командой /arb_key"}.get(GATE_KEY_SOURCE["from"])
    text = ("🔑 Ключ Gate: " + (f"<code>{_mask(GATE_API_KEY)}</code> — {src}" if GATE_API_KEY else "не задан") +
            "\n🌐 IP бота для белого списка ключа: " +
            (", ".join(f"<code>{ip}</code>" for ip in ips) if ips else "не удалось узнать") +
            "\n<i>Хостинг может ходить в сеть с нескольких IP — впиши все. Если ключ вдруг перестанет "
            "приниматься с ошибкой FORBIDDEN — проверь /arb_key ещё раз: мог появиться новый IP.</i>\n"
            "Задать ключ: <code>/arb_key gate КЛЮЧ СЕКРЕТ</code> (права: Спот — чтение и торговля, "
            "Кошелёк — чтение; вывод НЕ включать).\n\n"
            "🔑 Aptos: " + _aptos_addr_text() + " — " +
            {"env": "ключ из Render (APTOS_PRIVATE_KEY)", "upstash": "ключ задан командой"}.get(
                APTOS_KEY_SOURCE["from"], "из EVM_PRIVATE_KEY") +
            "\nСвой кошелёк Aptos: <code>/arb_key aptos ПРИВАТНЫЙ_КЛЮЧ</code>, Avalanche: "
            "<code>/arb_key avax ПРИВАТНЫЙ_КЛЮЧ</code> (сообщение удалится).\n\n"
            "🔑 BingX: " + (f"<code>{_mask(exchanges.BINGX['key'])}</code>"
                           if exchanges.BINGX["key"] else "не задан") +
            "\nЗадать: <code>/arb_key bingx КЛЮЧ СЕКРЕТ</code>. Для сигналов хватит чтения; для сделок BingX → Gate "
            "нужны права «Спот: торговля» и «Вывод» и IP сервера в белом списке ключа.\n\n"
            f"🔑 IOST: {_safe_addr('iost')}\nЗадать: <code>/arb_key iost ИМЯ_АККАУНТА ПРИВАТНЫЙ_КЛЮЧ</code>, удалить: <code>/arb_key iost off</code>\n\n"
            "🔑 Промежуточный кошелёк для USDT с Gate и Bybit: " + (f"<code>{RELAY['acct'].address}</code>" if RELAY["acct"] else "не задан") +
            "\nЗадать: <code>/arb_key relay ПРИВАТНЫЙ_КЛЮЧ</code> (цепочка Gate → он → кошелёк бота → HTX, /arb_set sweep)")
    try:
        await wait.edit_text(text, parse_mode="HTML")
    except Exception:
        await message.answer(text, parse_mode="HTML")


@router.message(Command("arb_wallet"))
async def cmd_wallet(message: types.Message):
    if not await _guard(message):
        return
    lines = [_keys_text(), ""]
    for net in list(NET_TITLES):
        try:
            bal = await wallet_balance(net, None)
            dec = {"sui": 9, "atom": 6, "band": 6, "verona": 6, "sol": 9, "trx": 6, "waves": 8, "xec": 2, "ultima": 6, "iost": 8, "akt": 6, "telos": 4, "mina": 9}.get(net, 18)
            lines.append(f"{NET_TITLES[net]}: {fmt(D(bal) / (D(10) ** dec))} {NATIVE_COIN[net]} (на газ)")
        except Exception as e:
            lines.append(f"{NET_TITLES[net]}: {e}")
    try:
        usdt, apt = await asyncio.gather(aptos_usdt_balance(), aptos_apt_balance())
        lines.append(f"Aptos: {fmt(D(usdt) / D(10) ** 6)} USDT, {fmt(D(apt) / D(10) ** 8)} APT (на газ)")
    except Exception as e:
        lines.append(f"Aptos: {e}")
    await message.answer("\n".join(lines), parse_mode="HTML")


@router.message(Command("arb_reset"))
async def cmd_reset(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    args = (command.args or "").split()
    if not args or args[0].lower() != "да":
        await message.answer("Бот забудет сделки (монеты/ордера останутся как есть — разбирать вручную).\n"
                             "Подтверди: /arb_reset да  (или только одну: /arb_reset да PEPE)")
        return
    coin = re.sub(r"[^A-Z0-9]", "", " ".join(args[1:]).upper())
    if coin and coin not in deals:
        await message.answer(f"ℹ️ Сделки по {coin} нет. Идут: {', '.join(sorted(deals)) or 'никакие'}.")
        return
    if coin:
        deals[coin]["abandoned"] = True
        text = f"🧹 Сделка {coin} сброшена."
    else:
        for d in deals.values():
            d["abandoned"] = True
        text = "🧹 Все сделки сброшены."
    await save()
    await message.answer(text + " Ордера и монеты остались как есть — разбирать вручную.")


async def _stop_spam():
    """Гасит спам. Для аварий «вывод не прошёл» бот ещё и «забивает» на монету:
    бросает её сделку, не трогает её ордера и не торгует ею PAUSE_SEC сек. или до /arb_resume."""
    n, paused = 0, []
    for a in alarms.values():
        if not a["acked"]:
            a["acked"] = True
            n += 1
            if a.get("deal") in deals:
                deals[a["deal"]]["spam_off"] = True
            c = a.get("pause_coin")
            if c:
                arb.setdefault("paused", {})[c] = time.time() + PAUSE_SEC
                paused.append(c)
                if c in deals:
                    deals[c]["abandoned"] = True
    if n:
        await save()
    return n, sorted(set(paused))


async def halt_all():
    """Остановить всё: покупки, выводы, пересылки, продажи. Возвращает ответ для чата."""
    frozen = [f"• <b>{c}</b> — {deal_stage(d)}" for c, d in sorted(deals.items())]
    frozen += [f"• <b>{r.get('sell_coin') or r['coin']}</b> — не вывелась, продавал на HTX" for r in rescues]
    arb["halt"], arb["enabled"] = time.time(), False
    for key, x in (arb.get("left") or {}).items():
        if x.get("oid"):
            with in_venue(key.split(":")[0]):
                try:
                    x["halt"] = 1
                    await asyncio.wait_for(gate_cancel(gsym(key.split(":", 1)[1]), x["oid"]), 8)
                except Exception as e:
                    print(f"[arb] {key}: ордер на остатки не снял: {_err(e)[:100]}", flush=True)
    for t in arb.pop("tails", []):  # лимитки на остатки закрытых сделок
        if time.time() - t["t"] < 30 * 86400:
            with in_venue(t["v"]):
                try:
                    await asyncio.wait_for(gate_cancel(gsym(t["c"]), t["id"]), 8)
                except Exception as e:
                    print(f"[arb] {t['c']}: лимитку остатка не снял: {_err(e)[:100]}", flush=True)
    for d in deals.values():
        if d.get("buying"):
            d["stop_req"] = True  # продолжим — докупать не будем, доведём купленное
    await save()
    return ("🛑 <b>Остановил всё</b>: не покупаю, не вывожу, не пересылаю и не продаю. Свои ордера на биржах снимаю."
            + ("\n\nЗамерли сделки:\n" + "\n".join(frozen) + "\nМонеты остаются там, где сейчас. Что уже отправлено, доедет само."
               if frozen else "\nСделок сейчас нет.")
            + "\n\n▶️ Продолжить с того же места: /arb_on"
            + ("\n🧹 Забрать сделку себе, чтобы бот о ней забыл: <code>/arb_reset да МОНЕТА</code>" if deals else ""))


@router.message(Command("arb_stop"))
async def cmd_arb_stop(message: types.Message, command: CommandObject):
    """/arb_stop — остановить всё, включая текущие сделки (до /arb_on). /arb_stop DIA — прекратить покупку одной монеты:
    купленное довести до продажи, заявку снять, снова не покупать."""
    if not await _guard(message):
        return
    coin = re.sub(r"[^A-Z0-9]", "", (command.args or "").upper())
    if len(coin) > 4 and coin.endswith("USDT"):
        coin = coin[:-4]
    if not coin:
        await message.answer(await halt_all(), parse_mode="HTML")
        return
    d = deals.get(coin)
    if not d and coin not in arb["coins"] and coin not in _amb_orders() and coin not in arb.get("carry", {}):
        await message.answer(f"ℹ️ <b>{coin}</b>: нет ни сделки, ни заявки, и в списке её нет.", parse_mode="HTML")
        return
    arb.setdefault("stopped", {})[coin] = time.time()
    for k in ("force_until", "force_pct", "force_ratio"):
        (arb["coins"].get(coin) or {}).pop(k, None)  # 🛑 отменяет и начатое окно ⚡
    if d and d.get("buying"):
        d["stop_req"] = True
        d.pop("preempt", None)
    await save()
    lines = [f"🛑 <b>{coin}</b>: покупку останавливаю."]
    if d and d.get("buying"):
        lines.append("Сделка идёт: больше не докупаю, купленное вывожу и продаю как обычно. "
                     "Если комиссия вывода съест выгоду — монеты подождут на бирже покупки, напишу об этом.")
    elif d:
        lines.append("Сделка уже не покупает: монеты едут или продаются, доведу до конца. "
                     "Не продавать самому боту — кнопка ✋ под сообщением о пересылке.")
    if coin in _amb_orders():
        try:
            await _amb_cancel(coin, STOP_WHY)
            await save()
        except Exception as e:
            print(f"[amb] {coin}: /arb_stop: {_err(e)}", flush=True)
        lines.append("⚠️ Заявку 🎣 снимаю, HTX ещё не подтвердила — повторю сам." if coin in _amb_orders()
                     else "Заявку 🎣 снял.")
    if coin in arb.get("carry", {}):
        lines.append("Накопленное на HTX выведу, когда вывод станет выгодным.")
    lines.append(f"Снова покупать не буду, пока не напишешь <code>/arb_resume {coin}</code> или не нажмёшь ⚡.")
    await message.answer("\n".join(lines) + await price_text(coin), parse_mode="HTML")


@router.message(Command("arb_resume"))
async def cmd_resume(message: types.Message, command: CommandObject):
    if not await _guard(message):
        return
    coin = re.sub(r"[^A-Z0-9]", "", (command.args or "").upper())
    paused = arb.setdefault("paused", {})
    stopped = arb.setdefault("stopped", {})
    if not coin or coin == "ALL":
        coins = sorted({*paused, *stopped})
    else:
        coins = [coin] if coin in paused or coin in stopped else []
    for c in coins:
        paused.pop(c, None)
        _unstop(c)
    await save()
    await message.answer(f"▶️ Снова торгую: {', '.join(coins)}" if coins else "ℹ️ На паузе ничего нет.")


@router.message(Command("stop"))
async def cmd_stop(message: types.Message):
    if not await _guard(message):
        return
    n, paused = await _stop_spam()
    text = f"🔕 Спам остановлен ({n})."
    if paused:
        text += (f"\n⏸ Автоарбитраж по {', '.join(paused)} отключён на {PAUSE_SEC // 60} мин.: ордера не трогаю, "
                 f"сделку бросил — дальше вручную. Вернуть раньше: /arb_resume {paused[0]}")
    await message.answer(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[[_fix_btn(c)] for c in paused]) if paused else None)


@router.callback_query(F.data == "arb_stop_spam")
async def cb_stop(callback: types.CallbackQuery):
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    n, paused = await _stop_spam()
    await callback.answer(f"Спам остановлен ({n})")
    if paused:
        await notify(f"⏸ Автоарбитраж по {', '.join(paused)} отключён на {PAUSE_SEC // 60} мин.: ордера не трогаю, "
                     f"сделку бросил — дальше вручную. Вернуть раньше: /arb_resume {paused[0]}",
                     kb=InlineKeyboardMarkup(inline_keyboard=[[_fix_btn(c)] for c in paused]))


# ================= ЗАПУСК =================

# ================= ПОПОЛНЕНИЕ HTX USDT С КОШЕЛЬКА =================
#
# Только из этих сетей (chain id, как искать сеть, контракт USDT). Из других — никогда.
TOPUP_NETS = [
    (56, "bsc", "0x55d398326f99059fF775485246999027B3197955"),
    (42161, "Arbitrum One", "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9"),
    (43114, "avax", "0x9702230A8Ea53601f5cD2dc00fDBc13d4dF4A8c7"),  # Avalanche C-Chain
]
# Сети, где можно задать свой кошелёк командой /arb_key <имя> КЛЮЧ: имя → (chain id, как искать сеть).
EVM_KEY_NETS = {"avax": (43114, "avax")}
TOPUP_MIN = D(10)            # меньше не переводим
TOPUP_SEND = D(100)          # и мелкими добавками не гоняем: ждём, пока не хватит хотя бы стольких (или половины порога)
TOPUP_TELL_SEC = 3 * 3600    # о пополнениях — одним сообщением не чаще
TOPUP_COOLDOWN = 2 * 60      # после перевода столько не переводим снова (деньги в пути)
TOPUP_LATE_SEC = 15 * 60     # перевод не зачислился на HTX за столько — пишем в чат
TOPUP_HOLD_AFTER_ERROR = 30 * 60  # перевод ушёл, а подтверждение не получили — столько не шлём снова


async def _evm_net_by_chain_id(cid, query):
    """Наша сеть с этим chain id; если такой нет — находим и добавляем сами."""
    for name, n in list(EVM_CHAIN_IDS.items()):
        if n == cid:
            return name
    for name, n in arb.get("networks", {}).items():
        if n.get("chain_id") == cid:
            return name
    name, chain, _ = await discover_network(query)
    if chain.get("chainId") != cid:
        raise ExchangeError(f"нашлась сеть {chain.get('name')} с chain id {chain.get('chainId')}, а нужна {cid}")
    return name


async def htx_usdt_deposit_address(net, contract):
    """Адрес депозита USDT на HTX в нашей сети: сеть HTX ищем по контракту USDT."""
    chains = await htx_chains("usdt")
    hit = await _htx_chain_by_contract("usdt", chains, contract)
    if not hit and net in NET_ALIASES:
        cand = _net_chains(chains, net, {})
        hit = cand[0] if len(cand) == 1 else None
    if not hit:
        raise ExchangeError(f"на HTX нет депозита USDT в сети {NET_TITLES.get(net, net)}")
    if hit.get("depositStatus") not in (None, "allowed"):
        raise ExchangeError(f"депозит USDT в сети {hit.get('chain')} на HTX закрыт")
    rows = await htx_req("GET", "/v2/account/deposit/address", {"currency": "usdt"})
    row = next((r for r in rows or [] if r.get("chain") == hit.get("chain")), None)
    if not row or not row.get("address"):
        raise ExchangeError(f"HTX не дал адрес депозита USDT в сети {hit.get('chain')} — "
                            f"открой один раз страницу депозита USDT в этой сети на HTX")
    if row.get("addressTag"):
        raise ExchangeError("HTX требует memo для депозита USDT — бот так не переводит")
    return row["address"], hit.get("chain")


topup_status = {"t": 0.0, "text": "ещё не проверял"}


def _topup_say(text):
    topup_status.update(t=time.time(), text=text)


def _tx_norm(tx):
    return str(tx or "").lower().removeprefix("0x")


async def _topup_waiting():
    """Есть ли наш перевод, который HTX ещё не зачислил (по истории депозитов HTX). Не узнали — считаем, что есть."""
    old = arb.pop("topup_sent", None)  # запись прежних версий: только последний перевод и без хеша
    if old:
        arb.setdefault("topup_wait", []).append({"t": old["t"], "amount": old["amount"], "tx": "", "title": ""})
        await save()
    wait = arb.get("topup_wait") or []
    if not wait:
        return False
    try:
        rows = await htx_req("GET", "/v1/query/deposit-withdraw",
                             {"type": "deposit", "currency": "usdt", "size": 100, "direct": "next"}) or []
    except Exception as e:
        _topup_say(f"HTX не отдал историю депозитов — не шлю: {_err(e)[:100]}")
        return True
    rows = [r for r in rows if str(r.get("state", "")).lower() in ("confirmed", "safe")]

    def credited(w):
        tx = _tx_norm(w["tx"])
        for r in rows:
            got = _tx_norm(r.get("tx-hash"))
            if tx and got:
                if tx == got:
                    return True
            elif D(str(r.get("amount") or 0)) == D(w["amount"]) and r.get("created-at", 0) / 1000 >= w["t"] - 60:
                return True
        return False

    left = [w for w in wait if not credited(w)]
    if not left and any(not w["tx"] for w in wait):
        # Прежняя версия могла отправить несколько переводов, а помнила один: пока на адресе депозита
        # лежат деньги, которые HTX не забрал, зачислены не все.
        try:
            net = await _evm_net_by_chain_id(42161, "Arbitrum One")
            address, _ = await htx_usdt_deposit_address(net, ARB_USDT)
            if D(await evm_balance(net, ARB_USDT, SimpleNamespace(address=address))) / D(10) ** 6 >= TOPUP_MIN:
                left = wait
        except Exception as e:
            _topup_say(f"не проверил адрес депозита HTX — не шлю: {str(e)[:100]}")
            return True
    if left != wait:
        arb["topup_wait"] = left
        await save()
    if not left:
        return False
    first = min(left, key=lambda w: w["t"])
    total = sum(D(w["amount"]) for w in left)
    _topup_say(f"HTX ещё не зачислил перевод {fmt(total)} USDT ({_ago(first['t'])} назад) — новых не шлю")
    if time.time() - first["t"] > TOPUP_LATE_SEC:
        await note_once("topup_late", f"⏳ HTX не зачисляет перевод {fmt(total)} USDT, отправлен {_ago(first['t'])} назад. "
                                      f"Новых переводов на HTX не делаю, пока не зачислит."
                        + (f"\ntx: <code>{html.escape(first['tx'])}</code>" if first["tx"] else "")
                        + "\nСнять ожидание вручную: <code>/arb_set topup reset</code>", every=6 * 3600)
    return True


async def _topup_try_done():
    """Прошлая отправка закончилась ошибкой или перезапуском: ушли ли деньги, видно по кошельку. Ушли — ждём
    зачисления, как обычный перевод. False — сейчас ничего не слать."""
    w = arb["topup_try"]
    try:
        raw = await aptos_usdt_balance() if w["net"] == "apt" else await evm_balance(w["net"], w["token"])
        left = D(raw) / D(10) ** int(w["dec"])
    except Exception as e:
        _topup_say(f"не узнал, ушёл ли прошлый перевод ({_err(e)[:80]}) — не шлю")
        return False
    try:  # баланс кошелька мог вырасти от вывода с Bybit / Gate — сначала смотрим, не зачислила ли уже HTX
        rows = await htx_req("GET", "/v1/query/deposit-withdraw",
                             {"type": "deposit", "currency": "usdt", "size": 100, "direct": "next"}) or []
    except Exception as e:
        _topup_say(f"HTX не отдал историю депозитов — не шлю: {_err(e)[:100]}")
        return False
    arb.pop("topup_try")
    if any(D(str(r.get("amount") or 0)) == D(w["amount"]) and r.get("created-at", 0) / 1000 >= w["t"] for r in rows):
        arb.setdefault("topup_wait", []).append({"t": w["t"], "amount": w["amount"], "tx": "", "title": ""})
        await save()
        return False
    gone = left <= D(w["bal"]) - D(w["amount"]) * D("0.9")
    if gone:
        arb.setdefault("topup_wait", []).append({"t": w["t"], "amount": w["amount"], "tx": "", "title": ""})
    await save()
    return not gone


async def topup_step():
    """USDT на HTX меньше порога — переводим недостающее с кошелька бота (BNB / Arbitrum / Avalanche / Aptos)."""
    if not store["loaded"]:
        _topup_say("данные ещё не прочитаны — не пополняю, пока не прочитаю, когда был прошлый перевод")
        return
    need_level = D(str(arb.get("topup_usd") or 0))
    if need_level <= 0 or not arb["enabled"] or arb["dry_run"]:
        _topup_say("выключено: нужно /arb on и /arb on, и порог /arb_set topup > 0")
        return
    # Пока HTX не зачислил прошлый перевод, новых не шлём: зачисление может встать на часы, а баланс
    # HTX за это время меняется сам (покупки, продажи) — по нему не понять, дошли деньги или нет.
    # Сначала зачисление, потом баланс: зачисленное в нём уже точно есть.
    if await _topup_waiting():
        return
    free, frozen = await htx_balance("usdt")
    have = free + frozen
    _topup_say(f"на HTX {fmt(have)} USDT — пополнять не нужно")
    arb.pop("topup_inflight", None)
    arb.pop("topup_pending", None)
    last = arb.get("topup_last") or 0
    hold = arb.get("topup_hold_until") or 0
    if time.time() < hold:
        _topup_say(f"на HTX {fmt(have)} USDT; прошлый перевод не подтвердился — жду зачисления ещё "
                   f"{int((hold - time.time()) // 60) + 1} мин., повторно не шлю")
        return
    if arb.get("topup_try") and not await _topup_try_done():
        return
    if time.time() - last < TOPUP_COOLDOWN:
        _topup_say(f"на HTX {fmt(have)} USDT; перевёл {_ago(last)} назад — пауза {TOPUP_COOLDOWN // 60} мин., "
                   f"пока деньги идут")
        return
    need = need_level - have
    if need < max(TOPUP_MIN, min(TOPUP_SEND, need_level / 2)):
        if need > 0:
            _topup_say(f"на HTX {fmt(have)} USDT — не хватает {fmt(need)}, переведу, когда наберётся {fmt(min(TOPUP_SEND, need_level / 2))}")
        return
    # Где на кошельке есть USDT: сначала сеть, где его больше.
    options = []
    for cid, query, token in TOPUP_NETS:
        try:
            net = await _evm_net_by_chain_id(cid, query)
            dec = await evm_decimals(net, token)
            bal = D(await evm_balance(net, token)) / D(10) ** dec
            gas = await evm_balance(net, None)
        except Exception as e:
            _topup_say(f"сеть {query} недоступна: {str(e)[:100]}")
            await note_once(f"topupnet:{cid}", f"⚠️ Пополнение HTX: сеть {query} недоступна: <code>{e}</code>",
                            every=6 * 3600)
            continue
        if bal >= TOPUP_MIN:
            if gas <= 0:
                _topup_say(f"на кошельке {fmt(bal)} USDT в сети {NET_TITLES[net]}, но нет {NATIVE_COIN[net]} на газ")
                await note_once(f"topupgas:{cid}", f"⚠️ Пополнение HTX: на кошельке {fmt(bal)} USDT в сети "
                                                   f"{NET_TITLES[net]}, но нет {NATIVE_COIN[net]} на газ.", every=6 * 3600)
                continue
            options.append((bal, net, token, dec))
    try:
        if APTOS_PRIVATE_KEY or EVM_PRIVATE_KEY:
            bal = D(await aptos_usdt_balance()) / D(10) ** 6
            if bal >= TOPUP_MIN:
                apt = await aptos_apt_balance()
                if apt < APTOS_MAX_GAS * 150:
                    _topup_say(f"на кошельке {fmt(bal)} USDT в сети Aptos, но мало APT на газ")
                    await note_once("topupgas:apt", f"⚠️ Пополнение HTX: на кошельке {fmt(bal)} USDT в сети Aptos, "
                                                    f"но APT на газ меньше {fmt(D(APTOS_MAX_GAS * 150) / D(10) ** 8)}.",
                                    every=6 * 3600)
                else:
                    options.append((bal, "apt", APTOS_USDT, 6))
    except Exception as e:
        _topup_say(f"сеть Aptos недоступна: {str(e)[:100]}")
        await note_once("topupnet:apt", f"⚠️ Пополнение HTX: сеть Aptos недоступна: <code>{e}</code>",
                        every=6 * 3600)
    if not options:
        _topup_say(f"на HTX {fmt(have)} USDT (< {fmt(need_level)}), но на кошельке нет USDT "
                   f"(от {fmt(TOPUP_MIN)}) с газом в сетях BNB / Arbitrum / Avalanche / Aptos")
        await note_once("topup_empty", f"ℹ️ На HTX {fmt(have)} USDT (меньше {fmt(need_level)}), "
                                       f"а на кошельке бота нет USDT в сетях BNB / Arbitrum / Avalanche / Aptos для пополнения.",
                        every=6 * 3600)
        return
    # Aptos бережём для BingX (там он избавляет от ожидания), если HTX целиком хватает и другой сети.
    spare = [o for o in options if o[1] != "apt" and o[0] >= need] if arb.get("bx_keep") else []
    bal, net, token, dec = max(spare or options, key=lambda o: o[0])
    amount = min(need, bal)
    amount = amount.quantize(D("0.01"), rounding=ROUND_DOWN)
    address, chain = await htx_usdt_deposit_address(net, token)
    if _stopping["on"]:
        return
    t_send = time.time()
    # Отметка — до отправки: если перевод ушёл, а ответ потерялся (сбой, таймаут ожидания
    # подтверждения), пауза не даст отправить ту же сумму второй раз.
    arb["topup_last"] = t_send
    arb["topup_hold_until"] = t_send + TOPUP_HOLD_AFTER_ERROR  # перезапуск посреди отправки — тоже пауза
    arb["topup_try"] = {"t": t_send, "net": net, "token": token, "dec": dec, "amount": str(amount), "bal": str(bal)}
    await save()
    try:
        if net == "apt":
            title = "Aptos"
            with sending("перевод USDT на HTX"):
                tx = await aptos_send_usdt(address, int(amount * D(10) ** dec))
            sent = amount
        else:
            title = NET_TITLES[net]
            with sending("перевод USDT на HTX"):
                tx, sent_raw = await evm_send_all(net, token, address, int(amount * D(10) ** dec))
            sent = D(sent_raw) / D(10) ** dec
    except Exception:
        # Перевод мог уйти, а сломалась только проверка подтверждения: 30 мин. не шлём снова —
        # за это время деньги дойдут до HTX и баланс там покажет, нужно ли ещё.
        arb["topup_hold_until"] = time.time() + TOPUP_HOLD_AFTER_ERROR
        await save()
        raise
    arb["topup_last"] = t_send
    arb.pop("topup_hold_until", None)
    arb.pop("topup_try", None)
    arb.setdefault("topup_wait", []).append({"t": t_send, "amount": str(sent), "tx": str(tx), "title": title})
    await save()
    _topup_say(f"перевёл {fmt(sent)} USDT ({title})")
    told = arb.setdefault("topup_told", {"t": 0, "n": 0, "usd": "0"})
    told["n"], told["usd"] = told["n"] + 1, str(D(told["usd"]) + sent)
    if time.time() - told["t"] >= TOPUP_TELL_SEC:
        many = f" (с прошлого сообщения — {told['n']} переводов на {fmt(D(told['usd']))} USDT)" if told["n"] > 1 else ""
        arb["topup_told"] = {"t": time.time(), "n": 0, "usd": "0"}
        await save()
        await notify(f"💵 Пополнил HTX: {fmt(sent)} USDT, сеть {title}{many}.\ntx: <code>{tx}</code>")


GATE_SWEEP_FLOOR = 10       # меньше не выводим: комиссия вывода съест заметную долю
GATE_SWEEP_KEEP = D(1)      # оставляем на Gate чуть-чуть USDT
SWEEP_RETRY = 120           # биржа прямо отказала (права ключа, адрес) — ничего не ушло, пробуем снова скоро
GATE_SWEEP_PAUSE = 30 * 60  # после вывода столько не выводим снова (деньги в пути)
ARB_USDT = "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9"  # USDT в Arbitrum One (Gate: ARBEVM)
RELAY_MIN = D(10)           # с промежуточного кошелька пересылаем от 10 USDT
gate_sweep_status = {"t": 0.0, "text": "ещё не проверял"}


_relay_apt_lock = asyncio.Lock()  # два перевода Aptos с одного кошелька разом взяли бы один номер


async def relay_aptos_step():
    """Aptos: промежуточный кошелёк → кошелёк бота, всё, что пришло с Bybit и BingX (дальше — пополнение HTX)."""
    from_by, from_bx = arb.get("by_sweep", True) and exchanges.BYBIT["key"], arb.get("bx_sweep", True) and exchanges.BINGX["key"]
    if not RELAY["key"] or not (from_by or from_bx or arb.get("bx_keep") or arb.get("gate_sweep")) or not arb["enabled"] or arb["dry_run"] \
            or not store["loaded"]:
        return
    keys, to = relay_aptos_keys(), aptos_keys()[2]
    if keys[2] == to:
        return
    raw = await aptos_usdt_balance(keys)
    raw -= int(bx_relay_hold("apt") * D(10) ** 6)  # бронь читаем после баланса: новая — тоже учтётся
    if D(raw) / D(10) ** 6 < RELAY_MIN:
        return
    if await aptos_apt_balance(keys) < APTOS_MAX_GAS * 150:
        await note_once("relay_apt_gas", f"⚠️ На промежуточном кошельке Aptos <code>{keys[2]}</code> лежит {fmt(D(raw) / D(10) ** 6)} USDT, "
                                         f"но мало APT на газ — пополни на 0.1 APT, и перешлю сам.", every=6 * 3600)
        return
    async with _relay_apt_lock:
        with sending("пересылка USDT в Aptos"):
            tx = await aptos_send_usdt(to, raw, keys)
    await notify(f"🔁 Переслал {fmt(D(raw) / D(10) ** 6)} USDT (Aptos) с <code>{keys[2]}</code> на кошелёк бота <code>{to}</code>.\n"
                 f"tx: <code>{tx}</code>")


async def relay_aptos_loop():
    while True:
        try:
            await relay_aptos_step()
        except Exception as e:
            print(f"[arb] пересылка Aptos: {_err(e)[:200]}", flush=True)
            if not _is_net_error(e):
                await note_once("relay_apt_err", f"⚠️ USDT в Aptos не переслал с промежуточного кошелька: <code>{html.escape(_err(e)[:200])}</code>\n"
                                                 f"Пробую дальше сам.", every=6 * 3600)
        await asyncio.sleep(60)


async def gate_aptos_way():
    """Адрес промежуточного кошелька в Aptos для вывода с Gate. Деньги не должны застрять: газ на обоих кошельках, депозит HTX открыт."""
    keys = relay_aptos_keys()
    if not keys or not re.fullmatch(r"0x[0-9a-f]{64}", keys[2]):
        raise ExchangeError("не задан ключ промежуточного кошелька")
    if min(await aptos_apt_balance(), await aptos_apt_balance(keys)) < APTOS_MAX_GAS * 150:
        raise ExchangeError("мало APT на газ")
    rows = await gate_req("GET", "/wallet/currency_chains", {"currency": "USDT"}, signed=False) or []
    c = next((x for x in rows if x.get("chain") == "APT"), None)
    if not c or any(int(c.get(k) or 0) for k in ("is_disabled", "is_withdraw_disabled")):
        raise ExchangeError("Gate закрыл вывод USDT в Aptos")
    if norm_contract(c.get("contract_address") or "") != norm_contract(APTOS_USDT):
        raise ExchangeError("на Gate другой контракт USDT в Aptos")
    st = await gate_req("GET", "/wallet/withdraw_status", {"currency": "USDT"}) or []
    fee = ((st[0] if st else {}).get("withdraw_fix_on_chains") or {}).get("APT")
    if fee is None or D(str(fee)) > 1:
        raise ExchangeError(f"комиссия Gate в Aptos {fee if fee is not None else 'неизвестна'}")
    await htx_usdt_deposit_address("apt", APTOS_USDT)
    return keys[2]


async def gate_sweep_step():
    """Цепочка USDT в Arbitrum: Gate / Bybit → промежуточный кошелёк → кошелёк бота (дальше — пополнение HTX)."""
    if not RELAY["acct"] or not (arb.get("gate_sweep") or arb.get("by_sweep", True) or arb.get("bx_keep")) or not arb["enabled"] or arb["dry_run"] \
            or not store["loaded"]:
        return
    net = await _evm_net_by_chain_id(42161, "Arbitrum One")
    relay, bot_addr = RELAY["acct"], evm_account(net).address
    # 1) Промежуточный кошелёк → кошелёк бота: всё, что пришло с Gate и Bybit.
    bal = D(await evm_balance(net, ARB_USDT, relay)) / D(10) ** 6
    bal -= bx_relay_hold(net)  # это идёт на BingX
    if bal >= RELAY_MIN:
        if not await relay_gas_fill(net, ARB_USDT, relay):
            await note_once("relay_gas", f"⚠️ На промежуточном кошельке <code>{relay.address}</code> {fmt(bal)} USDT, "
                                         f"но нет ETH в Arbitrum на газ — пополни на 1–2$.", every=6 * 3600)
        else:
            tx, sent = await evm_send_all(net, ARB_USDT, bot_addr, int(bal * D(10) ** 6), acct=relay)
            await notify(f"🔁 Переслал {fmt(D(sent) / D(10) ** 6)} USDT (Arbitrum) с <code>{relay.address}</code> на "
                         f"кошелёк бота <code>{bot_addr}</code>.\ntx: <code>{tx}</code>")
    # 2) Gate → промежуточный кошелёк, когда накопилось от порога.
    if not arb.get("gate_sweep"):
        return
    if time.time() - (arb.get("gate_sweep_last") or 0) < GATE_SWEEP_PAUSE:
        return
    free = await gate_free("USDT")
    amount = (free - GATE_SWEEP_KEEP).quantize(D("0.01"), rounding=ROUND_DOWN)
    if amount < D(str(arb.get("gate_sweep_min") or 700)):
        gate_sweep_status.update(t=time.time(), text=f"на Gate {fmt(free)} USDT — до порога ещё не накопилось")
        return
    apt = None
    if time.time() - (arb.get("gate_apt_bad") or 0) > DAILY:
        try:
            apt = await gate_aptos_way()
        except Exception as e:
            print(f"[arb] вывод с Gate: Aptos не подходит, вывожу в Arbitrum: {_err(e)[:200]}", flush=True)
    title, address = ("Aptos", apt) if apt else ("Arbitrum", relay.address)
    arb["gate_sweep_last"] = time.time()  # отметка до запроса: ответ мог потеряться, а вывод — уйти
    await save()
    try:
        res = await gate_req("POST", "/withdrawals", body={
            "currency": "USDT", "address": address, "amount": dstr(amount), "chain": "APT" if apt else "ARBEVM"})
    except ExchangeError as e:
        if not _is_net_error(e):
            if apt and re.search(r"address|whitelist", str(e), re.I):  # адреса Aptos нет в адресной книге — сутки через Arbitrum
                arb["gate_apt_bad"] = time.time()
                await note_once("gate_apt_bad", f"ℹ️ Gate не принял вывод USDT в Aptos: <code>{html.escape(_err(e)[:200])}</code>\nДобавь в адресную "
                                                f"книгу вывода Gate адрес (сеть Aptos):\n<code>{apt}</code>\nПока вывожу через Arbitrum.", every=DAILY)
                arb["gate_sweep_last"] = time.time() - GATE_SWEEP_PAUSE + SWEEP_RETRY
                await save()
                return
            arb["gate_sweep_last"] = time.time() - GATE_SWEEP_PAUSE + SWEEP_RETRY
            await save()
        raise
    gate_sweep_status.update(t=time.time(), text=f"вывел {fmt(amount)} USDT")
    await notify(f"💸 Вывел с Gate {fmt(amount)} USDT в сети {title} на <code>{address}</code> "
                 f"(id {html.escape(str((res or {}).get('id') or '?'))}). Дальше — на кошелёк бота и на HTX.")


BY_BOOK_ERR = "адресная книга Bybit: "
BY_FAILED = {"CancelByUser": "отменён", "Reject": "отклонён Bybit", "Fail": "не прошёл"}
by_sweep_status = {"t": 0.0, "text": "ещё не проверял"}


def _by_say(text):
    by_sweep_status.update(t=time.time(), text=text)


async def by_usdt_chain(title):
    """Сеть USDT на Bybit («Aptos» / «Arbitrum»): код, комиссия, минимум. Закрыт вывод или контракт не наш — ошибка."""
    rows = (await by_req("/v5/asset/coin/query-info", {"coin": "USDT"})).get("rows") or []
    names = lambda c: re.findall(r"[A-Z0-9]+", f"{c.get('chain')} {c.get('chainType')}".upper())
    want = {"Aptos": {"APTOS", "APT"}, "Arbitrum": {"ARBI", "ARBITRUM"}}[title]
    c = next((c for r in rows for c in r.get("chains") or [] if want & set(names(c)) and "NOVA" not in names(c)), None)
    if not c:
        raise ExchangeError(f"на Bybit нет вывода USDT в сети {title}")
    if str(c.get("chainWithdraw")) != "1" or c.get("withdrawFee") in (None, ""):
        raise ExchangeError(f"Bybit закрыл вывод USDT в сети {title}")
    ca = str(c.get("contractAddress") or "").lower()
    if ca and ca != (APTOS_USDT if title == "Aptos" else ARB_USDT.lower()):
        raise ExchangeError(f"на Bybit другой контракт USDT в {title} ({ca[:14]}…) — не вывожу")
    return {"chain": c["chain"], "fee": D(c["withdrawFee"]), "pct": D(c.get("withdrawPercentageFee") or 0),
            "min": D(c.get("withdrawMin") or 0)}


async def by_aptos_way():
    """Aptos: сеть Bybit и адрес промежуточного кошелька. Деньги не должны застрять: нужен APT на газ на обоих кошельках и
    открытый депозит HTX."""
    ch = await by_usdt_chain("Aptos")
    keys = relay_aptos_keys()
    if not keys:
        raise ExchangeError("не задан ключ промежуточного кошелька (/arb_key relay) — в Aptos не вывожу")
    if await aptos_apt_balance(keys) < APTOS_MAX_GAS * 150:
        await note_once("relay_apt_gas0", f"ℹ️ Bybit открыл вывод USDT в Aptos. Чтобы выводить там, пришли 0.1 APT на газ на промежуточный "
                                          f"кошелёк (сеть Aptos):\n<code>{keys[2]}</code>\nПока вывожу через Arbitrum.", every=DAILY)
        raise ExchangeError("на промежуточном кошельке в Aptos мало APT на газ — USDT застряли бы там")
    if await aptos_apt_balance() < APTOS_MAX_GAS * 150:
        raise ExchangeError(f"на кошельке бота в Aptos мало APT на газ (нужно от {fmt(D(APTOS_MAX_GAS * 150) / D(10) ** 8)}) — "
                            f"USDT застряли бы там")
    await htx_usdt_deposit_address("apt", APTOS_USDT)
    address = keys[2]
    if not re.fullmatch(r"0x[0-9a-f]{64}", address):
        raise ExchangeError("адрес промежуточного кошелька в Aptos неправильный — не вывожу")
    return ch, address


async def by_arb_way():
    """Arbitrum: сеть Bybit и адрес промежуточного кошелька (как у Gate: с него бот сам пересылает на свой кошелёк) —
    с теми же проверками (ETH на газ на обоих кошельках, депозит HTX открыт)."""
    if not RELAY["acct"]:
        raise ExchangeError("не задан ключ промежуточного кошелька (/arb_key relay) — в Arbitrum не вывожу")
    ch = await by_usdt_chain("Arbitrum")
    net = await _evm_net_by_chain_id(42161, "Arbitrum One")
    address = RELAY["acct"].address
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
        raise ExchangeError("адрес промежуточного кошелька неправильный — не вывожу")
    if not await relay_gas_fill(net, ARB_USDT, RELAY["acct"]):
        raise ExchangeError("на промежуточном кошельке в Arbitrum нет ETH на газ — USDT застряли бы там")
    if await evm_balance(net, None) <= 0:
        raise ExchangeError("на кошельке бота в Arbitrum нет ETH на газ — USDT застряли бы там")
    await htx_usdt_deposit_address(net, ARB_USDT)
    return ch, address


async def by_book_find(address, chain, title):
    """Адрес в адресной книге вывода Bybit: (запись для этой сети или None, что не так — простыми словами).
    Bybit сверяет адрес с книгой буква в букву вместе с сетью и меткой. Книга не прочиталась — (None, "")."""
    rows, cursor = [], ""
    try:
        for _ in range(10):
            r = await by_req("/v5/asset/withdraw/query-address", {"limit": 50, **({"cursor": cursor} if cursor else {})})
            rows += r.get("rows") or []
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("rows"):
                break
    except Exception as e:
        print(f"[arb] адресная книга Bybit не прочиталась: {_err(e)[:150]}", flush=True)
        return None, ""
    same = [x for x in rows if str(x.get("address") or "").lower() == address.lower()]
    print(f"[arb] адресная книга Bybit: записей {len(rows)}, с адресом …{address[-4:]}: "
          + (", ".join(f"{x.get('coin')}/{x.get('chain')}/метка {'есть' if x.get('tag') else 'нет'}/статус {x.get('status')}" for x in same) or "нет"), flush=True)
    here = [x for x in same if str(x.get("chain") or "").upper() == chain.upper() and str(x.get("coin") or "").upper() in ("USDT", "BASECOIN")]
    here.sort(key=lambda x: (str(x.get("status")) == "1", str(x.get("coin")).upper() != "USDT"))
    if here and str(here[0].get("status")) == "1":
        return here[0], f"адрес {address} добавлен недавно: Bybit первые 24 часа на новый адрес не выводит. Потом выведу сам"
    if here:
        return here[0], ""
    if same:
        nets = ", ".join(sorted({f"{'все монеты' if str(x.get('coin')).upper() == 'BASECOIN' else x.get('coin')} — {x.get('chain')}" for x in same}))
        return None, f"адрес {address} в адресной книге Bybit есть, но не для USDT в сети {title}. Сейчас он сохранён так: {nets}"
    return None, f"адреса {address} нет в адресной книге вывода Bybit"


async def by_sweep_step():
    """USDT с Bybit → кошелёк бота: весь остаток, когда накопилось от порога. Сеть — Aptos, а пока она закрыта — Arbitrum
    (от by_arb_min). Дальше — пополнение HTX."""
    if not exchanges.BYBIT["key"] or not arb.get("by_sweep", True) or not arb["enabled"] or arb["dry_run"] or not store["loaded"]:
        return
    w = arb.get("by_sweep_wd")
    if w:  # чем кончился прошлый вывод
        rows = (await by_req("/v5/asset/withdraw/query-record", {"withdrawID": w["id"], "coin": "USDT", "withdrawType": 2})).get("rows") or []
        st = str((rows[0] if rows else {}).get("status") or "")
        if st in BY_FAILED:
            arb.pop("by_sweep_wd")
            await save()
            await notify(f"⚠️ Вывод {fmt(D(w['amount']))} USDT с Bybit {BY_FAILED[st]} — деньги должны вернуться на Bybit. "
                         f"Посмотри причину в истории выводов Bybit.")
        elif st == "success" or time.time() - w["t"] > 86400:
            arb.pop("by_sweep_wd")
            await save()
        else:
            _by_say(f"вывод {fmt(D(w['amount']))} USDT в пути ({st or 'ещё не виден'})")
            if st == "MoreInformationRequired":
                await note_once("by_sweep_info", f"⚠️ Bybit просит дополнительные данные для вывода {fmt(D(w['amount']))} USDT — "
                                                 f"открой историю выводов на Bybit и заполни.", every=6 * 3600)
            return
    if time.time() < (arb.get("by_sweep_hold") or 0) or _stopping["on"]:
        return
    free = (await by_req("/v5/asset/withdraw/withdrawable-amount", {"coin": "USDT"})).get("withdrawableAmount") or {}
    can = lambda k: D(str((free.get(k) or {}).get("withdrawableAmount") or 0))
    uta, fund = can("UTA").quantize(D("0.01"), rounding=ROUND_DOWN), can("FUND")
    amount = (uta + fund).quantize(D("0.01"), rounding=ROUND_DOWN)
    if amount < max(D(str(arb.get("by_sweep_min") or 0)), D(GATE_SWEEP_FLOOR)):
        _by_say(f"можно вывести {fmt(amount)} USDT — до порога ещё не накопилось")
        return
    title = "Aptos"
    try:
        ch, address = await by_aptos_way()
    except ExchangeError as e:
        if _is_net_error(e):
            raise
        need = D(str(arb.get("by_arb_min") or 0))
        if need <= 0:
            raise
        if amount < need:
            _by_say(f"на Bybit {fmt(amount)} USDT. {_err(e)}. В сети Arbitrum вывожу от {fmt(need)}$ — коплю")
            return
        title = "Arbitrum"
        ch, address = await by_arb_way()
    fee = ch["fee"] + amount * ch["pct"]
    if amount < ch["min"] or fee > amount * D("0.02"):
        _by_say(f"{fmt(amount)} USDT: минимум Bybit {fmt(ch['min'])}, комиссия {fmt(fee)} — коплю")
        return
    saved, wrong = await by_book_find(address, ch["chain"], title)
    with sending("вывод USDT с Bybit"):
        if uta > 0:  # вывод — со счёта Funding: только с него видно, что уходит ровно эта сумма
            await by_req("/v5/asset/transfer/inter-transfer", body={
                "transferId": str(uuid.uuid4()), "coin": "USDT", "amount": dstr(uta),
                "fromAccountType": "UNIFIED", "toAccountType": "FUND"})
            await asyncio.sleep(2)
        arb["by_sweep_hold"] = time.time() + GATE_SWEEP_PAUSE  # до запроса: ответ мог потеряться, а вывод — уйти
        await save()
        try:
            r = await by_req("/v5/asset/withdraw/create", body={
                "coin": "USDT", "chain": ch["chain"], "address": saved["address"] if saved else address, "amount": dstr(amount),
                "forceChain": 1, **({"tag": saved["tag"]} if saved and saved.get("tag") else {}),
                "accountType": "FUND", "feeType": 1, "timestamp": int(time.time() * 1000), "requestId": uuid.uuid4().hex})
        except ExchangeError as e:
            if not _is_net_error(e):
                arb["by_sweep_hold"] = time.time() + SWEEP_RETRY
                await save()
                if wrong:
                    raise ExchangeError(f"{BY_BOOK_ERR}{wrong}") from e
            raise
        arb["by_sweep_wd"] = {"id": str(r["id"]), "amount": str(amount), "t": time.time()}
        await save()
    _by_say(f"вывел {fmt(amount)} USDT")
    await notify(f"💸 Вывел с Bybit {fmt(amount)} USDT в сети {title} на промежуточный кошелёк "
                 f"<code>{address}</code> (комиссия {fmt(fee)} USDT). Дальше — на кошелёк бота и на HTX, когда там меньше {fmt(D(str(arb.get('topup_usd') or 0)))} USDT.")


async def by_ways_check():
    """После запуска: открыт ли вывод USDT на Bybit и сохранены ли там адреса промежуточного кошелька — в журнал. Ничего не выводит."""
    if not exchanges.BYBIT["key"] or not RELAY["key"]:
        return
    for title, code, address in (("Aptos", "APTOS", relay_aptos_keys()[2]), ("Arbitrum", "ARBI", RELAY["acct"].address)):
        try:
            code, state = (await by_usdt_chain(title))["chain"], "вывод открыт"
        except ExchangeError as e:
            state = _err(e)[:120]
        saved, wrong = await by_book_find(address, code, title)
        print(f"[arb] Bybit → {title}: {state}; {wrong or ('адрес сохранён' if saved else 'книга не прочиталась')}", flush=True)


bx_sweep_status = {"t": 0.0, "text": "ещё не проверял"}
BX_SWEEP_EVERY = 120   # BingX строго ограничивает частоту запросов


def _bx_say(text):
    bx_sweep_status.update(t=time.time(), text=text)


async def bx_aptos_way():
    """Сеть USDT Aptos на BingX и адрес промежуточного кошелька — с теми же проверками, что у Bybit: газ, депозит HTX открыт."""
    nets = (await exchanges.nets_bingx(http())).get("USDT") or []
    ch = next((n for n in nets if {"APTOS", "APT"} & set(re.findall(r"[A-Z0-9]+", " ".join(str(x) for x in n.get("names") or []).upper()))), None)
    if not ch:
        raise ExchangeError("на BingX нет вывода USDT в сети Aptos")
    if not ch.get("withdraw") or ch.get("fee") is None:
        raise ExchangeError("BingX закрыл вывод USDT в сети Aptos")
    if ch.get("ca") and norm_contract(ch["ca"]) != norm_contract(APTOS_USDT):
        raise ExchangeError(f"на BingX другой контракт USDT в Aptos ({str(ch['ca'])[:14]}…) — не вывожу")
    keys = relay_aptos_keys()
    if not keys:
        raise ExchangeError("не задан ключ промежуточного кошелька (/arb_key relay)")
    if await aptos_apt_balance(keys) < APTOS_MAX_GAS * 150:
        raise ExchangeError(f"на кошельке {keys[2]} мало APT на газ — пополни на 0.1 APT")
    await htx_usdt_deposit_address("apt", APTOS_USDT)
    if not re.fullmatch(r"0x[0-9a-f]{64}", keys[2]):
        raise ExchangeError("адрес промежуточного кошелька в Aptos неправильный — не вывожу")
    prec = ch.get("prec")
    return {"net": ch.get("network") or ch["names"][0], "fee": D(str(ch["fee"])), "min": D(str(ch.get("min") or 0)),
            "step": step_of(min(int(prec), 6)) if str(prec or "").isdigit() else D("0.01"), "to": keys[2]}


BX_DEPOSIT_WAIT = "100437"  # BingX не выводит ничего, пока не подтвердится последний депозит


async def bx_sweep_step():
    """USDT с BingX → Aptos-кошелёк промежуточного: всё, когда накопилось от bx_sweep_min. Дальше — кошелёк бота и HTX."""
    if not exchanges.BINGX["key"] or not arb.get("bx_sweep", True) or not arb["enabled"] or arb["dry_run"] or not store["loaded"] or halted():
        return
    t = arb.get("bx_sweep_try")
    if t:  # на прошлый запрос ответа не было: ушёл он или нет, скажет история
        rows = await bx_withdrawals("USDT", t["t"] - 10)
        hit = next((r for r in rows if abs(D(str(r.get("amount") or 0)) - D(t["amount"])) <= D(t["amount"]) * D("0.02")), None)
        if hit:
            arb["bx_sweep_wd"] = {"id": str(hit.get("id")), "amount": t["amount"], "t": t["t"]}
        elif time.time() - t["t"] < 600:
            return
        arb.pop("bx_sweep_try")
        await save()
    w = arb.get("bx_sweep_wd")
    if w:
        rows = await bx_withdrawals("USDT", w["t"] - 600)
        rec = next((r for r in rows if str(r.get("id")) == w["id"]), {})
        st = int(rec["status"]) if str(rec.get("status") or "").isdigit() else None
        if st in BX_WD_FAIL:
            arb.pop("bx_sweep_wd")
            arb["bx_sweep_hold"] = time.time() + GATE_SWEEP_PAUSE
            await save()
            await notify(f"⚠️ Вывод {fmt(D(w['amount']))} USDT с BingX отклонён"
                         + (f": {html.escape(str(rec.get('info'))[:200])}" if rec.get("info") else "") + ". Деньги должны вернуться на BingX.")
            return
        if st in BX_WD_OK or time.time() - w["t"] > 86400:
            arb.pop("bx_sweep_wd")
            await save()
        else:
            _bx_say(f"вывод {fmt(D(w['amount']))} USDT в пути")
            return
    if time.time() < (arb.get("bx_sweep_hold") or 0) or _stopping["on"]:
        return
    if any(is_bx(d) and d.get("buying") for d in deals.values()):
        _bx_say("жду: на BingX сейчас идёт покупка")
        return
    low = max(D(str(arb.get("bx_sweep_min") or 0)), D(GATE_SWEEP_FLOOR))
    (spot, _), fund = await asyncio.gather(bx_balance("USDT"), bxs_fund("USDT"))
    over = spot + fund - D(str(arb.get("bx_keep") or 0))  # сколько держать на BingX, столько не трогаем
    if over < low:
        _bx_say(f"на BingX {fmt((spot + fund).quantize(D('0.01')))} USDT — до порога ещё не накопилось")
        return
    ch = await bx_aptos_way()
    if ch["fee"] > over * D("0.02"):
        _bx_say(f"комиссия вывода {fmt(ch['fee'])} USDT слишком большая — коплю")
        return
    # Деньги могут лежать и на споте, и на Fund (туда BingX уносит их, когда отклоняет вывод). Выводим с того счёта, где их больше:
    # переводить между счетами не надо — на это у ключа нужно отдельное право. Остальное уйдёт в следующий раз.
    have, wallet = (fund, 1) if fund > spot else (spot, 15)
    have = min(have, over)
    if _stopping["on"] or halted():
        return
    wid, err, amount = None, None, D(0)
    with sending("вывод USDT с BingX"):
        for x in (have, have - ch["fee"]):  # комиссия из суммы, а не принял — сверху
            amount = round_down(x, ch["step"])
            if amount < max(ch["min"], D(1)):
                continue
            arb["bx_sweep_try"] = {"t": time.time(), "amount": str(amount)}  # до запроса: ответ мог потеряться, а вывод — уйти
            await save()
            try:
                wid = await bx_withdraw("USDT", ch["net"], ch["to"], None, amount, wallet)
                break
            except ExchangeError as e:
                if _is_net_error(e):
                    raise
                arb.pop("bx_sweep_try")
                err = e
                if BX_DEPOSIT_WAIT in str(e):
                    break  # на BingX ещё не подтверждён чей-то депозит — вторая попытка не поможет
                await asyncio.sleep(1)
        if wid is None:
            wait = err is not None and BX_DEPOSIT_WAIT in str(err)
            arb["bx_sweep_hold"] = time.time() + (180 if wait else 600)
            await save()
            if wait:  # обычное дело, проходит само: в чат не пишем
                _bx_say("жду: BingX подтверждает последний депозит, потом выведу")
                print(f"[arb] вывод с BingX: {_err(err)[:150]} — повторю", flush=True)
                return
            raise err or ExchangeError("сумма меньше минимума вывода BingX")
        arb.pop("bx_sweep_try")
        arb["bx_sweep_wd"] = {"id": wid, "amount": str(amount), "t": time.time()}
        await save()
    _bx_say(f"вывел {fmt(amount)} USDT")
    await notify(f"💸 Вывел с BingX {fmt(amount)} USDT в сети Aptos на <code>{ch['to']}</code> (комиссия {fmt(ch['fee'])} USDT). "
                 f"Дальше — на кошелёк бота и на HTX, когда там меньше {fmt(D(str(arb.get('topup_usd') or 0)))} USDT.")


async def bx_sweep_loop():
    await asyncio.sleep(45)
    while True:
        try:
            await bx_sweep_step()
        except Exception as e:
            t = _err(e)
            _bx_say(f"ошибка: {t[:150]}")
            if not _is_net_error(e) and not _is_rate_limit(e):
                print(f"[arb] вывод с BingX: {t[:200]}", flush=True)
                hint = ("\nПроверь на BingX: у ключа есть право «Вывод», IP сервера в белом списке. Если BingX требует адрес в адресной книге, "
                        f"добавь: USDT, сеть Aptos\n{_relay_apt_text()}") if "withdraw" in t.lower() or "100" in t else ""
                await note_once("bx_sweep_err" + re.sub(r"\d{6,}|:", "#", t)[:80], f"⚠️ USDT с BingX не вывел: <code>{html.escape(t[:220])}</code>{hint}\n"
                                                                                f"Выключить: /arb_money bingx off", every=6 * 3600)
        await asyncio.sleep(BX_SWEEP_EVERY)


async def by_sweep_loop():
    await asyncio.sleep(20)
    try:
        await by_ways_check()
    except Exception as e:
        print(f"[arb] проверка вывода Bybit: {_err(e)[:150]}", flush=True)
    while True:
        try:
            await by_sweep_step()
        except Exception as e:
            t = _err(e)
            _by_say(f"ошибка: {t[:150]}")
            if not _is_net_error(e):
                print(f"[arb] вывод с Bybit: {t[:200]}", flush=True)
                hint = ""
                if t.startswith(BY_BOOK_ERR):
                    hint = ("" if "24 часа" in t else "\nДобавь на Bybit в адресную книгу вывода: монета USDT, эта же сеть, этот же адрес, без memo. "
                            "Дальше выведу сам.")
                elif "/withdraw" in t or "ключ" in t:
                    hint = (f"\nПроверь на Bybit: у ключа есть право «Вывод» (Wallet → Withdraw), IP сервера в белом списке, а в адресную "
                            f"книгу вывода добавлены адреса: {_relay_apt_text()} (сеть Aptos) и {_relay_addr_text()} (сеть Arbitrum One).")
                await note_once("by_sweep_err" + re.sub(r"\d{6,}|:", "#", t)[:80], f"⚠️ USDT с Bybit не вывел: <code>{html.escape(t[:220])}</code>{hint}\n"
                                                f"Выключить: /arb_money bybit off", every=6 * 3600)
        await asyncio.sleep(60)


def _relay_apt_text():
    """Адрес промежуточного кошелька в Aptos: на него USDT идут с Bybit."""
    try:
        return f"<code>{relay_aptos_keys()[2]}</code>"
    except Exception:
        return "промежуточный кошелёк не задан (/arb_key relay)"


def _relay_addr_text():
    """Адрес промежуточного кошелька: на него USDT идут в Arbitrum с Gate и Bybit."""
    return f"<code>{RELAY['acct'].address}</code>" if RELAY["acct"] else "промежуточный кошелёк не задан (/arb_key relay)"


def _money_text():
    gate_on = arb.get("gate_sweep") and RELAY["acct"]
    by_on = arb.get("by_sweep", True) and exchanges.BYBIT["key"]
    level = D(str(arb.get("topup_usd") or 0))
    st = lambda s: f"\n   <i>{html.escape(s['text'])}</i>" if s["t"] else ""
    return ("💸 <b>Движение USDT</b>\n"
            + (f"• <b>Gate</b>: вывожу, когда накопилось от <b>{arb.get('gate_sweep_min', 700):g}$</b> (Aptos, запасная — Arbitrum)" if gate_on else
               "• <b>Gate</b>: вывод выключен" + ("" if RELAY["acct"] else " — нет ключа промежуточного кошелька (/arb_key relay)"))
            + (st(gate_sweep_status) if gate_on else "")
            + (f"\n• <b>Bybit</b>: вывожу всё, когда накопилось от <b>{arb.get('by_sweep_min', 10):g}$</b> в Aptos"
               + (f", а пока он закрыт — в Arbitrum от <b>{arb.get('by_arb_min', 300):g}$</b>" if arb.get("by_arb_min", 300) else "") if by_on else
               "\n• <b>Bybit</b>: вывод выключен" + ("" if exchanges.BYBIT["key"] else " — нет ключа (/arb_key bybit)"))
            + (st(by_sweep_status) if by_on else "")
            + (f"\n• <b>BingX</b>: вывожу {'всё' if not arb.get('bx_keep') else 'лишнее'}, когда накопилось от <b>{arb.get('bx_sweep_min', 600):g}$</b>{' сверх того, что держу' if arb.get('bx_keep') else ''} (Aptos)" + st(bx_sweep_status)
               if arb.get("bx_sweep", True) and exchanges.BINGX["key"] else
               "\n• <b>BingX</b>: вывод выключен" + ("" if exchanges.BINGX["key"] else " — нет ключа (/arb_key bingx)"))
            + (f"\n• <b>BingX</b>: держу <b>{arb['bx_keep']:g}$</b> для покупок там — не хватает, перевожу: кошелёк бота → промежуточный → BingX, сначала Aptos (HTX — в первую очередь)" + st(bx_topup_status)
               if arb.get("bx_keep") and exchanges.BINGX["key"] else "")
            + (f"\n• <b>HTX</b>: держу <b>{fmt(level)}$</b> — перевожу с кошелька бота ровно столько, сколько не хватает"
               if level > 0 else "\n• <b>HTX</b>: пополнение выключено") + (st(topup_status) if level > 0 else "")
            + "\n\nИзменить:\n<code>/arb_money gate 700</code> · <code>/arb_money bybit 50</code> · <code>/arb_money bingx 600</code> · "
              "<code>/arb_money htx 1000</code>\nВыключить: <code>/arb_money bybit off</code> (так же gate, bingx, htx)"
            + f"\n\nBybit → Aptos: в адресную книгу вывода Bybit добавь адрес промежуточного кошелька (сеть Aptos), на нём нужно 0.1 APT на газ\n{_relay_apt_text()}"
            + f"\nBybit → Arbitrum: туда же адрес промежуточного кошелька (сеть Arbitrum One)\n{_relay_addr_text()}")


@router.message(Command("arb_money"))
async def cmd_money(message: types.Message, command: CommandObject):
    """/arb_money — пороги вывода USDT с Gate и Bybit и сколько держать на HTX."""
    if not await _guard(message):
        return
    args = (command.args or "").lower().replace("$", "").replace(",", ".").split()
    if not args:
        await message.answer(_money_text(), parse_mode="HTML")
        return
    where = {"gate": "gate", "bybit": "bybit", "bingx": "bingx", "htx": "htx", "huobi": "htx"}.get(args[0])
    try:
        v = args[1] if len(args) == 2 else ""
        n = None if v in ("on", "off") else float(v)
        if not where or (n is not None and not 0 <= n <= 1_000_000):
            raise ValueError
    except (ValueError, IndexError):
        await message.answer("Пример: <code>/arb_money gate 700</code> · <code>/arb_money bybit 50</code> · "
                             "<code>/arb_money htx 1000</code> · <code>/arb_money bybit off</code>", parse_mode="HTML")
        return
    note = ""
    if where == "htx":
        if v == "off" or n == 0:
            arb["topup_usd"] = 0.0
        elif n is not None:
            arb["topup_usd"] = n
        elif not arb.get("topup_usd"):
            note = "Напиши сумму: <code>/arb_money htx 1000</code>\n\n"
    else:
        on = {"gate": "gate_sweep", "bybit": "by_sweep", "bingx": "bx_sweep"}[where]
        low = on + "_min"
        arb[on] = not (v == "off" or n == 0)
        if n:
            arb[low] = max(n, float(GATE_SWEEP_FLOOR))
            if n < GATE_SWEEP_FLOOR:
                note = f"Меньше {GATE_SWEEP_FLOOR}$ не ставлю: комиссия съест заметную долю.\n\n"
    await save()
    await message.answer("✅ Готово\n\n" + note + _money_text(), parse_mode="HTML")


def _sweep_text():
    try:
        bot_addr = evm_account().address
    except Exception as e:
        bot_addr = f"не получил ({_err(e)[:60]})"
    relay = RELAY["acct"].address if RELAY["acct"] else None
    return (f"💸 <b>Цепочка USDT в Arbitrum</b>: {'✅ ВКЛ' if arb.get('gate_sweep') and relay else '⏸ выкл'}\n"
            f"1. Gate → <code>{relay or 'промежуточный кошелёк не задан — /arb_key relay КЛЮЧ'}</code>, когда на Gate "
            f"накопилось от {fmt(D(str(arb.get('gate_sweep_min') or 700)))} USDT\n"
            f"2. → кошелёк бота <code>{bot_addr}</code>\n"
            f"3. → HTX, когда там меньше {fmt(D(str(arb.get('topup_usd') or 0)))} USDT (/arb_set topup)\n"
            f"Нужно: у ключа Gate право на вывод, IP сервера в его белом списке, промежуточный кошелёк — в адресной "
            f"книге вывода Gate (Arbitrum One); на промежуточном кошельке немного ETH на газ. Только при /arb on.\n"
            f"/arb_set sweep on · off · 700")


async def gate_sweep_loop():
    while True:
        try:
            await gate_sweep_step()
        except Exception as e:
            print(f"[arb] gate sweep: {traceback.format_exc()}", flush=True)
            gate_sweep_status.update(t=time.time(), text=f"ошибка: {_err(e)[:150]}")
            if "/withdrawals" in str(e) and ("FORBIDDEN" in str(e) or "PERMISSION" in str(e).upper()):
                why = "у ключа Gate нет права на вывод или IP сервера не в белом списке"
            elif "/withdrawals" in str(e) and "address" in str(e).lower():
                why = "адреса промежуточного кошелька нет в адресной книге вывода Gate (сеть Arbitrum One)"
            else:
                why = "смотри текст ошибки"
            await note_once("gate_sweep_err", f"⚠️ Цепочка USDT Gate → кошелёк не прошла: "
                                              f"<code>{html.escape(_err(e)[:200])}</code>\nВероятно, {why}. "
                                              f"Выключить: /arb_set sweep off", every=6 * 3600)
        await asyncio.sleep(60)  # и Gate, и промежуточный кошелёк — раз в минуту


CAP_EVERY = 600         # USDT на HTX и Gate — раз в 10 мин.
CAP_FULL_EVERY = 3600   # весь капитал (кошельки, промежуточный) — раз в час


async def capital_log_loop():
    """Капитал в данные для анализа: где лежат деньги и сколько их свободно для покупки."""
    last_full = 0.0
    while True:
        await asyncio.sleep(CAP_EVERY)
        if not (HTX_API_KEY and HTX_API_SECRET):
            continue
        try:
            row = {"deals": {c: ("b" if d.get("buying") else "s") for c, d in deals.items()}}
            try:
                f, z = await htx_balance("usdt")
                row.update(htx_free=float(f), htx_frozen=float(z))
            except Exception as e:
                row["htx_err"] = _err(e)[:80]
            try:
                row["gate"] = float(await gate_total("USDT"))
            except Exception as e:
                row["gate_err"] = _err(e)[:80]
            if time.time() - last_full >= CAP_FULL_EVERY:
                last_full = time.time()
                total, parts, errs = await day_read()
                row.update(total=float(total), parts={k: float(v) for k, v in parts}, errs=errs or None)
            datalog.log.add("cap", row)
        except Exception as e:
            print(f"[datalog] капитал: {type(e).__name__} {e}", flush=True)


bx_topup_status = {"t": 0.0, "text": "ещё не проверял"}
BX_TOPUP_LATE = 30 * 60


def _bxt_say(text):
    bx_topup_status.update(t=time.time(), text=text)


def bx_relay_hold(net):
    """Сколько USDT на промежуточном кошельке ждёт отправки на BingX: эти деньги назад на кошелёк бота не пересылаем."""
    w = arb.get("bx_topup_wait") or {}
    return D(w["amount"]) if w.get("hop") and w["net"] == net and not w["tx"] else D(0)


async def _relay_nonce(net):
    """Сколько переводов уже отправил промежуточный кошелёк."""
    if net != "apt":
        return int(await rpc(net, "eth_getTransactionCount", [RELAY["acct"].address, "pending"]), 16)
    return int((await aptos_req("GET", f"/accounts/{relay_aptos_keys()[2]}"))["sequence_number"])


async def _relay_usdt(net):
    return D(await (aptos_usdt_balance(relay_aptos_keys()) if net == "apt" else evm_balance(net, ARB_USDT, RELAY["acct"]))) / D(10) ** 6


async def _bx_topup_waiting():
    """Прошлый перевод на BingX ещё не зачислен (по истории депозитов BingX). Не узнали — считаем, что да."""
    w = arb.get("bx_topup_wait")
    if not w:
        return False
    r = await bx_req("/openApi/api/v3/capital/deposit/hisrec", {"coin": "USDT", "startTime": int((w["t"] - 3600) * 1000), "limit": 1000})
    for x in (r.get("data") or r.get("list") or []) if isinstance(r, dict) else r or []:
        if str(x.get("status")) not in ("1", "6"):
            continue
        tx = _tx_norm(x.get("txId"))
        # Хеш известен с обеих сторон — сверяем его; иначе та же сумма, пришедшая после отправки.
        if tx == _tx_norm(w["tx"]) if tx and w["tx"] else D(str(x.get("amount") or 0)) == D(w["amount"]) and _bx_ts(x.get("insertTime")) >= w["t"] - 60:
            arb.pop("bx_topup_wait")
            arb.setdefault("bx_topup_ok", {})[w["net"]] = time.time()  # путь проверен: дальше — всю сумму сразу
            await save()
            return False
    # Отправка оборвалась ошибкой: ушла ли она, видно по счётчику переводов кошелька (баланс мог измениться и от чужих денег).
    if not w["tx"] and w.get("nonce") is not None and time.time() - w["t"] > BX_TOPUP_LATE and await _relay_nonce(w["net"]) == w["nonce"]:
        w.update(hop=1, t=time.time())  # не ушла: деньги ещё на промежуточном кошельке — отправим оттуда снова
        await save()
        return False
    _bxt_say(f"BingX ещё не зачислил перевод {fmt(D(w['amount']))} USDT ({_ago(w['t'])} назад) — новых не шлю")
    if time.time() - w["t"] > BX_TOPUP_LATE:
        await note_once("bx_topup_late", f"⏳ BingX не зачисляет перевод {fmt(D(w['amount']))} USDT, отправлен {_ago(w['t'])} назад. Новых не делаю, "
                                         f"пока не зачислит." + (f"\ntx: <code>{html.escape(w['tx'])}</code>" if w["tx"] else "")
                        + "\nСнять ожидание: поставь «Держать на BingX» 0, потом снова свою сумму.", every=6 * 3600)
    return True


async def _bx_topup_ways():
    """Где на кошельке бота есть USDT, который можно отправить на BingX через промежуточный: [(сумма, сеть, сеть BingX)].
    Только Arbitrum и Aptos: там застрявшее на промежуточном бот сам возвращает на свой кошелёк."""
    out = []
    try:
        net = await _evm_net_by_chain_id(42161, "Arbitrum One")
        bal = D(await evm_balance(net, ARB_USDT)) / D(10) ** 6
        if relay_for(net) and bal >= TOPUP_MIN:
            out.append((bal, net, await _bx_topup_net(net)))
    except Exception as e:
        print(f"[arb] пополнение BingX: Arbitrum недоступен: {_err(e)[:120]}", flush=True)
    try:
        keys = relay_aptos_keys()
        if keys and keys[2] != aptos_keys()[2]:
            bal = D(await aptos_usdt_balance()) / D(10) ** 6
            if bal >= TOPUP_MIN and min(await aptos_apt_balance(), await aptos_apt_balance(keys)) >= APTOS_MAX_GAS * 150:
                out.append((bal, "apt", await _bx_topup_net("apt")))
    except Exception as e:
        print(f"[arb] пополнение BingX: Aptos недоступен: {_err(e)[:120]}", flush=True)
        if "открой один раз" in str(e):
            await note_once("bx_topup_apt", f"ℹ️ {html.escape(_err(e)[:250])}. Пока пополняю BingX через Arbitrum.", every=DAILY)
    return [o for o in out if o[2]]


async def _bx_usdt_net(net):
    """Сеть USDT на BingX с открытым депозитом и нашим контрактом; None — такой сейчас нет."""
    for n in await bxs_networks("USDT"):
        ca = norm_contract(n["contract"]) if n["contract"] else ""
        if not n["deposit_ok"]:
            continue
        if net != "apt" and ca == norm_contract(ARB_USDT):
            return n
        if net == "apt" and {"APTOS", "APT"} & set(re.findall(r"[A-Z0-9]+", f"{n['chain']} {n['name']}".upper())) and ca in ("", norm_contract(APTOS_USDT)):
            return n
    return None


async def _bx_topup_net(net):
    """Сеть, куда можно отправить прямо сейчас: депозит открыт и адрес BingX даёт."""
    n = await _bx_usdt_net(net)
    if n:
        await _bx_usdt_address(net, n)
    return n


async def _bx_usdt_address(net, n):
    address, memo = await bxs_deposit_address("USDT", n)
    if memo or not re.fullmatch(r"0x[0-9a-fA-F]{64}" if net == "apt" else r"0x[0-9a-fA-F]{40}", address):
        raise ExchangeError("BingX дал неподходящий адрес депозита USDT — не шлю")
    return address


async def _bx_topup_forward():
    """Второй шаг пополнения: промежуточный кошелёк → BingX."""
    w = arb["bx_topup_wait"]
    net, amount, title = w["net"], D(w["amount"]), "Aptos" if w["net"] == "apt" else NET_TITLES[w["net"]]
    if time.time() - w["t"] > BX_TOPUP_LATE:  # не дошло или BingX не принимает — бронь снимаем, деньги бот вернёт на свой кошелёк
        arb.pop("bx_topup_wait")
        await save()
        return await note_once("bx_topup_back", f"⚠️ {fmt(amount)} USDT ({title}) для BingX за полчаса не отправил с промежуточного кошелька — "
                                                f"верну на кошелёк бота и попробую снова.", every=6 * 3600)
    if await _relay_usdt(net) < amount:
        return _bxt_say(f"жду {fmt(amount)} USDT на промежуточном кошельке ({title})")
    n = await _bx_usdt_net(net)
    if not n:
        return _bxt_say(f"BingX закрыл депозит USDT в сети {title} — жду")
    address = await _bx_usdt_address(net, n)
    if net != "apt" and not await relay_gas_fill(net, ARB_USDT, RELAY["acct"]):
        return _bxt_say(f"на промежуточном кошельке нет газа ({title})")
    nonce = await _relay_nonce(net)
    if _stopping["on"] or halted() or arb.get("bx_topup_wait") is not w:  # пока проверяли, пополнение выключили
        return
    w.update(hop=2, t=time.time(), nonce=nonce)  # запись — до отправки: ответ мог потеряться, а деньги уйти
    await save()
    with sending("перевод USDT на BingX"):
        if net == "apt":
            async with _relay_apt_lock:
                tx = await aptos_send_usdt(address, int(amount * D(10) ** 6), relay_aptos_keys())
        else:
            tx, _ = await evm_send_all(net, ARB_USDT, address, int(amount * D(10) ** 6), RELAY["acct"])
    w["tx"] = str(tx)
    await save()
    _bxt_say(f"перевёл {fmt(amount)} USDT ({title})")
    await notify(f"💵 Пополнил BingX: {fmt(amount)} USDT, сеть {title}, через промежуточный кошелёк"
                 + (" — пробный перевод. Зачислят — отправлю остальное" if w.get("trial") else "") + f".\ntx: <code>{w['tx']}</code>")


async def bx_topup_step():
    """USDT на BingX меньше bx_keep — переводим недостающее: кошелёк бота → промежуточный → BingX. HTX — первая: пока не хватает там, на BingX не шлём."""
    keep = D(str(arb.get("bx_keep") or 0))
    if keep <= 0 or not exchanges.BINGX["key"] or not store["loaded"] or not arb["enabled"] or arb["dry_run"] or halted() or _stopping["on"]:
        return
    if (arb.get("bx_topup_wait") or {}).get("hop") == 1:
        return await _bx_topup_forward()
    if arb.get("bx_sweep_try") or arb.get("bx_sweep_wd"):
        return _bxt_say("жду: с BingX идёт вывод")
    if await _bx_topup_waiting() or arb.get("bx_topup_wait"):
        return
    if not RELAY["acct"]:
        return _bxt_say("не задан ключ промежуточного кошелька (/arb_key relay)")
    (spot, locked), fund = await asyncio.gather(bx_balance("USDT"), bxs_fund("USDT"))
    if await bx_sell_blocked():
        return _bxt_say("у ключа BingX нет права Universal Transfer: пополнение легло бы на Fund, покупать с него нельзя")
    if fund >= 1:  # депозиты падают на Fund, а покупаем со спота
        await _bx_fund_to_spot("USDT", round_down(fund, D("0.01")))
    have = spot + locked + fund
    need, least = keep - have, max(TOPUP_MIN, min(TOPUP_SEND, keep / 2))
    if need < least:
        return _bxt_say(f"на BingX {fmt(have.quantize(D('0.01')))} USDT" + (f" — не хватает {fmt(need.quantize(D('0.01')))}, переведу, когда наберётся "
                                                                       f"{fmt(least)}" if need > 0 else " — пополнять не нужно"))
    if any(is_bx(d) and d.get("buying") for d in deals.values()):
        return _bxt_say("жду: на BingX сейчас идёт покупка")
    level = D(str(arb.get("topup_usd") or 0))
    if arb.get("topup_try") or time.time() < (arb.get("topup_hold_until") or 0):
        return _bxt_say("жду: не подтвердился перевод на HTX")  # он сверяется по кошельку — второй перевод его запутал бы
    if level > 0:
        free, frozen = await htx_balance("usdt")
        short = level - free - frozen - sum((D(w["amount"]) for w in arb.get("topup_wait") or []), D(0))
        if short >= max(TOPUP_MIN, min(TOPUP_SEND, level / 2)):
            return _bxt_say(f"на BingX не хватает {fmt(need.quantize(D('0.01')))} USDT, но сначала пополняю HTX")
    ways = await _bx_topup_ways()
    if not ways:
        return _bxt_say(f"на BingX не хватает {fmt(need.quantize(D('0.01')))} USDT, а на кошельке бота свободных нет (Arbitrum / Aptos)")
    # Сначала Aptos: после депозита в Arbitrum BingX минут 20 не даёт ничего выводить, и купленные монеты ждали бы.
    bal, net, n = max(ways, key=lambda o: (o[1] == "apt", o[0]))
    if net != "apt" and any(is_bx(d) and _dd(d, "unw_qty") > 0 for d in deals.values()):
        return _bxt_say("жду: сначала выведу с BingX купленные монеты — депозит в Arbitrum задержал бы вывод")
    first = net not in (arb.get("bx_topup_ok") or {})
    least = max(TOPUP_MIN, D(n["dep_min"]))
    amount = round_down(min(need, bal, least if first else need), D("0.01"))  # новая сеть — сначала пробный перевод
    if amount < least:
        return _bxt_say(f"на кошельке бота {fmt(bal)} USDT — меньше минимума BingX")
    if net != "apt" and not await relay_gas_fill(net, ARB_USDT, RELAY["acct"]):
        return _bxt_say("на промежуточном кошельке нет газа (ETH в Arbitrum), и у бота его не хватает")
    if _stopping["on"] or halted() or not arb.get("bx_keep"):
        return
    # Запись — до отправки. Оборвётся — ждём деньги на промежуточном кошельке; не придут за полчаса — начнём заново.
    w = arb["bx_topup_wait"] = {"hop": 1, "t": time.time(), "amount": str(amount), "tx": "", "net": net, "trial": bool(first and need > amount)}
    await save()
    with sending("перевод USDT на промежуточный кошелёк"):
        if net == "apt":
            await aptos_send_usdt(relay_aptos_keys()[2], int(amount * D(10) ** 6))
        else:
            _, raw = await evm_send_all(net, ARB_USDT, RELAY["acct"].address, int(amount * D(10) ** 6))
            w["amount"] = str(D(raw) / D(10) ** 6)
    await save()
    if arb.get("bx_topup_wait") is w:
        await _bx_topup_forward()


async def topup_loop():
    while True:
        try:
            await topup_step()
        except Exception as e:
            print(f"[arb] topup: {traceback.format_exc()}", flush=True)
            _topup_say(f"ошибка: {str(e)[:150]}")
            await note_once("topup_err", f"⚠️ Пополнение HTX с кошелька: ошибка <code>{e}</code>", every=1800)
        try:  # здесь же, по очереди: оба пополнения тратят один кошелёк
            await bx_topup_step()
        except Exception as e:
            _bxt_say(f"ошибка: {_err(e)[:150]}")
            if not _is_net_error(e) and not _is_rate_limit(e):
                print(f"[arb] пополнение BingX: {_err(e)[:200]}", flush=True)
                await note_once("bx_topup_err", f"⚠️ BingX не пополнил: <code>{html.escape(_err(e)[:200])}</code>", every=6 * 3600)
        await asyncio.sleep(60)


def _store_warning():
    if store["loaded"]:
        return None
    return (f"⚠️ <b>Данные бота не прочитаны</b>: <code>{html.escape(store['err'] or '?')}</code>\n"
            f"Список монет, ключи и сделки неизвестны. Новых сделок не начинаю и ничего не сохраняю, "
            f"чтобы не затереть данные; пробую прочитать раз в минуту.\nПеренести данные из Upstash файлом: /upload")


async def _reload_loop():
    while True:
        await asyncio.sleep(60)
        if await load():
            await notify(f"✅ Данные прочитаны "
                         f"(монет: {len(arb['coins'])}, сделок: {len(deals)}) — продолжаю.")
            await _resume()
            return


async def start():
    """Восстанавливает состояние и запускает фоновые задачи. Возвращает их список."""
    loaded = await load()
    tasks = [asyncio.create_task(spam_loop()), asyncio.create_task(engine_loop()),
             asyncio.create_task(topup_loop()), asyncio.create_task(track_assets_loop()),
             asyncio.create_task(gate_sweep_loop()), asyncio.create_task(relay_aptos_loop()), asyncio.create_task(bx_sweep_loop()), asyncio.create_task(left_loop()), asyncio.create_task(telos_lost_loop()), asyncio.create_task(hold_loop()), asyncio.create_task(by_sweep_loop()), asyncio.create_task(datalog.log.loop()),
             asyncio.create_task(capital_log_loop()), asyncio.create_task(unsettled_loop()),
             asyncio.create_task(server_sub_loop()), asyncio.create_task(carry_remind_loop()),
             asyncio.create_task(carry_sell_loop()), asyncio.create_task(card_loop()), asyncio.create_task(stats_loop()),
             asyncio.create_task(amb_guard_loop())]
    if loaded:
        tasks += await _resume()
    else:
        await notify(_store_warning())
        tasks.append(asyncio.create_task(_reload_loop()))
    return tasks


async def _resume():
    """Продолжает сделки и аварийные продажи, прочитанные из Upstash."""
    tasks = []
    for coin, d in list(deals.items()):
        if d.get("v") == 2:
            # Сделка начата, когда продавали на MEXC: дальше по ней бот не ведёт.
            await notify(f"⚠️ Сделка <b>{coin}</b> начата ещё при MEXC — бот её отпускает. Проверь вручную: "
                         f"монеты на HTX бот заберёт со следующей сделкой по {coin}, а то, что ушло на кошелёк "
                         f"или MEXC, — разбери сам (с MEXC можно только вывести).")
            deals.pop(coin)
            continue
        if d.get("v") != 3:
            await notify(f"⚠️ Незавершённая сделка <b>{coin}</b> из прошлой версии бота сброшена — "
                         f"проверь HTX/кошелёк/Gate вручную.")
            deals.pop(coin)
            continue
        if d.get("card_id"):  # о мелкой сделке в чат не писали — и о перезапуске не пишем
            await note_once(f"resume:{d.get('id')}", f"♻️ Бот перезапущен посреди сделки <b>{coin}</b> — продолжаю.",
                            every=DAILY)  # об одной сделке — раз, сколько бы обновлений за это время ни вышло
        tasks.append(spawn(run_deal(d)))
    await save()
    for r in list(rescues):
        tasks.append(spawn(run_rescue(r)))
    return tasks


# ================= ПОДПИСКА СЕРВЕРА (Hostinger) =================
# За 3, 2, 1 день и в день окончания — напоминание в чат с кнопками «Продлил на месяц» / «Другая дата».
# С ключом API Hostinger (/server key …) бот раз в час сам смотрит дату окончания подписки VPS
# (GET /api/billing/v1/subscriptions → expires_at): оплатил — дата сдвинулась — пишет и напоминания снимает.
SERVER_EXPIRY_DEFAULT = "2027-01-20"
SERVER_NAME = "srv2292963.hstgr.cloud"
SERVER_REMIND_DAYS = (3, 2, 1, 0)
HOSTINGER_SUBS_URL = "https://developers.hostinger.com/api/billing/v1/subscriptions"
_hostinger = {"token": os.environ.get("HOSTINGER_API_TOKEN"), "loaded": False, "err": None, "seen": None}
_MSK = datetime.timezone(datetime.timedelta(hours=3))


def server_expiry():
    try:
        return datetime.date.fromisoformat(str(arb.get("server_expiry") or SERVER_EXPIRY_DEFAULT))
    except ValueError:
        return datetime.date.fromisoformat(SERVER_EXPIRY_DEFAULT)


def _today_msk():
    return datetime.datetime.now(_MSK).date()


def _add_month(d):
    y, m = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
    for day in (d.day, 30, 29, 28):
        try:
            return datetime.date(y, m, day)
        except ValueError:
            continue


def _parse_date(text):
    t = text.strip()
    for fmt_ in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y", "%d/%m/%Y"):
        try:
            return datetime.datetime.strptime(t, fmt_).date()
        except ValueError:
            continue
    return None


async def _hostinger_token():
    if not _hostinger["loaded"]:
        _hostinger["loaded"] = True
        if not _hostinger["token"] and ctx.redis:
            try:
                raw = await ctx.redis("GET", "arb:hostinger_key")
                if isinstance(raw, str) and raw.strip():
                    _hostinger["token"] = raw.strip()
            except Exception:
                _hostinger["loaded"] = False  # Upstash не ответил — попробуем в следующий раз
    return _hostinger["token"]


async def hostinger_expiry(token=None):
    """Дата окончания подписки VPS по API Hostinger (по МСК) или None (ключа нет / VPS не нашёлся)."""
    token = token or await _hostinger_token()
    if not token:
        return None
    async with http().get(HOSTINGER_SUBS_URL, timeout=TIMEOUT,
                          headers={"Authorization": f"Bearer {token}", "Accept": "application/json"}) as r:
        data = await r.json(content_type=None)
        if r.status != 200:
            raise ExchangeError(f"Hostinger API: HTTP {r.status} {str(data)[:150]}")
    items = data if isinstance(data, list) else (data or {}).get("data") or []
    vps = [x for x in items if isinstance(x, dict) and re.search(r"vps|kvm", str(x.get("name") or ""), re.I)]
    dates = []
    for x in vps or [x for x in items if isinstance(x, dict)]:
        if str(x.get("status") or "").lower() in ("cancelled", "canceled", "expired", "terminated"):
            continue
        raw = x.get("expires_at") or x.get("next_billing_at")
        if raw:
            try:
                dt = datetime.datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                dates.append(dt.astimezone(_MSK).date())
            except ValueError:
                pass
    return max(dates) if dates else None


def _server_kb():
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Продлил на месяц", callback_data="srvpaid"),
        InlineKeyboardButton(text="📅 Другая дата", callback_data="srvdate")]])


async def server_sub_check():
    exp = server_expiry()
    try:
        api = await hostinger_expiry()
        _hostinger["err"] = None
        if api:
            _hostinger["seen"] = api.isoformat()
    except Exception as e:
        api, _hostinger["err"] = None, _err(e)[:150]
    if api and api > exp:
        reminded = any(k.startswith(exp.isoformat()) for k in arb.get("server_reminded") or [])
        arb["server_expiry"] = api.isoformat()
        await save()
        if reminded:
            await notify(f"✅ Вижу оплату сервера: подписка Hostinger продлена до <b>{api:%d.%m.%Y}</b> — "
                         f"напоминания убрал.")
        exp = api
    days = (exp - _today_msk()).days
    if days not in SERVER_REMIND_DAYS:
        return
    key = f"{exp.isoformat()}:{days}"
    rem = arb.setdefault("server_reminded", [])
    if key in rem:
        return
    rem.append(key)
    del rem[:-20]
    await save()
    when = "<b>сегодня</b>" if days == 0 else f"через <b>{days} дн.</b>"
    await notify(f"🖥 Подписка на сервер ({SERVER_NAME}, Hostinger) заканчивается {when} — "
                 f"<b>{exp:%d.%m.%Y}</b>.\nПродли: hpanel.hostinger.com → VPS → Renew. Не продлишь — сервер "
                 f"выключат, и все боты на нём остановятся."
                 + ("\nОплату увижу сам (ключ Hostinger задан) — или нажми кнопку." if await _hostinger_token()
                    else "\nПосле оплаты нажми кнопку ниже."), kb=_server_kb())


async def server_sub_loop():
    await asyncio.sleep(90)
    while True:
        try:
            await server_sub_check()
        except Exception as e:
            print(f"[arb] подписка сервера: {_err(e)[:200]}", flush=True)
        await asyncio.sleep(3600)


@router.callback_query(F.data == "srvpaid")
async def cb_server_paid(callback: types.CallbackQuery):
    if not _is_admin(callback.from_user.id):
        await callback.answer("Нет доступа")
        return
    exp = server_expiry()
    if (exp - _today_msk()).days > 7:
        await _alert(callback, f"Уже отмечено: сервер оплачен до {exp:%d.%m.%Y}.")
        return
    new = _add_month(exp)
    arb["server_expiry"] = new.isoformat()
    await save()
    await callback.answer("✅ Записал")
    try:
        await callback.message.edit_text(f"✅ Сервер продлён до <b>{new:%d.%m.%Y}</b> — напоминания убрал. "
                                         f"Дата не та — /server ДД.ММ.ГГГГ", parse_mode="HTML")
    except Exception:
        await notify(f"✅ Сервер продлён до <b>{new:%d.%m.%Y}</b> — напоминания убрал.")


@router.callback_query(F.data == "srvdate")
async def cb_server_date(callback: types.CallbackQuery):
    await _alert(callback, "Напиши /server и дату окончания из hPanel, например: /server 20.02.2027")


@router.message(Command("server"))
async def cmd_server(message: types.Message, command: CommandObject):
    """/server — когда заканчивается подписка на сервер; /server 20.02.2027 — новая дата;
    /server key ТОКЕН — ключ API Hostinger: бот сам видит продление (сообщение с ключом удаляется)."""
    if not await _guard(message):
        return
    args = (command.args or "").split()
    if len(args) == 2 and args[0].lower() == "key":
        try:
            await message.delete()
            gone = "сообщение с ключом удалил"
        except Exception:
            gone = "⚠️ сообщение с ключом удалить не смог — удали его сам"
        if args[1].lower() == "off":
            _hostinger["token"] = None
            if ctx.redis:
                await ctx.redis("DEL", "arb:hostinger_key")
            await message.answer("Ключ Hostinger убрал — дату буду брать только из /server и кнопок.")
            return
        try:
            api = await hostinger_expiry(args[1])
        except Exception as e:
            await message.answer(f"❌ Hostinger этот ключ не принял: <code>{html.escape(_err(e)[:200])}</code> ({gone}).",
                                 parse_mode="HTML")
            return
        _hostinger["token"], _hostinger["loaded"] = args[1], True
        saved = "сохранён"
        if ctx.redis:
            try:
                await ctx.redis("SET", "arb:hostinger_key", args[1])
            except Exception as e:
                saved = f"⚠️ не сохранился ({html.escape(_err(e)[:80])}) — после перезапуска задай снова"
        if api:
            arb["server_expiry"] = api.isoformat()
            await save()
        await message.answer(f"✅ Ключ Hostinger работает ({saved}; {gone}). "
                             + (f"Подписка VPS — до <b>{api:%d.%m.%Y}</b>; продление увижу сам." if api
                                else "Но подписку VPS в ответе не нашёл — дату задай вручную: /server ДД.ММ.ГГГГ"),
                             parse_mode="HTML")
        return
    if args:
        d = _parse_date(args[0])
        if not d:
            await message.answer("Не понял дату. Пример: /server 20.02.2027")
            return
        arb["server_expiry"] = d.isoformat()
        await save()
        await message.answer(f"✅ Записал: сервер оплачен до <b>{d:%d.%m.%Y}</b>. Напомню за 3, 2 и 1 день.",
                             parse_mode="HTML")
        return
    exp = server_expiry()
    tok = await _hostinger_token()
    auto = ("✅ сам проверяю по API Hostinger раз в час" + (f" (там: до {_hostinger['seen']})" if _hostinger["seen"] else "")
            + (f" — ⚠️ последняя проверка: {html.escape(_hostinger['err'])}" if _hostinger["err"] else "")) if tok else \
        "❔ не задан — продление отмечай кнопкой; чтобы видел сам: /server key ТОКЕН (hPanel → профиль → API)"
    await message.answer(f"🖥 Сервер <code>{SERVER_NAME}</code> (Hostinger) оплачен до <b>{exp:%d.%m.%Y}</b> — "
                         f"осталось {(exp - _today_msk()).days} дн.\nНапоминания: за 3, 2, 1 день и в последний день.\n"
                         f"Ключ Hostinger: {auto}\nДругая дата: /server ДД.ММ.ГГГГ", parse_mode="HTML")


# ---------- купить на HTX и не выводить (/arb_hold) ----------
#
# TLOS: на HTX это Telos Zero, на BingX — Telos EVM, общей сети нет, поэтому через мост монеты переводит человек. Бот только
# покупает на HTX, когда на BingX за монету чистыми дают на заданный % больше, и пишет, сколько купил. Больше, чем BingX
# сейчас купит с этим %, не берёт: уже купленное за сутки (минус проданное на BingX) из её стакана вычитает.

HOLD_EVERY = 3
HOLD_TELL_SEC = 60       # покупки подряд — одним сообщением не чаще
HOLD_KEEP_SEC = 86400
_hold_sold = {}          # монета → (когда смотрели, сколько продано на BingX за сутки)
_hold_why = {}           # монета → что сейчас (для /arb_hold)


def hold_plan(asks, bids, need_pct, held, usdt):
    """Сколько взять: (монет, $, цена последнего продавца). Покупаем, пока цена BingX выше цены HTX на need_pct."""
    bids, skip = [list(x) for x in bids], held
    while bids and skip > 0:
        took = min(bids[0][1], skip)
        bids[0][1] -= took
        skip -= took
        if bids[0][1] <= 0:
            bids.pop(0)
    qty = cost = D(0)
    last = None
    for p, q in asks:
        while q > 0 and bids and bids[0][0] >= p * (1 + need_pct / 100):
            n = min(q, bids[0][1], (usdt - cost) / p)
            if n <= 0:
                return qty, cost, last
            qty, cost, last = qty + n, cost + n * p, p
            q -= n
            bids[0][1] -= n
            if bids[0][1] <= 0:
                bids.pop(0)
        if q > 0:
            break
    return qty, cost, last


async def _hold_held(coin, st):
    """Сколько купленного за сутки ещё не продано на BingX."""
    now = time.time()
    st["buys"] = [b for b in st.get("buys") or [] if now - b[0] < HOLD_KEEP_SEC]
    got = sum((D(b[1]) for b in st["buys"]), D(0))
    if got <= 0:
        return D(0)
    if now - _hold_sold.get(coin, (0, 0))[0] > 120:
        sold = _hold_sold.get(coin, (0, D(0)))[1]
        try:
            if exchanges.BINGX["key"]:
                ev = _bx_events(coin, await _bx_fills(coin, st["buys"][0][0], now, strict=False))
                sold = sum((q for t, _, side, q, _, _ in ev if side == "sell" and t >= st["buys"][0][0]), D(0))
        except Exception as e:
            print(f"[hold] {coin}: продажи на BingX не прочитал: {_err(e)[:100]}", flush=True)
        _hold_sold[coin] = (now, sold)
    return max(got - _hold_sold[coin][1], D(0))


async def _hold_closed(coin):
    """Почему купленное потом не перевезти ('' — открыто или не узнали)."""
    chains = await htx_chains(coin)
    if chains and not any(c.get("withdrawStatus") == "allowed" for c in chains):
        return "вывод с HTX закрыт"
    nets = (await exchanges.nets_bingx(http())).get(coin) or []
    if nets and not any(n.get("deposit") for n in nets):
        return "депозит на BingX закрыт"
    return ""


def _hold_took(st, o, now):
    st["ioc"] = None
    if o["filled"] > 0:
        st.setdefault("buys", []).append([now, str(o["filled"]), str(o["cash"])])
        t = st.setdefault("tell", {"q": "0", "usd": "0"})
        t["q"], t["usd"] = str(D(t["q"]) + o["filled"]), str(D(t["usd"]) + o["cash"])


async def hold_step(coin, pct):
    st = arb.setdefault("hold_st", {}).setdefault(coin, {})
    sym, now = f"{coin.lower()}usdt", time.time()
    io = st.get("ioc")
    if io:  # прошлая покупка осталась без ответа — сначала узнаём, что с ней
        if not io.get("id"):
            for cid in (io["cid"], io["cid"][:40] + "r"):
                try:
                    r = await htx_req("GET", "/v1/order/orders/getClientOrder", {"clientOrderId": cid})
                except ExchangeError as e:
                    if _is_net_error(e):
                        return
                    r = None
                if r and r.get("id"):
                    io["id"] = str(r["id"])
                    break
            if not io.get("id"):
                if now - io["t"] >= 60:
                    st["ioc"] = None  # HTX такого ордера не знает: не дошёл
                    await save()
                return
        o = await htx_wait_final(io["id"])
        if o["state"] in HTX_FINAL:
            _hold_took(st, o, now)
            await save()
        return
    if not arb["enabled"] or arb["dry_run"] or halted() or _stopping["on"] or coin_stopped(coin):
        _hold_why[coin] = "покупки выключены"
        return
    if any(d.get("buying") and not is_bx(d) for d in deals.values()):
        _hold_why[coin] = "жду: деньги HTX заняты другой покупкой"
        return
    (_, asks), (bids, _) = await asyncio.gather(htx_depth(sym), bx_depth(coin))
    if not asks or not bids:
        _hold_why[coin] = "стакан пуст"
        return
    need = D(str(pct)) + HTX_TRADE_FEE * 100 + D(str(exchanges.TAKER_FEE["bingx"]))
    gross = (bids[0][0] / asks[0][0] - 1) * 100
    _hold_why[coin] = f"сейчас чистыми {gross - need + D(str(pct)):+.2f}%, покупаю от {pct:g}%"
    if gross < need:
        return
    asks = await without_my_asks(sym, asks)
    cap = exact_cap(sym)
    if cap is not None:
        asks = [x for x in asks if x[0] <= cap]
    held = await _hold_held(coin, st)
    free, _ = await htx_balance("usdt")
    qty, cost, price = hold_plan(asks, bids, need, held, free * D("0.995"))
    info = await htx_symbol(sym)
    qty = clamp_qty(info, qty, price or asks[0][0]) if qty > 0 else D(0)
    if qty <= 0 or qty < info["min_qty"] or qty * price < max(info["min_value"], D(5)):
        _hold_why[coin] += (f"; уже куплено {fmt(held)} шт. — больше BingX с таким спредом сейчас не возьмёт" if held > 0 and free > 10 else
                            f"; на HTX свободно только {fmt(free)} USDT" if free < 10 else "; подходящих монет меньше минимального ордера")
        return
    closed = await _hold_closed(coin)
    if closed:
        _hold_why[coin] = f"спред есть, но {closed} — не покупаю"
        await note_once(f"hold:{coin}", f"ℹ️ <b>{coin}</b>: спред к BingX есть, но {closed} — не покупаю.", every=DAILY)
        return
    if _stopping["on"] or halted() or not arb["enabled"]:
        return
    cid = "hold" + uuid.uuid4().hex[:20]
    st["ioc"] = {"cid": cid, "t": time.time()}
    await save()
    try:
        with sending(f"покупку {coin}"):
            st["ioc"]["id"] = await htx_place(sym, "buy-ioc", qty, price, client_id=cid)
    except ExchangeError as e:
        if not _is_net_error(e):
            st["ioc"] = None  # HTX отказала — ордера нет
            await save()
        raise
    o = await htx_wait_final(st["ioc"]["id"])
    if o["state"] in HTX_FINAL:
        _hold_took(st, o, time.time())
    await save()


async def hold_tell(coin):
    st = (arb.get("hold_st") or {}).get(coin) or {}
    t = st.get("tell")
    if not t or time.time() - st.get("told", 0) < HOLD_TELL_SEC:
        return
    q, usd = D(t["q"]), D(t["usd"])
    st.pop("tell")
    st["told"] = time.time()
    await save()
    day = [b for b in st.get("buys") or [] if time.time() - b[0] < HOLD_KEEP_SEC]
    bid = (_seen_px.get(("bingx", coin)) or (0, None, None))[1]
    now_pct = ((D(str(bid)) / (usd / q) - 1) * 100 - HTX_TRADE_FEE * 100 - D(str(exchanges.TAKER_FEE["bingx"]))) if bid else None
    await notify(f"🛒 <b>{coin}</b>: купил на HTX {fmt(q)} шт. на {fmt(usd.quantize(D('0.01')))}$ (по {_px(usd, q)})\n"
                 + (f"На BingX сейчас покупают по {fmt(D(str(bid)))}: чистыми {now_pct:+.2f}%\n" if now_pct is not None else "")
                 + f"За сутки куплено {fmt(sum((D(b[1]) for b in day), D(0)))} шт. на {fmt(sum((D(b[2]) for b in day), D(0)).quantize(D('0.01')))}$\n"
                 + "Монеты лежат на HTX, сам не вывожу. Не покупать больше: /arb_hold " + coin + " off")


async def hold_loop():
    while True:
        await asyncio.sleep(HOLD_EVERY)
        if not store["loaded"]:
            continue
        for coin in sorted(set(hold_coins()) | {c for c, st in (arb.get("hold_st") or {}).items() if st.get("ioc") or st.get("tell")}):
            try:
                if coin in hold_coins() or arb["hold_st"][coin].get("ioc"):
                    await hold_step(coin, hold_coins().get(coin, 10 ** 6))  # убрали из списка — только дочитываем последний ордер
                await hold_tell(coin)
            except Exception as e:
                _hold_why[coin] = f"ошибка: {_err(e)[:120]}"
                print(f"[hold] {coin}: {type(e).__name__} {_err(e)[:200]}", flush=True)
                if is_auth_error(e):
                    await notify_auth_error(e)
                await asyncio.sleep(15)


def _hold_text():
    rows = [f"• <b>{c}</b>: от {p:g}% чистыми — {html.escape(_hold_why.get(c, 'ещё не проверял'))}" for c, p in sorted(hold_coins().items())]
    return ("🛒 <b>Купить и не выводить</b>\nПокупаю на HTX, когда на BingX дороже, и пишу, сколько купил. Выводишь сам.\n\n"
            + ("\n".join(rows) or "Монет нет.") + "\n\nЗадать: <code>/arb_hold TLOS 1</code> · убрать: <code>/arb_hold TLOS off</code>")


@router.message(Command("arb_hold"))
async def cmd_hold(message: types.Message, command: CommandObject):
    """/arb_hold — список; /arb_hold TLOS 1 — покупать на HTX от 1% чистыми к BingX и не выводить; off — убрать."""
    if not await _guard(message):
        return
    a = (command.args or "").replace(",", ".").replace("%", "").split()
    if a:
        coin = a[0].upper()
        if len(a) == 2 and a[1].lower() in ("off", "0", "выкл"):
            hold = dict(hold_coins())
            hold.pop(coin, None)
            arb["hold"] = hold
        else:
            try:
                pct = float(a[1])
                if not re.fullmatch(r"[A-Z0-9]{1,20}", coin) or not 0.1 <= pct <= 100:
                    raise ValueError
            except (IndexError, ValueError):
                await message.answer("Пример: /arb_hold TLOS 1 · /arb_hold TLOS off")
                return
            if coin in deals:
                await message.answer(f"❌ По {coin} сейчас идёт обычная сделка. Дождись её конца и повтори.")
                return
            try:
                await htx_symbol(f"{coin.lower()}usdt")
                if not (await bx_depth(coin))[0]:
                    raise ExchangeError("на BingX нет покупателей этой пары")
            except Exception as e:
                await message.answer(f"❌ {coin}: {_err(e)[:200]}")
                return
            arb["hold"] = {**hold_coins(), coin: pct}
        _hold_why.pop(coin, None)
        await save()
    await message.answer(_hold_text(), parse_mode="HTML")


TELOS_FEES = HTX_TRADE_FEE * 100 + D(str(exchanges.TAKER_FEE["bingx"]))


@router.message(Command("arb_telos"))
async def cmd_telos(message: types.Message, command: CommandObject):
    """/arb_telos АККАУНТ [%] — TLOS полностью сам: HTX → аккаунт Telos → мост → BingX; off — выключить."""
    if not await _guard(message):
        return
    a = (command.args or "").replace(",", ".").replace("%", "").split()
    st = arb.setdefault("telos", {})
    if a and a[0].lower() in ("off", "выкл"):
        if "TLOS" in deals or st.get("leg"):
            await message.answer("❌ Идёт сделка по TLOS. Выключи, когда она закончится (новых покупок не будет: /arb_stop TLOS).")
            return
        if (arb["coins"].get("TLOS") or {}).get("net") == "telos":
            arb["coins"].pop("TLOS")
        await save()
        await message.answer("⏸ TLOS через мост выключен. Право htxbot можно убрать в Anchor.\nТолько покупать и держать: /arb_hold TLOS 1")
        return
    acct = (a[0].lower() if a else st.get("acct")) or ""
    if not TELOS_NAME.fullmatch(acct):
        await message.answer("Напиши имя аккаунта Telos: /arb_telos bososjanano2")
        return
    try:
        net_pct = float(a[1]) if len(a) > 1 else float(st.get("pct") or hold_coins().get("TLOS") or 1)
        if not 0.1 <= net_pct <= 100:
            raise ValueError
    except ValueError:
        await message.answer("Процент не понял. Пример: /arb_telos bososjanano2 1")
        return
    if acct != st.get("acct") and ("TLOS" in deals or st.get("leg")):
        await message.answer("❌ Идёт сделка по TLOS, аккаунт сменить можно после неё.")
        return
    st.update(acct=acct, pct=net_pct)
    _telos_ok["t"] = 0.0
    try:
        why = await telos_check(acct)
        if not why:
            with in_venue("bingx"):
                nets = [n for n in await gate_networks("TLOS") if matches_net("telos", *gate_net_names(n))]
                addr, memo = await gate_deposit_address("TLOS", nets[0]) if len(nets) == 1 else ("", None)
            if memo or not re.fullmatch(r"0x[0-9a-fA-F]{40}", addr or ""):
                why = "BingX не дал адрес депозита TLOS в сети Telos EVM"
    except Exception as e:
        await save()
        await message.answer(f"❌ Не проверил: {html.escape(_err(e)[:250])}\nПовтори через минуту: /arb_telos", parse_mode="HTML")
        return
    if why:
        await save()
        link = telos_link(acct)
        await message.answer(
            f"🔑 <b>TLOS через мост</b>, аккаунт <code>{acct}</code>\nПока не готово: {html.escape(why)}.\n\n"
            "Нажми кнопку, в Anchor откроются две операции. Проверь и подтверди:\n"
            f"1. <b>updateauth</b> — новое право <code>{TELOS_PERM}</code> с ключом бота\n<code>{telos_pub()}</code>\n"
            "2. <b>linkauth</b> — этому праву разрешено только <code>eosio.token transfer</code>\n"
            "Твой главный ключ остаётся в Anchor, боту он не нужен.\n\nПотом отправь /arb_telos — проверю и включу.\n"
            f"Кнопка не открыла Anchor — вставь туда ссылку:\n<code>esr://{link}</code>", parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔑 Открыть в Anchor", url=f"https://eosio.to/{link}")]]))
        return
    hold = dict(hold_coins())
    hold.pop("TLOS", None)
    arb["hold"] = hold
    if "TLOS" not in deals:
        arb["coins"]["TLOS"] = {"pct": float(D(str(net_pct)) + TELOS_FEES), "net": "telos", "probe": 0, "htx_chain": None, "gate_net": None,
                                "sell_ex": "bingx"}
    await save()
    first = "" if by_ready("TLOS", "bingx") else f"\nПервая сделка — проверочная, до {fmt(BY_TEST_USD)}$. Дошла и зачислилась — дальше на весь баланс."
    await message.answer(
        f"✅ <b>TLOS включён</b>: HTX → <code>{acct}</code> → мост → <code>{RELAY['acct'].address}</code> → BingX.\n"
        f"Покупаю от {net_pct:g}% чистыми.{first}\n\nПроверь адресную книгу вывода HTX: TLOS → <code>{acct}</code>, без memo.\n"
        "Свои TLOS на этом аккаунте бот не трогает, отправляет только то, что сам вывел с HTX.\n"
        "Процент: /arb_telos " + acct + " 1.5 · выключить: /arb_telos off", parse_mode="HTML")


BOT_COMMANDS = [
    ("arb_telos", "TLOS сам: HTX → мост → BingX. АККАУНТ 1 · off"),
    ("arb_hold", "Купить на HTX и не выводить: TLOS 1 · TLOS off"),
    ("arb", "Автоарбитраж: статус, спред, сделка, балансы"),
    ("arb_help", "Автоарбитраж: помощь"),
    ("arb_list", "Список монет в автоарбитраже"),
    ("arb_stats", "Сделки и прибыль за сутки / неделю / месяц"),
    ("arb_days", "Баланс и прибыль по дням, таблица"),
    ("server", "Сервер: до какого числа оплачен, напоминания"),
    ("arb_add", "Добавить монету: PEPE 3 bsc [проба$]"),
    ("arb_del", "Убрать монету из автоарбитража"),
    ("arb_sell", "Где продавать монету: WAVES bybit | gate"),
    ("arb_pct", "Новый % у монет: PEPE 3 · all 3"),
    ("arb_auto", "Автоарбитраж всего рынка: on/off, порог"),
    ("arb_markets", "Сверка с медианой рынка: допуск (pct 50)"),
    ("arb_chains", "Сети монеты на HTX и Gate"),
    ("arb_confirm", "Подтвердить контракт монеты вручную"),
    ("arb_htx", "Что HTX отдаёт по монете (проверка API)"),
    ("arb_net", "Свои EVM-сети: список / add / del"),
    ("arb_on", "Включить автоарбитраж"),
    ("arb_off", "Выключить автоарбитраж"),
    ("arb_live", "Реальные сделки on / тест off"),
    ("arb_set", "Параметры лесенки и проверок"),
    ("arb_wallet", "Кошельки бота"),
    ("arb_key", "Ключи Gate и Aptos без Render, IP бота"),
    ("arb_stop", "Остановить всё, и текущие сделки. Одну монету: /arb_stop DIA"),
    ("arb_money", "Движение USDT: пороги вывода с Gate, Bybit и BingX, сколько держать на HTX"),
    ("arb_resume", "Снять паузу с монеты после /stop и /arb_stop"),
    ("stop", "Остановить спам"),
]
