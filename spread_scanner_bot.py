import asyncio
import collections
import aiohttp
import json
import re
import socket
import sys
from aiogram import Bot, Dispatcher, F, Router, types
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.filters import Command, CommandObject
from aiogram.exceptions import TelegramRetryAfter
from aiogram.types import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup
from aiohttp import web
import html
import time
import os

import arbitrage
import chatlog
import dataexport
import datalog
import exchanges
import halal
import help_text
import localstore
import panel
import scanner_quality as sq
import spreader
import signalbot
import userbot

# ================= НАСТРОЙКИ =================
# ВАЖНО: токен ТОЛЬКО из переменной окружения. Никогда не хардкодь его в файле,
# иначе при пуше на GitHub он утечёт даже из приватного репозитория. На Render:
# Settings -> Environment -> добавь BOT_TOKEN.
BOT_TOKEN = os.environ.get("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("Не задана переменная окружения BOT_TOKEN")

# Опционально: Upstash Redis (REST API) для сохранения настроек/ЧС/мутов между
# перезапусками (Render на бесплатном тарифе перезапускает процесс регулярно —
# без этого все настройки, чёрный список и муты слетали бы каждый раз).
# Если не заданы — бот просто работает в памяти, как раньше, без персистентности.
UPSTASH_REDIS_REST_URL = os.environ.get("UPSTASH_REDIS_REST_URL")
UPSTASH_REDIS_REST_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN")

# HTX (api.huobi.pro) стоит за Cloudflare, и без "браузерного" User-Agent он
# иногда блокирует запросы как ботов (403 + капча-страница вместо JSON) — из-за
# этого часть монет могла молча не попадать в кэш статуса ввода/вывода.
HTX_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}

# Таймауты объектами ClientTimeout, а не голым числом: число aiohttp 3.x ещё
# принимает (заворачивает в total=), но в 4.x это уже ошибка.
# Метка сборки. Нужна, чтобы по одному сообщению бота было видно, какой код
# реально крутится: без неё старый и новый деплой по алертам почти неотличимы,
# и «баг» легко перепутать с «Render не передеплоился». RENDER_GIT_COMMIT Render
# подставляет сам; BUILD_TAG бампаем руками при значимых изменениях логики.
BUILD_TAG = "2026-09-26 depth-routes"
BUILD_COMMIT = (os.environ.get("RENDER_GIT_COMMIT") or "")[:7] or "локально"

TIMEOUT_BULK = aiohttp.ClientTimeout(total=15)
TIMEOUT_HEAVY = aiohttp.ClientTimeout(total=20)
TIMEOUT_REDIS = aiohttp.ClientTimeout(total=10)
TIMEOUT_DEPTH = aiohttp.ClientTimeout(total=8)

settings = {
    # ПЕРВИЧНЫЙ критерий: мин. % спреда между Gate и HTX (в ЛЮБУЮ из двух сторон),
    # чтобы сработал алерт. Спред считается как отношение (цена продажи - цена
    # покупки) / цена покупки * 100, где покупка идёт по ask, продажа — по bid
    # (реальные исполнимые цены топа стакана, а не last price).
    "spread_percent": 1.0,

    # Отдельный порог СПЕЦИАЛЬНО для направления "купить на Gate → продать на
    # HTX" — если > 0, используется вместо spread_percent именно для этого
    # направления (например, если тут выше комиссии/риски и нужен порог строже).
    # 0 = не задан отдельно, используется общий spread_percent, как раньше.
    "spread_percent_gate_to_htx": 0.0,

    # Мин. объём торгов за 24ч в $ — ОБЯЗАН выполняться на ОБЕИХ биржах разом,
    # иначе пара считается неликвидной (спред может быть просто "фантомным" —
    # широкий стакан без реальной глубины) и пропускается.
    "min_volume": 100000,

    "check_interval": 4,     # Как часто проверять (сек) — bulk-эндпоинты дешёвые,
                             # можно опрашивать чаще без риска упереться в рейт-лимит (/int)

    # Искать ли спреды в направлении Gate→HTX (/dir). Автоарбитраж работает только
    # HTX→Gate, и если обратные сигналы не нужны — это просто шум.
    "scan_gate_to_htx": True,

    # Торговые комиссии (taker, %) для оценки чистого спреда (/fee).
    "fee_htx_pct": 0.2,
    "fee_gate_pct": 0.2,
    "cooldown_min": 10,      # Мин. пауза между повторными алертами по одной паре

    # Спред должен непрерывно держаться выше порога (/sp) хотя бы это число
    # секунд, прежде чем бот отправит алерт — отсекает случайные разовые скачки
    # цены на долю секунды, которые физически не успеть исполнить руками.
    # 0 = выключено (алерт сразу же, как раньше).
    "spread_stable_sec": 0,

    # Мин. сумма в $, которую реально можно "прокрутить" (min объёма на бид/аск
    # с обеих сторон по глубине стакана) — отсекает пары, где спред красивый на
    # бумаге, но исполнить его целиком нельзя из-за тонкого стакана.
    # 0 = выключено (фильтр не применяется, сумма просто показывается в алерте).
    "min_turnover_usd": 0,

    # Мин. ЧИСТАЯ прибыль сделки в $ (после торговых комиссий и комиссии вывода)
    # на объёме, который можно прокрутить. 0 = не фильтровать (/mp).
    "min_profit_usd": 0,

    # ВЕРХНЯЯ отсечка спреда, %. Если тикер на биржах совпал, а актив по факту
    # разный (разная деноминация — классика 1000SATS против SATS; или тикер
    # переиспользован после ребренда токена), спред считается в сотни-тысячи
    # процентов и приходит как самый жирный сигнал в списке. Реальный арбитраж
    # таких величин на ликвидных парах не даёт. 0 = отсечку не применять.
    "max_spread_percent": 50.0,
    # Сигналы: биржу, где разрыв бид/аск больше стольких %, в связку не берём (стакан пустой, цена —
    # одинокая заявка; объёма нет). /gap 15, 0 — выкл. Касается всех сигналов, и HTX⇄Gate тоже.
    "max_book_gap_pct": 15.0,

    # Фильтр по факту возможности перевода монеты: нужна одна сеть, где на бирже
    # покупки открыт вывод, а на бирже продажи — депозит. Обе стороны — по публичным
    # данным бирж (статусы HTX — со слов HTX, бывают неточны).
    "require_transferable": True,

    # Не слать сигналы, если контракты монеты на HTX и Gate РАЗНЫЕ — значит, это
    # разные монеты с одним тикером (/ca). Где контракт не отдан — не режем.
    "check_contracts": True,

    # Проверять монету в @CryptoGulfHalal_Bot перед сигналом (если юзербот настроен, /halal).
    # Харам → монета в ЧС, сигнал не шлём; иначе сигнал с пометкой вердикта.
    "halal_check": True,
    # Строгий режим: сигнал только по подтверждённым халяль; «не проверено» пропускаем (не в ЧС).
    "halal_only": False,

    # На каких биржах покупать и на каких продавать в сигналах (меню «⚙️ Биржи», /ex). Доп. биржи —
    # публичные данные без ключей; связка B→S проходит, только если B есть в «покупке», а S — в «продаже».
    "buy_ex": {"htx": True, "gate": True, "bingx": True, "digifinex": True, "bybit": True, "bitunix": True},
    "sell_ex": {"htx": True, "gate": True, "bingx": True, "digifinex": True, "bybit": True, "bitunix": False},

    "chat_id": None,
    "channel_id": None,
}

def apply_env_overrides():
    """Позволяет задать любую настройку переменной окружения BOT_<КЛЮЧ>, напр.
    BOT_MIN_TURNOVER_USD=250, BOT_SPREAD_PERCENT=1.5, BOT_MIN_VOLUME=100000.

    Зачем: на бесплатном Render процесс перезапускается регулярно, и без Upstash
    все настройки, выставленные командами, каждый раз откатывались к дефолтам —
    выглядело это как «я задал /mt 250, а бот его игнорирует». Переменные
    окружения переживают перезапуск всегда. Приоритет: дефолты → env → Upstash
    (живое состояние из команд важнее, поэтому оно применяется последним)."""
    for key, default in list(settings.items()):
        raw = os.environ.get(f"BOT_{key.upper()}")
        if raw is None or raw == "":
            continue
        try:
            if isinstance(default, bool):
                settings[key] = raw.strip().lower() in ("1", "true", "yes", "on", "да")
            elif isinstance(default, int) and not isinstance(default, bool):
                settings[key] = int(float(raw.replace(",", ".")))
            elif isinstance(default, float):
                settings[key] = float(raw.replace(",", "."))
            else:
                settings[key] = raw
            print(f"env-override: {key} = {settings[key]}", flush=True)
        except Exception as e:
            print(f"env-override: не разобрал BOT_{key.upper()}={raw!r}: {e}", flush=True)


blacklist = set()

# Юзербот (обычный аккаунт Telegram): спрашивает халяль-бота и @SpreaderApp — ботам писать
# ботам Telegram не даёт. Без TG_API_ID / TG_API_HASH / TG_SESSION просто выключен.
ub = userbot.UserBot()
halal_checker = halal.HalalChecker(ub)
spreader_checker = spreader.SpreaderChecker(ub)
arbitrage.ctx.halal = halal_checker
arbitrage.ctx.spreader = spreader_checker
# Монеты, которые ты сам вернул из ЧС после харам-вердикта: их больше не проверяем и не блокируем.
halal_ignore = set()
halal_stats = {"skipped": 0, "blocked": 0, "last_log": 0.0, "new_this_pass": 0}
# Сколько НОВЫХ монет (нет в кэше) спрашиваем у халяль-бота за один проход сканера: вопрос
# занимает до 30 с, и без лимита первый проход с десятком новых монет висел бы минутами.
# Остальные подождут следующего прохода (сигнал по ним не теряется — кулдаун не ставится).
HALAL_NEW_PER_PASS = 2
RENDER_SERVICE = os.environ.get("RENDER_SERVICE_NAME") or "этом сервисе"

# symbol -> timestamp (unix), до которого монета замьючена. Отличается от
# blacklist тем, что снимается автоматически по истечении времени, не навсегда.
muted_until = {}
# symbol -> {"time": ts первого алерта, "last_msg": ts последнего алерта, "spread": % на момент последнего алерта}
alert_memory = {}

# symbol -> ts, когда спред НЕПРЕРЫВНО начал держаться выше порога (для /ss).
# Сбрасывается, как только спред падает ниже порога хоть на одном проходе.
spread_track = {}

# Кэш статуса ввода/вывода с HTX: {"ts": fetched_at, "data": {"BTC": {"deposit": bool, "withdraw": bool}, ...}}
# Обновляется редко (см. HTX_TRANSFER_TTL) — этот статус почти не меняется в течение дня,
# незачем дёргать эндпоинт каждый проход сканера.
htx_transfer_cache = {"ts": 0.0, "data": {}}
HTX_TRANSFER_TTL = 600  # 10 минут

# Сколько кандидатов за проход догружаем стаканами (по 2 запроса на кандидата).
MAX_DEPTH_CANDIDATES = 25

# Как часто повторять сигнал, по которому не удалось проверить вывод с HTX.
UNKNOWN_WITHDRAW_COOLDOWN = 300

gate_contracts_cache = {"ts": 0.0, "data": {}}
gate_names = {}  # МОНЕТА → полное название на Gate («ASM» → «Assemble AI»): для выбора монеты в @SpreaderApp
spreader_checker.names = gate_names
htx_names = {}  # МОНЕТА → полное название на HTX («DKA» → «DKargo»): запасной вариант для @SpreaderApp
htx_names_state = {"ts": 0.0}
spreader_checker.htx_names = htx_names
halal_checker.names, halal_checker.htx_names = gate_names, htx_names
GATE_CONTRACTS_TTL = 30 * 60  # 30 мин.: контракты не меняются, но статус депозита/вывода — бывает

debug_stats = {
    "ts": 0.0,
    "gate_ok": False,
    "huobi_ok": False,
    "gate_contracts_ok": False,
    "htx_transfer_ok": False,
    "common_pairs": 0,
    "passed_volume_floor": 0,
    "passed_spread_filter": 0,
    "passed_stability": 0,
    "passed_turnover_filter": 0,
    "passed_transfer_check": 0,
    "blocked_by_transfer": 0,
    "passed_cooldown": 0,
    "alerts_sent": 0,
    "last_error": None,
    # Сколько записей молча выброшено при разборе ответов бирж. Раньше такие
    # пропуски были полностью невидимы (голый except ... continue), из-за чего
    # сломанный парсинг статусов перевода жил незамеченным.
    "skipped_gate": 0,
    "skipped_htx": 0,
    "skipped_htx_transfer": 0,
    "skip_reason": None,
    # Отсечено как заведомо не-арбитраж (разная деноминация тикера и т.п.)
    "blocked_by_sanity": 0,
    # Отсечено фильтром /mt из-за того, что глубину посчитать не удалось
    "blocked_by_unknown_depth": 0,
    # По скольким парам пришлось дозапрашивать стакан HTX (в норме 0 — размеры
    # приходят в bulk-ответе; стабильно ненулевое значение = HTX не отдаёт
    # bidSize/askSize, и точечные запросы вернулись в горячий путь)
    "depth_fallback": 0,
    "blocked_by_contract": 0,
    "route_unmatched": 0,
    "blocked_by_net": 0,
    "blocked_by_profit": 0,
    # Что HTX реально отдал по сетям (заполняет get_htx_transfer_status)
    "htx_data": {},
}

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
dp.include_router(panel.router)  # новые экраны — раньше прежних команд
dp.include_router(arbitrage.router)
dp.include_router(dataexport.router)


# Если задан ARB_ADMIN_IDS — бот отвечает ТОЛЬКО этим людям. Без этого любой,
# кто найдёт бота в поиске, мог менять настройки, а /start перенаправлял бы
# все сообщения (включая сделки автоарбитража) в его чат.
@dp.message.outer_middleware()
async def _only_admins_messages(handler, event, data):
    if arbitrage.ADMIN_IDS and (event.from_user is None or event.from_user.id not in arbitrage.ADMIN_IDS):
        return None
    return await handler(event, data)


@dp.callback_query.outer_middleware()
async def _only_admins_callbacks(handler, event, data):
    if arbitrage.ADMIN_IDS and event.from_user.id not in arbitrage.ADMIN_IDS:
        return None
    return await handler(event, data)

chatlog.setup(dp, bot, lambda: settings["chat_id"])  # после проверки доступа: чужие сообщения не пишем

# Одна общая HTTP-сессия на всё время жизни бота вместо создания новой сессии
# (= новый TCP+TLS handshake) на КАЖДЫЙ запрос. Инициализируется в main() —
# держит пул соединений (keep-alive) и DNS-кэш, заметно снижает задержку
# повторных обращений к тем же хостам.
http_session: aiohttp.ClientSession | None = None


def fmt_money(x):
    """Компактный формат суммы в $: без десятичных для крупных чисел, 2 знака для мелких."""
    try:
        x = float(x)
    except Exception:
        return str(x)
    return f"{x:,.0f}" if abs(x) >= 1000 else f"{x:,.2f}"


def normalize_pair(raw: str) -> str:
    """Приводит ввод пользователя к формату пары бирж ("BTCUSDT"). Раньше сюда
    просто клали .upper() от аргумента команды — если пользователь писал монету
    как "$BTC", "BTC/USDT", "btc-usdt" и т.п., в ЧС/мут попадала строка вроде
    "$BTCUSDT" или "BTC/USDT", которая НИКОГДА не совпадала с реальным ключом
    пары ("BTCUSDT") из данных бирж — команда отвечала "успехом", а по факту
    ничего не блокировала. Теперь сначала вырезаем всё, кроме букв/цифр."""
    coin = re.sub(r"[^A-Z0-9]", "", raw.upper())
    return coin if coin.endswith("USDT") else f"{coin}USDT"


def fmt_price(x):
    """Цена без обрезания значимых знаков — у мелких монет 6-8 знаков после запятой важны."""
    try:
        x = float(x)
    except Exception:
        return str(x)
    if x >= 1:
        return f"{x:,.4f}".rstrip('0').rstrip('.')
    return f"{x:.8f}".rstrip('0').rstrip('.')


# ================= TELEGRAM UI =================

@dp.message(Command("start"))
async def start_cmd(message: types.Message):
    settings["chat_id"] = message.chat.id
    schedule_save()
    arb = arbitrage.arb
    await message.answer(
        "🔀 <b>Спред-сканер HTX ⇄ Gate и автоарбитраж</b>\n"
        "Сигналы будут приходить в этот чат.\n\n"
        f"Сигнал от чистого спреда: <b>{settings['spread_percent']:g}%</b> (/sp)\n"
        f"Автоарбитраж: <b>{'вкл' if arb['enabled'] else 'выкл'}</b>, "
        f"{'🧪 тест' if arb['dry_run'] else '💸 реальные сделки'}, монет в списке: {len(arb['coins'])} (/arb)\n"
        f"Весь рынок: <b>{'вкл' if arb.get('auto_on') else 'выкл'}</b> (/arb_auto) · "
        f"Халяль: <b>{halal_mode()}</b> (/halal)\n"
        f"💾 Данные: {'сохраняются' if UPSTASH_REDIS_REST_URL or localstore.enabled() else '⚠️ не настроен — настройки слетят при перезапуске'}\n\n"
        "Главный экран — /arb, справка — /help. Чтобы открыть монету, просто напиши её название",
        parse_mode="HTML", reply_markup=help_text.keyboard())
    await message.answer("Меню настроек — кнопки внизу чата 👇", reply_markup=main_menu())


@dp.message(Command("help"))
async def help_cmd(message: types.Message):
    await message.answer(help_text.menu_text(), parse_mode="HTML", reply_markup=help_text.keyboard())


@dp.callback_query(lambda c: (c.data or "").startswith("help:"))
async def help_button(callback: types.CallbackQuery):
    key = callback.data[5:]
    text = help_text.menu_text() if key == "menu" else help_text.section(key, arbitrage.nets_list_text())
    try:
        await callback.message.edit_text(text, parse_mode="HTML", reply_markup=help_text.keyboard(
            None if key == "menu" else key), disable_web_page_preview=True)
    except Exception:  # то же сообщение (нажали тот же раздел) или старое сообщение — шлём новым
        await callback.message.answer(text, parse_mode="HTML", reply_markup=help_text.keyboard(
            None if key == "menu" else key), disable_web_page_preview=True)
    await callback.answer()


@dp.message(Command("channel"))
async def set_channel(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args:
        settings["channel_id"] = command.args
        await message.answer(f"✅ Канал установлен: <b>{command.args}</b>\n<i>Сделай бота админом канала!</i>", parse_mode="HTML")
    else:
        settings["channel_id"] = None
        await message.answer("✅ Дублирование в канал <b>ОТКЛЮЧЕНО</b>", parse_mode="HTML")
    schedule_save()


@dp.message(Command("sp"))
async def set_spread(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    try:
        val = abs(float(command.args.replace(',', '.')))
        settings["spread_percent"] = val
        await message.answer(f"✅ Мин. ЧИСТЫЙ % спреда для алерта (после всех комиссий): <b>{val}%</b>", parse_mode="HTML")
        schedule_save()
    except Exception:
        await message.answer("❌ Ошибка. Пример: /sp 1.5")


@dp.message(Command("spm"))
async def set_spread_gate_to_htx(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    try:
        val = max(0.0, float(command.args.replace(',', '.')))
        settings["spread_percent_gate_to_htx"] = val
        if val == 0:
            await message.answer("✅ Отдельный порог для Gate→HTX <b>ВЫКЛЮЧЕН</b> — используется общий /sp", parse_mode="HTML")
        else:
            await message.answer(f"✅ Порог именно для направления Gate→HTX: <b>{val}%</b> (для HTX→Gate остаётся общий /sp)", parse_mode="HTML")
        schedule_save()
    except Exception:
        await message.answer("❌ Ошибка. Пример: /spm 2 (0 = выключить, использовать общий /sp)")


@dp.message(Command("gap"))
async def set_book_gap(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    try:
        val = max(0.0, float((command.args or "").replace(",", ".").rstrip("%")))
    except ValueError:
        await message.answer(f"Сейчас: {settings['max_book_gap_pct']:g}% (0 — выкл). Пример: /gap 15")
        return
    settings["max_book_gap_pct"] = val
    schedule_save()
    await message.answer("✅ Фильтр разрыва бид/аск в сигналах выключен" if val == 0 else
                         f"✅ Сигналы: биржа с разрывом бид/аск больше {val:g}% в связку не идёт (и HTX⇄Gate тоже)")


@dp.message(Command("spmax"))
async def set_spread_max(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    try:
        val = max(0.0, float(command.args.replace(',', '.')))
        settings["max_spread_percent"] = val
        if val == 0:
            await message.answer(
                "⚠️ Верхняя отсечка спреда <b>ВЫКЛЮЧЕНА</b> — в алерты снова смогут "
                "попадать пары с одинаковым тикером, но разным активом/деноминацией "
                "(спреды в сотни процентов)", parse_mode="HTML")
        else:
            await message.answer(
                f"✅ Спреды выше <b>{val}%</b> отбрасываются как заведомо не-арбитраж "
                f"(разная деноминация одноимённых тикеров и т.п.)", parse_mode="HTML")
        schedule_save()
    except Exception:
        await message.answer("❌ Ошибка. Пример: /spmax 50 (0 = выключить отсечку)")


@dp.message(Command("v"))
async def set_volume(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args and command.args.isdigit():
        settings["min_volume"] = int(command.args)
        await message.answer(f"✅ Мин. объём 24ч (на ОБЕИХ биржах): <b>{settings['min_volume']:,}$</b>", parse_mode="HTML")
        schedule_save()
    else:
        await message.answer("❌ Ошибка. Пример: /v 100000")


@dp.message(Command("ss"))
async def set_spread_stable(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args and command.args.lstrip('-').isdigit():
        val = max(0, int(command.args))
        settings["spread_stable_sec"] = val
        spread_track.clear()  # старые отметки времени были для другого порога — сбрасываем
        if val == 0:
            await message.answer("✅ Фильтр стабильности спреда <b>ВЫКЛЮЧЕН</b> (алерт сразу, как только спред превысит порог)", parse_mode="HTML")
        else:
            await message.answer(f"✅ Спред должен непрерывно держаться выше порога минимум <b>{val} сек</b> перед алертом", parse_mode="HTML")
        schedule_save()
    else:
        await message.answer("❌ Ошибка. Пример: /ss 30 (0 = выключить)")


@dp.message(Command("mt"))
async def set_min_turnover(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args and command.args.replace('.', '', 1).isdigit():
        val = max(0.0, float(command.args))
        settings["min_turnover_usd"] = val
        if val == 0:
            await message.answer("✅ Фильтр мин. оборота <b>ВЫКЛЮЧЕН</b> (сумма для прокрутки просто показывается в алерте, не фильтрует)", parse_mode="HTML")
        else:
            await message.answer(f"✅ Мин. сумма для прокрутки (по глубине стакана): <b>{val:,.0f}$</b> — пары с меньшей глубиной не алертятся", parse_mode="HTML")
        schedule_save()
    else:
        await message.answer("❌ Ошибка. Пример: /mt 500 (0 = выключить)")


@dp.message(Command("mp"))
async def set_min_profit(message: types.Message, command: CommandObject):
    try:
        val = max(0.0, float((command.args or "").replace(",", ".").replace("$", "")))
    except Exception:
        await message.answer("❌ Пример: /mp 5 — присылать только сигналы с чистой прибылью от 5$ (0 = выключить)")
        return
    settings["min_profit_usd"] = val
    await message.answer(
        "✅ Фильтр мин. прибыли <b>ВЫКЛЮЧЕН</b>" if val == 0 else
        f"✅ Сигналы только с чистой прибылью от <b>{val:g}$</b> (после торговых комиссий и вывода)",
        parse_mode="HTML")
    schedule_save()


@dp.message(Command("cd"))
async def set_cooldown(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args and command.args.isdigit():
        settings["cooldown_min"] = int(command.args)
        await message.answer(f"✅ Пауза между повторными алертами: <b>{settings['cooldown_min']} мин</b>", parse_mode="HTML")
        schedule_save()
    else:
        await message.answer("❌ Ошибка. Пример: /cd 10")


@dp.message(Command("int"))
async def set_interval(message: types.Message, command: CommandObject):
    try:
        val = max(2, int(float((command.args or "").replace(",", "."))))
    except Exception:
        await message.answer("❌ Пример: /int 4 (секунд между проходами сканера, минимум 2)")
        return
    settings["check_interval"] = val
    await message.answer(f"✅ Сканер проверяет спреды каждые <b>{val} сек</b>", parse_mode="HTML")
    schedule_save()


@dp.message(Command("dir"))
async def toggle_direction(message: types.Message):
    settings["scan_gate_to_htx"] = not settings["scan_gate_to_htx"]
    state = "HTX→Gate и Gate→HTX" if settings["scan_gate_to_htx"] else "только HTX→Gate"
    await message.answer(f"✅ Направления сигналов: <b>{state}</b>", parse_mode="HTML")
    schedule_save()


@dp.message(Command("fee"))
async def set_fees(message: types.Message, command: CommandObject):
    args = (command.args or "").replace(",", ".").split()
    try:
        settings["fee_htx_pct"] = abs(float(args[0]))
        settings["fee_gate_pct"] = abs(float(args[1]))
    except Exception:
        await message.answer(
            f"❌ Пример: /fee 0.2 0.2 — комиссия taker на HTX и на Gate в %\n"
            f"Сейчас: HTX {settings['fee_htx_pct']}%, Gate {settings['fee_gate_pct']}%")
        return
    await message.answer(f"✅ Комиссии для чистого спреда: HTX <b>{settings['fee_htx_pct']}%</b>, "
                         f"Gate <b>{settings['fee_gate_pct']}%</b>", parse_mode="HTML")
    schedule_save()


@dp.message(Command("ca"))
async def toggle_contract_check(message: types.Message):
    settings["check_contracts"] = not settings["check_contracts"]
    await message.answer(
        f"✅ Отсев монет с РАЗНЫМИ контрактами на HTX и Gate: "
        f"<b>{'ВКЛЮЧЁН' if settings['check_contracts'] else 'ВЫКЛЮЧЕН'}</b>", parse_mode="HTML")
    schedule_save()


@dp.message(Command("tr"))
async def toggle_transfer_filter(message: types.Message):
    settings["chat_id"] = message.chat.id
    settings["require_transferable"] = not settings["require_transferable"]
    state = "ВКЛЮЧЕН" if settings["require_transferable"] else "ВЫКЛЮЧЕН"
    await message.answer(
        f"✅ Фильтр по доступности перевода: <b>{state}</b>\n"
        f"<i>Сигнал проходит, только если есть одна сеть, где открыт вывод на бирже покупки и "
        f"депозит на бирже продажи. Статусы HTX — со слов HTX (бывают неточны).</i>",
        parse_mode="HTML")
    schedule_save()


@dp.message(Command("b"))
async def add_blacklist(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if command.args:
        pair = normalize_pair(command.args)
        base = pair[:-4]
        if pair in blacklist:
            blacklist.discard(pair)
            extra = ""
            hv = halal_checker.cached(base)
            if hv and hv.get("status") == halal.HARAM:
                # Ручное решение главнее автоматики: больше не проверяем и не блокируем.
                halal_ignore.add(base)
                extra = "\n🕌 Её туда отправил харам-вердикт — больше не проверяю и не блокирую (вернуть в ЧС: /b " + base + ")"
            await message.answer(f"✅ <b>{pair}</b> убран из ЧС (сейчас в ЧС: {len(blacklist)}){extra}", parse_mode="HTML")
        else:
            blacklist.add(pair)
            halal_ignore.discard(base)
            await message.answer(f"🚫 <b>{pair}</b> в ЧС (сейчас в ЧС: {len(blacklist)})", parse_mode="HTML")
        schedule_save()
    else:
        await message.answer("❌ Ошибка. Пример: /b BTC (повторный вызов уберёт монету из ЧС). Список ЧС — /bl")


@dp.callback_query(lambda c: (c.data or "").startswith("bl:"))
async def blacklist_button(callback: types.CallbackQuery):
    """Кнопка «В ЧС» под сигналом: монета больше не приходит в сигналах (убрать — /b МОНЕТА)."""
    pair = normalize_pair(callback.data[3:])
    already = pair in blacklist
    blacklist.add(pair)
    halal_ignore.discard(pair[:-4])
    schedule_save()
    await callback.answer(f"{pair[:-4]} уже в ЧС" if already else f"🚫 {pair[:-4]} в ЧС — сигналов по ней больше не будет")
    try:  # кнопку ЧС под этим сигналом заменяем пометкой, остальные кнопки оставляем
        kb = callback.message.reply_markup.inline_keyboard if callback.message and callback.message.reply_markup else []
        rows = [[b for b in row if not (b.callback_data or "").startswith("bl:")] for row in kb]
        rows = [r for r in rows if r] + [[InlineKeyboardButton(text=f"🚫 в ЧС (убрать: /b {pair[:-4]})",
                                                                 callback_data="noop")]]
        await callback.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
    except Exception:
        pass


@dp.callback_query(lambda c: c.data == "noop")
async def noop_button(callback: types.CallbackQuery):
    await callback.answer()


BL_RECHECK_PAUSE = 4.0  # между вопросами халяль-боту: спрашиваем с обычного аккаунта, частить нельзя
_bl_recheck = {"on": False}


async def bl_recheck():
    """Перепроверяет чёрный список: монеты из него сканер пропускает раньше халяль-проверки, поэтому сами они заново
    не спрашиваются никогда. Ничего не возвращает само: итог — сообщением с кнопками (часть монет ты мог убрать сюда
    не из-за халяльности). Свежие вердикты берёт из кэша, поэтому после перезапуска продолжает, а не начинает сначала."""
    if _bl_recheck["on"]:
        return None
    _bl_recheck["on"] = True
    try:
        coins, out = sorted(p[:-4] for p in blacklist), {}
        for attempt in range(2):
            for coin in coins:
                if coin in out and not out[coin].get("transient"):
                    continue
                if f"{coin}USDT" not in blacklist:
                    out.pop(coin, None)
                    continue
                v = halal_checker.cached(coin) if not attempt else None
                if v is None or v.get("transient"):
                    for _ in range(60):  # Telegram просит подождать или юзербот переподключается
                        if halal_checker.ready and not ub.cooldown_left():
                            break
                        await asyncio.sleep(min(60, max(5, ub.cooldown_left())))
                    v = await halal_checker.check(coin, fresh=True)
                    await asyncio.sleep(BL_RECHECK_PAUSE)
                out[coin] = v
        groups = {"halal": [], "none": [], "haram": [], "silent": []}
        for coin, v in out.items():
            groups["halal" if v["status"] == halal.HALAL else "haram" if v["status"] == halal.HARAM else
                   "none" if v.get("no_ruling") else "silent"].append(coin)
        settings["bl_found"] = {"halal": groups["halal"], "none": groups["none"]}
        settings["bl_rechecked"] = time.time()
        schedule_save()
        return groups
    finally:
        _bl_recheck["on"] = False


def bl_report(g):
    names = lambda k: html.escape(", ".join(g[k]) or "нет")
    text = (f"🕌 <b>Перепроверил чёрный список: {sum(map(len, g.values()))}</b>\n\n"
            f"✅ <b>Халяль ({len(g['halal'])}):</b> {names('halal')}\n\n"
            f"❔ <b>Хукма нет ({len(g['none'])}):</b> {names('none')}\n\n"
            f"❌ <b>Харам или сомнительные ({len(g['haram'])}):</b> {names('haram')}"
            + (f"\n\n💤 <b>Бот не ответил ({len(g['silent'])}):</b> {names('silent')}" if g["silent"] else "")
            + "\n\nСам ничего не возвращал: какие-то монеты ты мог убрать сюда по другой причине."
            + ("\nМонеты без хукма после возврата всё равно не торгуются: раз в сутки спрашиваю о них заново, "
               "и только если станут халяль — пойдут сигналы." if g["none"] and settings["halal_only"] else ""))
    rows = [[InlineKeyboardButton(text=f"{t} ({len(g[k])})", callback_data=f"blret:{k}")]
            for k, t in (("halal", "✅ Вернуть халяльные"), ("none", "❔ Вернуть те, где нет хукма")) if g[k]]
    return text, InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


async def bl_recheck_send():
    g = await bl_recheck()
    if g is None or not settings["chat_id"]:
        return
    text, kb = bl_report(g)
    await _send_alert(settings["chat_id"], text, kb)


async def bl_recheck_once():
    """Один раз после обновления — без команды."""
    if settings.get("bl_rechecked") or not blacklist or not state_loaded["ok"]:
        return
    for _ in range(60):
        if halal_checker.ready:
            return await bl_recheck_send()
        await asyncio.sleep(10)


@dp.callback_query(lambda c: (c.data or "").startswith("blret:"))
async def bl_return_button(callback: types.CallbackQuery):
    kind = callback.data[6:]
    coins = [c for c in (settings.get("bl_found") or {}).get(kind) or [] if f"{c}USDT" in blacklist]
    if kind == "halal":  # вердикт мог смениться, пока кнопка ждала
        coins = [c for c in coins if (halal_checker.cache.get(c) or {}).get("status") == halal.HALAL]
    blacklist.difference_update(f"{c}USDT" for c in coins)  # halal_ignore не трогаем: станет харам — снова заблокирует
    schedule_save()
    await callback.answer(f"Вернул: {len(coins)}" if coins else "Уже возвращены")
    if coins and callback.message:
        await callback.message.answer(f"✅ Вернул из чёрного списка ({len(coins)}): {html.escape(', '.join(coins))}\n"
                                      f"Осталось в нём: {len(blacklist)}. Убрать обратно: /b МОНЕТА", parse_mode="HTML")


@dp.message(Command("bl"))
async def list_blacklist(message: types.Message, command: CommandObject = None):
    if command and (command.args or "").strip().lower() == "check":
        if not halal_checker.ready:
            await message.answer(f"⚠️ Юзербот: {html.escape(ub.describe())}")
        elif _bl_recheck["on"]:
            await message.answer("⏳ Уже перепроверяю чёрный список, итог пришлю сюда.")
        else:
            await message.answer(f"⏳ Перепроверяю чёрный список ({len(blacklist)}), это минут 10–15. Итог пришлю сюда.")
            t = asyncio.create_task(bl_recheck_send())
            _background_tasks.add(t)
            t.add_done_callback(_background_tasks.discard)
        return
    if not blacklist:
        await message.answer("🚫 Чёрный список пуст")
        return
    coins = "\n".join(f"• {p}" for p in sorted(blacklist))
    await message.answer(f"🚫 <b>Чёрный список ({len(blacklist)}):</b>\n{coins}\n\nПерепроверить на халяльность: /bl check", parse_mode="HTML")


def ex_menu_text():
    lines = ["⚙️ <b>Биржи для сигналов</b>",
             "Слева — где покупать, справа — где продавать. Нажми, чтобы включить ✅ / выключить.", ""]
    for k, title in exchanges.TITLES.items():
        st = exchanges.status[k]
        if not (ex_on("buy", k) or ex_on("sell", k)):
            continue
        lines.append(f"{title}: " + (f"✅ данные идут, пар {st['pairs']}" if st["ok"] else f"⚠️ {html.escape(str(st['err']))}"))
    bx = exchanges._nets_cache["bingx"]
    lines.append("Сети BingX: " + ("✅ по ключу" if exchanges.BINGX["key"] and not bx.get("err") else
                                   f"⚠️ {html.escape(str(bx.get('err')))}" if exchanges.BINGX["key"] else
                                   "❔ нужен ключ только на чтение — /arb_key bingx КЛЮЧ СЕКРЕТ"))
    lines += ["", "Бот сам возит HTX → Gate / Bybit / BingX и BingX → Gate / Bybit. Остальные связки — только сигналы для ручной сделки. "
              "Сигнал не придёт, если на одной из бирж перевод закрыт."]
    return "\n".join(lines)


def ex_menu_kb():
    rows = [[InlineKeyboardButton(text="Покупка", callback_data="noop"),
             InlineKeyboardButton(text="Продажа", callback_data="noop")]]
    for k, title in EX_ALL.items():
        rows.append([InlineKeyboardButton(text=f"{title} {'✅' if ex_on(side, k) else '▫️'}", callback_data=f"exm:{side}:{k}")
                     for side in ("buy", "sell")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@dp.message(Command("ex"))
async def ex_cmd(message: types.Message):
    """Меню бирж: где покупать и где продавать в сигналах."""
    await message.answer(ex_menu_text(), parse_mode="HTML", reply_markup=ex_menu_kb())


@dp.callback_query(lambda c: (c.data or "").startswith("exm:"))
async def ex_menu_button(callback: types.CallbackQuery):
    try:
        _, side, k = callback.data.split(":")
        if side not in ("buy", "sell") or k not in EX_ALL:
            raise ValueError
    except ValueError:
        await callback.answer()
        return
    d = settings.setdefault(f"{side}_ex", {})
    d[k] = not ex_on(side, k)
    schedule_save()
    await callback.answer(f"{EX_ALL[k]}: {'покупка' if side == 'buy' else 'продажа'} {'вкл' if d[k] else 'выкл'}")
    try:
        await callback.message.edit_text(ex_menu_text(), parse_mode="HTML", reply_markup=ex_menu_kb())
    except Exception:
        pass


# ---------- Главное меню (кнопки внизу чата) ----------
MENU = {"home": "🤖 Главная", "coins": "🪙 Монеты", "money": "💸 Деньги", "sig": "📡 Сигналы", "stats": "📈 Прибыль",
        "set": "⚙️ Настройки"}
# Прежние кнопки: у кого они ещё внизу чата, работают как раньше.
OLD_MENU = {"⚙️ Биржи": "ex", "💸 Порог спреда": "sig", "💰 Объём": "sig", "🧮 Комиссия": "sigmore", "🚫 Чёрный список": "bl",
            "📊 Статус": "s", "🤖 Автоарбитраж": "home", "📖 Справка": "help"}
MENU_KEYS = {**OLD_MENU, **{t: k for k, t in MENU.items()}}


def main_menu():
    k = list(MENU.values())
    return types.ReplyKeyboardMarkup(keyboard=[[types.KeyboardButton(text=k[i]), types.KeyboardButton(text=k[i + 1])]
                                               for i in range(0, len(k), 2)],
                                     resize_keyboard=True, is_persistent=True)


menu_pending = {}  # chat_id -> (что вводим, когда спросили)


@dp.message(Command("menu"))
async def menu_cmd(message: types.Message):
    await message.answer("Меню внизу чата 👇 (убрать — /menu off)", reply_markup=main_menu()) \
        if (message.text or "").strip().lower() != "/menu off" else \
        await message.answer("Меню убрано. Вернуть — /menu", reply_markup=types.ReplyKeyboardRemove())


@dp.message(lambda m: (m.text or "") in MENU_KEYS)
async def menu_button(message: types.Message):
    key = MENU_KEYS[message.text]
    settings["chat_id"] = message.chat.id
    if key == "ex":
        await ex_cmd(message)
    elif key == "s":
        await status_cmd(message)
    elif key == "help":
        await help_cmd(message)
    elif await arbitrage._guard(message):
        await panel.show(message, key)


@dp.message(F.text.regexp(r"^\s*\d+(?:[.,]\d+)?(?:\s+\d+(?:[.,]\d+)?)?\s*%?\s*$"))
async def menu_value(message: types.Message):
    """Ответ числом на кнопку меню. Не наш ответ — пропускаем дальше (например, процент для кнопки «➕»)."""
    p = menu_pending.get(message.chat.id)
    if not p or time.time() - p[1] > 600:
        raise SkipHandler
    menu_pending.pop(message.chat.id, None)
    nums = [abs(float(x.replace(",", "."))) for x in re.findall(r"\d+(?:[.,]\d+)?", message.text)]
    if p[0] == "sp":
        settings["spread_percent"] = nums[0]
        text = f"✅ Сигнал от чистого спреда <b>{nums[0]:g}%</b>"
    elif p[0] == "v":
        settings["min_volume"] = int(nums[0])
        text = f"✅ Мин. объём за сутки: <b>{int(nums[0]):,}$</b>"
    else:
        if len(nums) < 2:
            await message.answer("❌ Нужно два числа: HTX и Gate, например 0.2 0.2")
            return
        settings["fee_htx_pct"], settings["fee_gate_pct"] = nums[0], nums[1]
        text = f"✅ Комиссии: HTX <b>{nums[0]:g}%</b>, Gate <b>{nums[1]:g}%</b>"
    schedule_save()
    await message.answer(text, parse_mode="HTML", reply_markup=main_menu())


@dp.message(Command("halal"))
async def halal_cmd(message: types.Message, command: CommandObject):
    """/halal — статус; on|off; only|all; /halal MBL — проверить сейчас в обход кэша."""
    arg = (command.args or "").strip()
    low = arg.lower()
    if low in ("on", "вкл"):
        settings["halal_check"] = True
        schedule_save()
        await message.answer(f"🕌 Халяль-проверка: <b>{halal_mode()}</b>", parse_mode="HTML")
        return
    if low in ("off", "выкл"):
        settings["halal_check"] = False
        settings["halal_only"] = False
        schedule_save()
        await message.answer("🕌 Халяль-проверка выключена (и строгий режим тоже). "
                             "Автоарбитраж всего рынка без неё не покупает — он берёт только подтверждённые халяль.")
        return
    if low == "only":
        settings["halal_check"] = True
        settings["halal_only"] = True
        schedule_save()
        warn = "" if halal_checker.ready else (
            "\n⚠️ Юзербот не подключён — в строгом режиме сигналов не будет совсем: "
            + html.escape(ub.describe()))
        await message.answer("🕌 Строгий режим: сигналы только по подтверждённым халяль. "
                             "Харам — в ЧС, «не проверено» — пропускаю (в ЧС не кладу).\n"
                             "Обычный режим: /halal all" + warn, parse_mode="HTML")
        return
    if low == "all":
        settings["halal_only"] = False
        schedule_save()
        await message.answer(f"🕌 Обычный режим: <b>{halal_mode()}</b>", parse_mode="HTML")
        return
    if arg:
        base = re.sub(r"[^A-Z0-9]", "", arg.upper())
        if base.endswith("USDT") and len(base) > 4:
            base = base[:-4]
        if not base:
            await message.answer("❌ Пример: /halal MBL")
            return
        if not halal_checker.ready:
            await message.answer(f"⚠️ Юзербот: {html.escape(ub.describe())}")
            return
        queue = " (сначала дождусь текущей проверки)" if ub.busy else ""
        await message.answer(f"⏳ Спрашиваю @{halal.BOT} про <b>{base}</b>…{queue}", parse_mode="HTML")
        v = await halal_checker.check(base, fresh=True)
        schedule_save()
        verdict = {halal.HARAM: f"❌ {v.get('note') or 'харам (غير مباح)'} — сигналы по ней будут блокироваться",
                   halal.HALAL: "✅ халяль (مباح)"}.get(v["status"], f"❔ не проверено: {v.get('note')}")
        extra = ""
        if v.get("link"):
            extra += f"\n🔗 {v['link']}"
        if v.get("source"):
            extra += f"\nИсточник: {v['source']}"
        if base in halal_ignore:
            extra += "\nℹ️ Ты возвращал её из ЧС вручную — автоматически не блокирую"
        await message.answer(html.escape(f"🕌 {base}: {verdict}{extra}"), disable_web_page_preview=True)
        return
    await message.answer(
        f"🕌 <b>Халяль-проверка</b>: {halal_mode()}\n"
        f"Юзербот: {html.escape(ub.describe())}\n"
        f"В кэше вердиктов: {len(halal_checker.cache)} · харам → ЧС: {halal_stats['blocked']} · "
        f"пропущено строгим режимом: {halal_stats['skipped']}\n"
        f"Возвращены вручную: {html.escape(', '.join(sorted(halal_ignore)) or 'нет')}\n\n"
        "/halal on | off — вкл/выкл проверку\n"
        "/halal only — только халяль (неизвестные тоже отсеивать)\n"
        "/halal all — обычный режим (блок только харам)\n"
        "/halal MBL — проверить монету прямо сейчас\n"
        "/ask SpreaderApp DGB | Спот — спросить бота через юзербот (и нажать кнопку), увидеть сырой ответ",
        parse_mode="HTML")


@dp.message(Command("ask"))
async def ask_cmd(message: types.Message, command: CommandObject):
    """/ask SpreaderApp DGB — отправить текст боту от имени юзербота и показать сырой ответ."""
    parts = (command.args or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("Пример: /ask SpreaderApp DGB | Спот  ·  /ask CryptoGulfHalal_Bot MBL\n"
                             "После «|» — кнопка, которую нажать под ответом.")
        return
    bot_name, text = parts[0].lstrip("@"), parts[1]
    button = None
    if "|" in text:  # /ask SpreaderApp ETC | Спот — нажать кнопку под ответом
        text, button = [x.strip() for x in text.split("|", 1)]

    seen = {"buttons": [], "pressed": None, "msgs": {}}

    def observe(msg):
        media = getattr(msg, "media", None)
        txt = getattr(msg, "raw_text", None) or ""
        urls = [getattr(b, "url", None) for row in (getattr(msg, "buttons", None) or []) for b in row]
        seen["msgs"][msg.id] = (f"#{msg.id}: текст {len(txt)} симв."
                                + (f", вложение {type(media).__name__}" if media else "")
                                + (", отредактировано" if getattr(msg, "edit_date", None) else "")
                                + (f", ссылки: {', '.join(u for u in urls if u)[:200]}" if any(urls) else "")
                                + (f" — «{txt[:60]}»" if txt else ""))

    def press(msg):
        rows = getattr(msg, "buttons", None) or []
        names = [getattr(btn, "text", "") or "" for row in rows for btn in row]
        if names:
            seen["buttons"] = names
        if not button:
            return None
        # У юзербота может быть другой язык Telegram: «Спот» ↔ «Spot» и т.п.
        alias = {"спот": "spot", "spot": "спот", "перп": "perp", "perp": "перп"}
        want = {button.lower(), alias.get(button.lower(), button.lower())}
        for row in rows:
            for btn in row:
                if any(w in (getattr(btn, "text", "") or "").lower() for w in want):
                    seen["pressed"] = btn.text
                    return btn
        return None
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", bot_name):
        await message.answer("❌ Имя бота: латиница, цифры, _ (например SpreaderApp)")
        return
    if not ub.ready:
        await message.answer(f"⚠️ Юзербот: {html.escape(ub.describe())}")
        return
    queue = " (жду очереди)" if ub.busy else ""
    await message.answer(f"⏳ Спрашиваю @{bot_name}: {html.escape(text)}…{queue}", parse_mode="HTML")
    reply, note = await ub.ask(bot_name, text, lambda t: False, reply_timeout=12, tag="ASK", press=press,
                               observe=observe)
    info = ""
    if seen["buttons"]:
        info += "\n🔘 Кнопки под ответом: " + html.escape(" · ".join(seen["buttons"]))
    if seen["msgs"]:
        info += "\n🧾 Сообщения бота (последнее состояние):\n" + html.escape("\n".join(seen["msgs"].values()))[:1500]
    if button:
        info += ("\n👆 Нажал: " + html.escape(seen["pressed"])) if seen["pressed"] else \
                ("\n⚠️ Кнопку «" + html.escape(button) + "» не нашёл")
    if reply is None:
        await message.answer(f"❔ Ответа нет: {html.escape(note)}{info}", parse_mode="HTML")
        return
    await message.answer(f"📨 @{bot_name} ответил (сырой текст):\n<pre>{html.escape(reply[:3400])}</pre>{info}",
                         parse_mode="HTML")


@dp.message(Command("mute"))
async def mute_coin(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if not command.args:
        await message.answer("❌ Ошибка. Пример: /mute BTC 30 (замьютить BTCUSDT на 30 минут)")
        return
    parts = command.args.split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("❌ Ошибка. Пример: /mute BTC 30 (монета + минуты)")
        return
    pair = normalize_pair(parts[0])
    minutes = int(parts[1])
    muted_until[pair] = time.time() + minutes * 60
    schedule_save()
    await message.answer(f"🔇 <b>{pair}</b> замьючена на <b>{minutes} мин</b> (алертов по ней не будет до истечения)", parse_mode="HTML")


@dp.message(Command("unmute"))
async def unmute_coin(message: types.Message, command: CommandObject):
    settings["chat_id"] = message.chat.id
    if not command.args:
        await message.answer("❌ Ошибка. Пример: /unmute BTC")
        return
    pair = normalize_pair(command.args)
    if pair in muted_until:
        del muted_until[pair]
        schedule_save()
        await message.answer(f"🔊 <b>{pair}</b> размьючена досрочно", parse_mode="HTML")
    else:
        await message.answer(f"ℹ️ <b>{pair}</b> и так не в муте", parse_mode="HTML")


def _server_host():
    """Имя сервера для ссылки — из настройки Caddy (первая строка: «имя {»)."""
    try:
        with open("/etc/caddy/Caddyfile") as f:
            m = re.search(r"^\s*([a-z0-9][a-z0-9.-]+\.[a-z]{2,})\s*\{", f.read(), re.M)
        if m:
            return m.group(1)
    except OSError:
        pass
    return f"{socket.gethostname()}.hstgr.cloud"


@dp.message(Command("upload"))
async def upload_cmd(message: types.Message):
    """Одноразовая ссылка, чтобы перенести данные из Upstash файлом."""
    if not localstore.enabled():
        await message.answer("Бот работает не на своём сервере — загружать некуда.")
        return
    if localstore.ready():
        await message.answer("Данные уже на сервере, загружать ничего не надо.")
        return
    url = f"https://{_server_host()}/ops/upload/{localstore.new_upload()}"
    await message.answer(
        "<b>Перенос данных из Upstash файлом</b>\n\n"
        "1. console.upstash.com → твоя база → вкладка <b>Backups</b>\n"
        "2. <b>Backup &amp; Export</b> → <b>Export</b>, подожди и нажми <b>Download</b>\n"
        "3. Нажми кнопку ниже и выбери скачанный файл\n\n"
        "⚠️ В файле ключи бирж: никому его не пересылай, после переноса удали с телефона. Ссылка только для тебя, работает час.",
        parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📤 Загрузить файл", url=url)]]))


@dp.message(Command("s"))
async def status_cmd(message: types.Message):
    stable_display = "Выкл" if settings["spread_stable_sec"] == 0 else f"{settings['spread_stable_sec']} сек"
    turnover_display = "Выкл" if settings["min_turnover_usd"] == 0 else f"{settings['min_turnover_usd']:,.0f}$"
    spm_display = "Выкл (общий /sp)" if settings["spread_percent_gate_to_htx"] == 0 else f"{settings['spread_percent_gate_to_htx']}%"
    spmax_display = "Выкл" if settings["max_spread_percent"] == 0 else f"{settings['max_spread_percent']}%"
    if localstore.enabled() and localstore.ready() and state_loaded["ok"]:
        upstash_line = "<b>на сервере бота</b>, копия раз в сутки"
    elif not UPSTASH_REDIS_REST_URL:
        upstash_line = ("<b>⚠️ НЕ НАСТРОЕН</b> — настройки слетят при перезапуске Render "
                        "(задай их через переменные BOT_*, они переживают рестарт)")
    elif redis_state["err"] or not state_loaded["ok"]:
        upstash_line = (f"<b>⚠️ не отвечает</b>: <code>{html.escape(redis_state['err'] or 'состояние не прочитано')}</code> — "
                        f"ничего не сохраняю, пока не прочитаю; пробую раз в минуту")
    else:
        upstash_line = "<b>Подключён</b>"
    await message.answer(
        "📊 <b>Статус</b>\n"
        f"🏷 Сборка: <code>{BUILD_TAG}</code> · коммит <code>{BUILD_COMMIT}</code>\n"
        f"🔀 Мин. % спреда (общий): <b>{settings['spread_percent']}%</b>\n"
        f"🔀 Мин. % спреда Gate→HTX: <b>{spm_display}</b>\n"
        f"🔀 Верхняя отсечка спреда: <b>{spmax_display}</b>\n"
        f"💰 Мин. объём 24ч (обе биржи): <b>{settings['min_volume']:,}$</b>\n"
        f"📦 Мин. сумма для прокрутки: <b>{turnover_display}</b>\n"
        f"💵 Мин. чистая прибыль: <b>{'Выкл' if not settings['min_profit_usd'] else str(settings['min_profit_usd']) + '$'}</b>\n"
        f"⏱ Пауза между повторными алертами: <b>{settings['cooldown_min']} мин</b>\n"
        f"⏳ Стабильность спреда перед алертом: <b>{stable_display}</b>\n"
        f"🚚 Фильтр перевода (только HTX-плечо): <b>{'Вкл' if settings['require_transferable'] else 'Выкл'}</b>\n"
        f"🚫 В чёрном списке: <b>{len(blacklist)} шт.</b>\n"
        f"🕌 Халяль: <b>{halal_mode()}</b> · юзербот {html.escape(ub.describe())}\n"
        f"🔇 В муте сейчас: <b>{len(muted_until)} шт.</b>\n"
        f"💾 Данные: {upstash_line}\n"
        f"📢 Канал: {settings['channel_id'] or 'Не задан'}\n"
        f"🔁 Интервал проверки: {settings['check_interval']} сек\n"
        f"↔️ Направления: {'оба' if settings['scan_gate_to_htx'] else 'только HTX→Gate'}\n"
        f"🧮 Комиссии: HTX {settings['fee_htx_pct']}% · Gate {settings['fee_gate_pct']}%\n"
        f"🛑 В памяти алертов: {len(alert_memory)}\n"
        f"🔗 Общих пар на прошлом проходе: {debug_stats['common_pairs']}"
        , parse_mode="HTML")


@dp.message(Command("debug"))
async def debug_cmd(message: types.Message):
    ts = debug_stats["ts"]
    ago = int(time.time() - ts) if ts else None
    ago_str = f"{ago} сек назад" if ago is not None else "ещё не было прохода"

    gate_status = "✅ ОК" if debug_stats["gate_ok"] else "❌ Ошибка/пусто"
    huobi_status = "✅ ОК" if debug_stats["huobi_ok"] else "❌ Ошибка/пусто"
    htx_transfer_status = "✅ ОК" if debug_stats["htx_transfer_ok"] else "❌ Ошибка/пусто"
    contracts_status = "✅ ОК" if debug_stats["gate_contracts_ok"] else "❌ Ошибка/пусто"

    lines = [
        "🔍 <b>Воронка последнего прохода сканера</b>",
        f"🏷 Сборка: <code>{BUILD_TAG}</code> · коммит <code>{BUILD_COMMIT}</code>",
        f"⚙️ Сейчас активно: /mt={settings['min_turnover_usd']:g} /sp={settings['spread_percent']:g} "
        f"/v={settings['min_volume']:g} /tr={'вкл' if settings['require_transferable'] else 'выкл'}",
        f"⏱ Прошёл: {ago_str}",
        f"📡 Gate (bid/ask + объём): {gate_status}",
        f"📡 HTX (bid/ask + объём): {huobi_status}",
        f"📡 HTX (статус ввода/вывода): {htx_transfer_status}",
        f"📡 Gate (контракты монет): {contracts_status}",
        f"1️⃣ Общих USDT-пар на обеих биржах: {debug_stats['common_pairs']} "
        f"(из них с разным тикером, но тем же контрактом: {debug_stats.get('pairs_by_contract', 0)})",
        f"2️⃣ Прошли мин. объём 24ч на обеих биржах (/v): {debug_stats['passed_volume_floor']}",
        f"3️⃣ Пар с грязным спредом по лучшей цене ≥ {settings['spread_percent']:g}%: {debug_stats['passed_spread_filter']} "
        f"(отсечено как неправдоподобно большой спред > /spmax: {debug_stats['blocked_by_sanity']})",
        f"4️⃣ Прошли фильтр стабильности (/ss): {debug_stats['passed_stability']}",
        f"5️⃣ Прошли сверку контракта и общую сеть (/tr): {debug_stats['passed_transfer_check']} "
        f"(разные контракты: {debug_stats['blocked_by_contract']}, нет открытой общей сети: {debug_stats['blocked_by_transfer']}, "
        f"сети не сопоставились: {debug_stats['route_unmatched']})",
        f"6️⃣ Прошли анти-спам (кулдаун /cd): {debug_stats['passed_cooldown']}",
        f"7️⃣ Чистый спред ≥ /sp после всех комиссий: отсеяно {debug_stats['blocked_by_net']}",
        f"8️⃣ Прошли фильтр мин. оборота по стакану (/mt): {debug_stats['passed_turnover_filter']} "
        f"(без данных о стакане: {debug_stats['blocked_by_unknown_depth']}, "
        f"стакан не загрузился: {debug_stats['depth_fallback']})",
        f"9️⃣ Чистая прибыль ≥ /mp {settings['min_profit_usd']:g}$: отсеяно {debug_stats['blocked_by_profit']}",
        f"📨 Алертов отправлено за этот проход: {debug_stats['alerts_sent']}",
        "🏦 Доп. биржи: " + ", ".join(
            f"{t} {'✅ ' + str(exchanges.status[k]['pairs']) if exchanges.status[k]['ok'] else '⚠️'}"
            for k, t in exchanges.TITLES.items() if ex_on("buy", k) or ex_on("sell", k))
        + f" · связок-кандидатов: {debug_stats.get('multi_candidates', 0)}, отсеяно медианой рынка: "
          f"{debug_stats.get('multi_median_blocked', 0)}, сигналов: {debug_stats.get('multi_alerts', 0)}",
        f"🕌 Халяль: {halal_mode()} · харам → ЧС: {halal_stats['blocked']} · пропущено строгим режимом: "
        f"{halal_stats['skipped']} · юзербот {html.escape(ub.describe())}",
    ]

    hd = debug_stats.get("htx_data") or {}
    if hd:
        ch = hd.get("chains") or 0
        pct = lambda n: f"{n} из {ch} ({n / ch * 100:.0f}%)" if ch else str(n)
        lines += [
            "",
            f"📑 <b>Что HTX отдаёт по сетям</b> ({hd.get('coins', 0)} монет, {ch} сетей):",
            f"   комиссия вывода: основной источник {pct(hd.get('v2_fee', 0))}, "
            f"второй источник добавил ещё {hd.get('v1_fee', 0)}",
            f"   контракт: {pct(hd.get('ca', 0))}",
            f"   расхождения источников: вывод «открыт» в основном, но закрыт во втором — "
            f"{hd.get('w_conflict', 0)}; то же по вводу — {hd.get('d_conflict', 0)} (считаются закрытыми)",
            f"   второй источник (/v1/settings/common/chains): "
            + ("✅ отвечает" if hd.get("v1_ok") else f"❌ {hd.get('v1_err', 'не отвечает')}"),
        ]
        if hd.get("v1_keys"):
            lines.append(f"   его поля: <code>{hd['v1_keys']}</code>")

    skipped_total = (debug_stats["skipped_gate"] + debug_stats["skipped_htx"]
                     + debug_stats["skipped_htx_transfer"])
    if skipped_total:
        lines.append("")
        lines.append(
            f"⚠️ Записей выброшено при разборе ответов: Gate {debug_stats['skipped_gate']}, "
            f"HTX {debug_stats['skipped_htx']}, статусы перевода {debug_stats['skipped_htx_transfer']}"
        )
        if debug_stats["skip_reason"]:
            lines.append(f"   └ причина последней: {debug_stats['skip_reason']}")

    if debug_stats["last_error"]:
        lines.append(f"⚠️ Последняя ошибка: {debug_stats['last_error']}")

    lines.append("")
    lines.append(
        "💡 Если шаг 1 близок к нулю — вероятно, упал запрос к одной из бирж "
        "(смотри статус выше). Если шаг 2→3 сильно обнуляется — попробуй снизить "
        "/sp, спреды >1-2% на ликвидных парах случаются нечасто."
    )

    await message.answer("\n".join(lines), parse_mode="HTML")


# ================= API =================

async def fetch_gate_data():
    """
    Возвращает dict symbol (в формате "BTCUSDT", как у HTX) -> {"bid", "ask", "vol", "bid_qty", "ask_qty"}.
    Один bulk-запрос /spot/tickers: лучшие цены и суточный оборот в USDT по всем парам сразу.
    Объёма на лучшей цене Gate в общем ответе не отдаёт — bid_qty/ask_qty = None
    (это «нет данных», а не «пустой стакан»: фильтр /mt такие пары не режет).
    """
    try:
        async with http_session.get("https://api.gateio.ws/api/v4/spot/tickers", timeout=TIMEOUT_BULK) as resp:
            if resp.status != 200:
                debug_stats["last_error"] = f"Gate tickers HTTP {resp.status}"
                return {}
            data = await resp.json(content_type=None)
    except Exception as e:
        debug_stats["last_error"] = f"Gate запрос: {e}"
        return {}

    result = {}
    for item in data if isinstance(data, list) else []:
        try:
            pair = str(item.get("currency_pair", ""))
            if not pair.endswith("_USDT"):
                continue
            bid = float(item.get("highest_bid") or 0)
            ask = float(item.get("lowest_ask") or 0)
            if bid <= 0 or ask <= 0:
                continue
            result[pair.replace("_", "")] = {
                "bid": bid, "ask": ask, "vol": float(item.get("quote_volume") or 0),
                "bid_qty": None, "ask_qty": None,
            }
        except Exception as e:
            debug_stats["skipped_gate"] += 1
            debug_stats["skip_reason"] = f"Gate tickers: {type(e).__name__} {e}"
            continue

    return result


def _first_num(v):
    """Huobi иногда отдаёт bid/ask как число, иногда как [цена, объём] — берём цену в обоих случаях."""
    if isinstance(v, (list, tuple)):
        return float(v[0]) if v else None
    return float(v)


def _opt_num(v):
    """float или None, если значения нет/оно не число (для необязательных полей)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f > 0 else None


async def fetch_huobi_data():
    """
    Возвращает dict symbol (напр. "BTCUSDT") ->
    {"bid", "ask", "vol", "bid_qty", "ask_qty"}.

    Один bulk-запрос без параметров — все пары сразу. Поле "vol" — суточный
    оборот в quote-валюте (для *usdt пар — в USDT), совпадает по смыслу с
    quote_volume Gate (в базовой валюте у HTX идёт "amount", он нам не нужен).

    ВАЖНО про скорость: этот же ответ содержит bidSize/askSize — объём на лучшей
    цене, то есть ровно то, ради чего раньше по КАЖДОМУ кандидату улетал
    отдельный запрос /market/depth. Берём глубину прямо отсюда — целая сетевая
    фаза сканера (N запросов на проход) исчезает.
    """
    result = {}
    try:
        async with http_session.get("https://api.huobi.pro/market/tickers", headers=HTX_HEADERS, timeout=TIMEOUT_BULK) as resp:
            if resp.status != 200:
                debug_stats["last_error"] = f"HTX tickers HTTP {resp.status}"
                return {}
            payload = await resp.json()
    except Exception as e:
        debug_stats["last_error"] = f"HTX запрос: {e}"
        return {}

    for item in payload.get("data", []):
        try:
            raw_sym = item.get("symbol", "")
            if not raw_sym.endswith("usdt"):
                continue
            sym = raw_sym.upper()  # "btcusdt" -> "BTCUSDT" — тот же ключ, что у пар Gate
            bid = _first_num(item.get("bid"))
            ask = _first_num(item.get("ask"))
            if not bid or not ask or bid <= 0 or ask <= 0:
                continue
            vol = float(item.get("vol", 0.0) or 0.0)  # оборот в USDT за сутки
            result[sym] = {
                "bid": bid, "ask": ask, "vol": vol,
                # None (а не 0), если поля нет — 0 означал бы «стакан пустой» и
                # ошибочно резал бы пару фильтром /mt.
                "last": _opt_num(item.get("close")),  # последняя цена сделки — от неё HTX считает потолок
                "bid_qty": _opt_num(item.get("bidSize")),
                "ask_qty": _opt_num(item.get("askSize")),
            }
        except Exception as e:
            debug_stats["skipped_htx"] += 1
            debug_stats["skip_reason"] = f"HTX tickers: {type(e).__name__} {e}"
            continue

    return result


async def get_gate_contracts():
    """
    Сети монет на Gate — публичный /spot/currencies (все монеты одним ответом, ключ не нужен).
    По каждой сети: код, контракт и открыты ли депозит и вывод именно в этой сети
    (комиссию вывода Gate здесь не отдаёт). Кэш на GATE_CONTRACTS_TTL.
    """
    now = time.time()
    if gate_contracts_cache["data"] and (now - gate_contracts_cache["ts"]) < GATE_CONTRACTS_TTL:
        return gate_contracts_cache["data"]

    try:
        async with http_session.get("https://api.gateio.ws/api/v4/spot/currencies", timeout=TIMEOUT_HEAVY) as resp:
            if resp.status != 200:
                body = await resp.text()
                debug_stats["last_error"] = f"Gate contracts HTTP {resp.status}: {body[:150]}"
                return gate_contracts_cache["data"]
            data = await resp.json(content_type=None)
    except Exception as e:
        debug_stats["last_error"] = f"Gate contracts запрос: {e}"
        return gate_contracts_cache["data"]

    result = {}
    for item in (data if isinstance(data, list) else []):
        try:
            coin = str(item.get("currency", "")).upper()
            if item.get("name"):
                gate_names[coin] = str(item["name"]).strip()
            if item.get("delisted") or "_" in coin:
                continue
            networks = []
            for net in item.get("chains") or []:
                name = net.get("name") or "?"
                names = [name]
                if len(name) > 4 and name.upper().endswith(("EVM", "ETH")):
                    names.append(name[:-3])  # SCROLLETH → SCROLL, ARBEVM → ARB
                if name == "TLOS":
                    names.append("TELOSZERO")  # у Gate «TLOS» — Telos Zero (TelosEVM у неё отдельно), у HTX — TELOSZERO
                networks.append({
                    "network": name,
                    "names": names,
                    "contract": net.get("addr"),
                    "withdraw_fee": None,
                    "withdraw_enable": not (item.get("withdraw_disabled") or net.get("withdraw_disabled")),
                    "deposit_enable": not (item.get("deposit_disabled") or net.get("deposit_disabled")),
                })
            if networks:
                result[coin] = networks
        except Exception:
            continue

    if result:
        gate_contracts_cache["ts"] = now
        gate_contracts_cache["data"] = result
        debug_stats["gate_contracts_ok"] = True
    else:
        debug_stats["gate_contracts_ok"] = False

    return gate_contracts_cache["data"]


def _extract_withdraw_fee(chain):
    """Возвращает (сумма_комиссии, тип) для одной сети HTX, или (None, None), если
    определить не удалось. fixed — фиксированная сумма; circulated/ratio — берём
    минимальную границу комиссии (minTransactFeeWithdraw)."""
    fee_type = chain.get("withdrawFeeType")
    try:
        if fee_type == "fixed":
            return float(chain.get("transactFeeWithdraw", 0) or 0), "фикс"
        if fee_type in ("circulated", "ratio"):
            return float(chain.get("minTransactFeeWithdraw", 0) or 0), "мин"
    except Exception:
        pass
    return None, None


def _v1_flag(v):
    """Флаг из второго источника HTX (de/we): True/False, или None, если поля нет."""
    if v is None or v == "":
        return None
    return str(v).strip().lower() not in ("false", "0", "no", "off")


def _v1_fee(row):
    """Комиссия вывода из второго источника HTX (/v1/settings/common/chains):
    ft — тип, fn — фиксированная сумма. None, если данных нет."""
    try:
        if str(row.get("ft", "")).lower() in ("fixed", "fix") and row.get("fn") not in (None, ""):
            return float(row["fn"]), "фикс"
        if row.get("fn") not in (None, "") and float(row["fn"]) > 0:
            return float(row["fn"]), "фикс"
    except (TypeError, ValueError):
        pass
    return None, None


async def _htx_json(url):
    async with http_session.get(url, headers=HTX_HEADERS, timeout=TIMEOUT_HEAVY) as resp:
        if resp.status != 200:
            body = await resp.text()
            raise RuntimeError(f"HTTP {resp.status}: {body[:150]}")
        return await resp.json()


async def get_htx_transfer_status():
    """
    Статусы ввода/вывода, комиссии и контракты монет на HTX ПО КАЖДОЙ СЕТИ.
    Два публичных источника, склеиваются по (монета, сеть):
      1) /v2/reference/currencies — статусы ввода/вывода и комиссии;
      2) /v1/settings/common/chains — контракт (ca) и запасные комиссия/статусы.
    HTX известен тем, что отдаёт это неполно, поэтому в debug_stats считаем,
    по скольким сетям данные реально пришли (/debug), а в алерте честно пишем,
    чего нет. Кэш на HTX_TRANSFER_TTL.
    """
    now = time.time()
    if htx_transfer_cache["data"] and (now - htx_transfer_cache["ts"]) < HTX_TRANSFER_TTL:
        return htx_transfer_cache["data"]

    v2, v1 = await asyncio.gather(
        _htx_json("https://api.huobi.pro/v2/reference/currencies"),
        _htx_json("https://api.huobi.pro/v1/settings/common/chains"),
        return_exceptions=True,
    )
    if isinstance(v2, Exception):
        debug_stats["last_error"] = f"HTX currencies: {v2}"
        return htx_transfer_cache["data"]

    v1_rows = {}
    stats = {"coins": 0, "chains": 0, "v2_fee": 0, "v1_fee": 0, "ca": 0, "w_conflict": 0, "d_conflict": 0,
             "v1_ok": not isinstance(v1, Exception), "v1_keys": ""}
    if not isinstance(v1, Exception):
        rows = v1.get("data") or []
        for row in rows:
            v1_rows[(str(row.get("currency", "")).lower(), row.get("chain"))] = row
        if rows:
            stats["v1_keys"] = ", ".join(sorted(rows[0].keys()))[:300]
    else:
        stats["v1_err"] = str(v1)[:150]

    result = {}
    for item in v2.get("data", []):
        try:
            coin = item.get("currency", "").upper()
            chains = []
            for ch in item.get("chains", []):
                row = v1_rows.get((coin.lower(), ch.get("chain")), {})
                fee, ftype = _extract_withdraw_fee(ch)
                if fee is not None:
                    stats["v2_fee"] += 1
                else:
                    fee, ftype = _v1_fee(row)
                    if fee is not None:
                        stats["v1_fee"] += 1
                ca = row.get("ca") or row.get("contractAddress") or ch.get("contractAddress")
                if ca:
                    stats["ca"] += 1
                w_ok = ch.get("withdrawStatus") == "allowed"
                d_ok = ch.get("depositStatus") == "allowed"
                if w_ok and _v1_flag(row.get("we")) is False:
                    w_ok = False
                    stats["w_conflict"] += 1
                if d_ok and _v1_flag(row.get("de")) is False:
                    d_ok = False
                    stats["d_conflict"] += 1
                chains.append({
                    "chain": ch.get("chain"),
                    "names": [ch.get("displayName"), ch.get("baseChain"),
                              ch.get("baseChainProtocol"), ch.get("chain")],
                    # Открыто, только если ОБА источника HTX не говорят «закрыто»:
                    # второй источник (we/de) иногда знает о приостановке раньше.
                    "withdraw": w_ok,
                    "deposit": d_ok,
                    "wdesc": (row.get("withdraw-desc") or "").strip(),
                    "fee": fee, "fee_type": ftype, "ca": ca,
                })
            stats["coins"] += 1
            stats["chains"] += len(chains)

            open_w = [c for c in chains if c["withdraw"] and c["fee"] is not None]
            best = min(open_w, key=lambda c: c["fee"]) if open_w else None
            result[coin] = {
                "deposit": any(c["deposit"] for c in chains),
                "withdraw": any(c["withdraw"] for c in chains),
                "fee": best["fee"] if best else None,
                "fee_type": best["fee_type"] if best else None,
                "fee_chain": (best["names"][0] or best["chain"]) if best else None,
                "chains": chains,
            }
        except Exception as e:
            debug_stats["skipped_htx_transfer"] += 1
            debug_stats["skip_reason"] = f"HTX currencies: {type(e).__name__} {e}"
            continue

    if result:
        htx_transfer_cache["ts"] = now
        htx_transfer_cache["data"] = result
        debug_stats["htx_transfer_ok"] = True
        debug_stats["htx_data"] = stats
    else:
        debug_stats["htx_transfer_ok"] = False

    return htx_transfer_cache["data"]


async def get_htx_book(symbol_lower):
    """Стакан HTX целиком (до 150 уровней): (bids, asks) или None при ошибке."""
    url = f"https://api.huobi.pro/market/depth?symbol={symbol_lower}&type=step0"
    try:
        async with http_session.get(url, headers=HTX_HEADERS, timeout=TIMEOUT_DEPTH) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
        tick = data.get("tick") or {}
        bids = [(float(p), float(q)) for p, q in tick.get("bids") or []]
        asks = [(float(p), float(q)) for p, q in tick.get("asks") or []]
        return bids, asks
    except Exception as e:
        debug_stats["last_error"] = f"HTX depth {symbol_lower}: {type(e).__name__} {e}"
        return None


async def get_gate_book(symbol):
    """Стакан Gate (до 100 уровней) по паре "BTCUSDT": (bids, asks) или None при ошибке."""
    pair = f"{symbol[:-4]}_USDT"
    url = f"https://api.gateio.ws/api/v4/spot/order_book?currency_pair={pair}&limit=100"
    try:
        async with http_session.get(url, timeout=TIMEOUT_DEPTH) as resp:
            if resp.status != 200:
                return None
            data = await resp.json(content_type=None)
        bids = [(float(p), float(q)) for p, q in data.get("bids") or []]
        asks = [(float(p), float(q)) for p, q in data.get("asks") or []]
        return bids, asks
    except Exception as e:
        debug_stats["last_error"] = f"Gate depth {symbol}: {type(e).__name__} {e}"
        return None


# ================= UPSTASH (персистентность настроек) =================

# Последняя ошибка Upstash (None — последний запрос прошёл) и прочитано ли
# состояние при старте: пока не прочитано, ничего не пишем — иначе дефолты
# затрут настоящие настройки, как только Upstash снова начнёт отвечать.
redis_state = {"err": None}
state_loaded = {"ok": False}


async def redis_cmd(*args):
    """Одна команда к хранилищу бота: база на сервере (localstore.py). Прежние данные ещё в Upstash — сначала забираем их
    оттуда; не вышло — ошибка: писать в пустую базу нельзя."""
    if not localstore.enabled():
        return await upstash_cmd(*args)
    if not localstore.ready():
        if not UPSTASH_REDIS_REST_URL:
            raise RuntimeError("данные ещё не перенесены на сервер — /upload")
        await localstore.pull(upstash_cmd)
    return await localstore.cmd(*args)


async def upstash_cmd(*args):
    """Одна команда к Upstash Redis через REST API (POST с JSON-массивом
    команды). Возвращает result (None — ключа нет) или None, если Upstash не
    настроен. Ошибку (лимит запросов, неверный токен, обрыв) бросает: «ключа
    нет» и «не смогли прочитать» — разные вещи, путать их нельзя."""
    if not UPSTASH_REDIS_REST_URL or not UPSTASH_REDIS_REST_TOKEN:
        return None
    try:
        async with http_session.post(
            UPSTASH_REDIS_REST_URL,
            json=list(args),
            headers={"Authorization": f"Bearer {UPSTASH_REDIS_REST_TOKEN}"},
            timeout=TIMEOUT_REDIS,
        ) as resp:
            try:
                data = await resp.json(content_type=None)
            except Exception:
                data = {"error": (await resp.text())[:200]}
            if not isinstance(data, dict):
                data = {"error": str(data)[:200]}
            if resp.status != 200 or data.get("error"):
                raise RuntimeError(data.get("error") or f"HTTP {resp.status}")
    except Exception as e:
        err = str(e)[:200] or type(e).__name__
        if redis_state["err"] != err:
            print(f"Upstash ошибка: {err}", flush=True)
        redis_state["err"] = err
        raise
    redis_state["err"] = None
    return data.get("result")


# Event loop держит на задачи только СЛАБЫЕ ссылки: если не сохранить ссылку на
# результат create_task, сборщик мусора может убить задачу прямо посреди
# выполнения, и сохранение в Upstash молча потеряется. Держим ссылки здесь и
# отпускаем по завершении.
_background_tasks = set()


def schedule_save():
    """Fire-and-forget сохранение состояния, но со ссылкой на задачу."""
    task = asyncio.create_task(save_state())
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


def _recent_alerts():
    """Недавние сигналы — чтобы после перезапуска (обновления) бот не слал их заново: пауза /cd продолжается."""
    now = time.time()
    return {k: a for k, a in list(alert_memory.items()) if now - a["last_msg"] < max(settings["cooldown_min"] * 60, REPEAT_MAX_SEC)}


seen_updates = collections.deque(maxlen=200)  # номера обработанных сообщений и нажатий Telegram


@dp.update.outer_middleware()
async def once_only(handler, event, data):
    """После перезапуска Telegram может отдать последнее нажатие ещё раз — второй раз его не выполняем."""
    if event.update_id in seen_updates:
        return None
    seen_updates.append(event.update_id)
    return await handler(event, data)


async def save_session():
    """При остановке: что ждали от тебя (процент, порог) и что уже обработали."""
    now = time.time()
    fresh = lambda d, ts: {str(k): v for k, v in d.items() if now - ts(v) < 600}
    await redis_cmd("SET", "spread_bot:session", json.dumps({
        "t": now, "updates": list(seen_updates), "menu": fresh(menu_pending, lambda v: v[1]),
        "panel": fresh(panel.pending, lambda v: v["ts"]), "add": fresh(arbitrage.pending_add, lambda v: v["ts"]), "go": fresh(arbitrage.pending_go, lambda v: v["ts"])}))


async def load_session():
    """Возвращает, выбрасывать ли накопившиеся нажатия: бот не работал дольше 3 минут — ⚡ за это время устарели."""
    try:
        raw = await redis_cmd("GET", "spread_bot:session")
        x = json.loads(raw) if isinstance(raw, str) else None
        if not x:
            return True
        seen_updates.extend(x.get("updates") or [])
        menu_pending.update({int(k): tuple(v) for k, v in (x.get("menu") or {}).items()})
        panel.pending.update({int(k): v for k, v in (x.get("panel") or {}).items()})
        arbitrage.pending_add.update({int(k): v for k, v in (x.get("add") or {}).items()})
        arbitrage.pending_go.update({int(k): v for k, v in (x.get("go") or {}).items()})
        return time.time() - x["t"] > 180
    except Exception as e:
        print(f"[старт] прошлый сеанс не прочитал: {type(e).__name__} {e}", flush=True)
        return True


async def save_state():
    """Сохраняет settings/blacklist/muted_until/халяль в Upstash. Вызывается сразу
    после любого изменения (fire-and-forget из команд и проверок)."""
    if not (UPSTASH_REDIS_REST_URL or localstore.enabled()) or not state_loaded["ok"]:
        return
    await asyncio.gather(
        redis_cmd("SET", "spread_bot:settings", json.dumps(settings)),
        redis_cmd("SET", "spread_bot:blacklist", json.dumps(list(blacklist))),
        redis_cmd("SET", "spread_bot:muted", json.dumps(muted_until)),
        redis_cmd("SET", "spread_bot:halal", json.dumps({"ignore": sorted(halal_ignore),
                                                          "cache": halal_checker.export_cache()})),
        redis_cmd("SET", "spread_bot:alerts", json.dumps(_recent_alerts())),
        return_exceptions=True,
    )


async def load_state():
    """Восстанавливает состояние из Upstash при старте бота. Если ключей нет
    (первый запуск) или Upstash не настроен — просто ничего не делает, бот
    стартует с дефолтами, как раньше."""
    if not (UPSTASH_REDIS_REST_URL or localstore.enabled()):
        return
    raw_settings, raw_blacklist, raw_muted, raw_halal = await asyncio.gather(
        redis_cmd("GET", "spread_bot:settings"),
        redis_cmd("GET", "spread_bot:blacklist"),
        redis_cmd("GET", "spread_bot:muted"),
        redis_cmd("GET", "spread_bot:halal"),
        return_exceptions=True,
    )
    failed = [r for r in (raw_settings, raw_blacklist, raw_muted, raw_halal) if isinstance(r, Exception)]
    if failed:
        print(f"--- Upstash не ответил, состояние не прочитано: {failed[0]} — "
              f"не сохраняю, пока не прочитаю ---", flush=True)
        return
    try:
        if isinstance(raw_settings, str):
            loaded = json.loads(raw_settings)
            # Переезд с MEXC на Gate: порог и направление переносим, комиссию MEXC — нет
            # (у Gate своя, по умолчанию 0.2%).
            for a, b in (("spread_percent_mexc_to_htx", "spread_percent_gate_to_htx"),
                         ("scan_mexc_to_htx", "scan_gate_to_htx")):
                if a in loaded:
                    loaded.setdefault(b, loaded.pop(a))
            loaded.pop("fee_mexc_pct", None)
            old_extra = loaded.pop("extra_exchanges", None)  # было: одна галочка на биржу → обе стороны
            if isinstance(old_extra, dict):
                for side in ("buy_ex", "sell_ex"):
                    d = loaded.setdefault(side, dict(settings[side]))
                    for k, on in old_extra.items():
                        if not on:
                            d[k] = False
            for side in ("buy_ex", "sell_ex"):  # новые биржи из кода не теряются
                if isinstance(loaded.get(side), dict):
                    loaded[side] = {**settings[side], **loaded[side]}
            settings.update(loaded)  # merge — новые ключи из кода не потеряются
    except Exception as e:
        print(f"Upstash: не удалось разобрать settings: {e}", flush=True)
    try:
        if isinstance(raw_blacklist, str):
            blacklist.clear()
            blacklist.update(json.loads(raw_blacklist))
    except Exception as e:
        print(f"Upstash: не удалось разобрать blacklist: {e}", flush=True)
    try:
        if isinstance(raw_muted, str):
            muted_until.clear()
            muted_until.update(json.loads(raw_muted))
    except Exception as e:
        print(f"Upstash: не удалось разобрать muted: {e}", flush=True)
    try:
        if isinstance(raw_halal, str):
            data = json.loads(raw_halal)
            halal_ignore.clear()
            halal_ignore.update(str(x).upper() for x in data.get("ignore", []))
            halal_checker.import_cache(data.get("cache"))
    except Exception as e:
        print(f"Upstash: не удалось разобрать halal: {e}", flush=True)
    try:
        raw_alerts = await redis_cmd("GET", "spread_bot:alerts")
        if isinstance(raw_alerts, str):
            for k, a in json.loads(raw_alerts).items():
                alert_memory.setdefault(k, a)
    except Exception as e:  # без этого — лишь повтор сигналов, запуску не мешаем
        print(f"Upstash: недавние сигналы не прочитал: {type(e).__name__} {e}", flush=True)
    state_loaded["ok"] = True
    print("--- Состояние восстановлено из Upstash ---", flush=True)


async def retry_load_state():
    """Upstash не ответил при старте — читаем состояние раз в минуту, пока не выйдет."""
    while not state_loaded["ok"]:
        await asyncio.sleep(60)
        await load_state()


# ================= ОСНОВНОЙ ЦИКЛ =================

AUTO_MIN_USD = 10  # меньше такой суммы с нужным спредом автопокупку не начинаем: минимальный ордер биржи


def auto_net(asks, bids, trade_fees, fee_usd):
    """Чистый спред для автопокупки: (процент, на сколько $). Сигнал считается на самую большую сумму с порогом сигнала (1%),
    и процент там всегда около порога. Для покупки ищем сумму, где выходит порог автоарбитража: её и купит бот, дороже не
    берёт. Такой суммы нет — лучший чистый спред на сумме от AUTO_MIN_USD (None — и её нет) и 0 $."""
    r = sq.arb_volume_net(asks, bids, trade_fees, fee_usd or 0.0, float(arbitrage.arb.get("auto_net_pct", 3)), AUTO_MIN_USD)
    return (r["net"], r["cost"]) if r["cost"] is not None else (r["best_net"], 0.0)


def _withdraw_fee_usd(c):
    """Комиссия вывода в $ для кандидата — только по определённой общей сети.
    None = сеть не определена или комиссия неизвестна."""
    route, price = c["route"], c["buy_price"]
    best = route.get("best")
    if route["state"] == "open" and best and best.get("fee") is not None:
        return best["fee"] * price
    hs = c.get("htx_coin_status")
    if c["buy_ex"] == "HTX" and route["state"] == "nodata" and hs and hs.get("fee") is not None:
        return hs["fee"] * price
    return None


def build_pair_map(gate_data, huobi_data, htx_transfer, gate_contracts):
    """Какую пару Gate с какой парой HTX сравнивать: {"ABCUSDT": "ABCNEWUSDT", ...}.

    По умолчанию — одинаковые тикеры, как раньше. Если монета на Gate и монета
    на HTX с ТЕМ ЖЕ адресом контракта торгуются под разными тикерами —
    сравниваем их. Где хоть одна биржа контракта не отдала, остаётся сравнение
    по тикеру. Контракты уже лежат в кэше (два общих запроса на все монеты),
    так что сверка идёт в памяти, без запросов по каждой монете."""
    pair_map = {p: p for p in set(gate_data) & set(huobi_data)}

    ca_to_htx = {}
    for cur, st in htx_transfer.items():
        if f"{cur}USDT" not in huobi_data:
            continue
        for ch in st.get("chains", []):
            ca = sq.norm_contract(ch.get("ca"))
            if ca:
                ca_to_htx.setdefault(ca, set()).add(cur)

    by_contract = 0
    for coin, nets in gate_contracts.items():
        mp = f"{coin}USDT"
        if mp not in gate_data:
            continue
        hits = set()
        for n in nets:
            ca = sq.norm_contract(n.get("contract"))
            if ca:
                hits |= ca_to_htx.get(ca, set())
        if coin in hits or len(hits) != 1:
            continue  # тот же тикер подтверждён контрактом, или сверить не по чему
        hc = hits.pop()
        m, h = gate_data[mp], huobi_data[f"{hc}USDT"]
        m_mid, h_mid = (m["bid"] + m["ask"]) / 2, (h["bid"] + h["ask"]) / 2
        # Тот же контракт, но цена в разы другая — скорее всего другая деноминация
        # пары (1000X против X); такое не сравниваем.
        if m_mid > 0 and h_mid > 0 and abs(m_mid / h_mid - 1) <= 0.5:
            pair_map[mp] = f"{hc}USDT"
            by_contract += 1
    debug_stats["pairs_by_contract"] = by_contract
    return pair_map


_halal_skip_logged = {}  # монета → когда последний раз писали в лог «строгий режим: пропущен»


async def halal_gate(base_coin, pair):
    """Халяль-проверка прямо перед отправкой сигнала: (слать ли, строка для сигнала, вердикт).
    слать: True / False (не слать) / None (отложить до следующего прохода — лимит новых проверок).
    Вердикт — dict халяль-бота или None, если проверка не делалась."""
    if not settings["halal_check"]:
        return True, "", None
    if base_coin in halal_ignore:
        return True, "🕌 Халяль: не проверяется — возвращена из ЧС вручную", None
    if not halal_checker.configured():
        if settings["halal_only"]:
            halal_stats["skipped"] += 1
            print(f"[HALAL] WARN {base_coin}: строгий режим, а юзербот не настроен — сигнал пропущен", flush=True)
            return False, "", None
        return True, f"🕌 Халяль: проверка не настроена на сервисе {html.escape(RENDER_SERVICE)}", None
    if halal_checker.cached(base_coin) is None and ub.ready and not ub.cooldown_left():
        if halal_stats["new_this_pass"] >= HALAL_NEW_PER_PASS:
            return None, "", None  # спросим на следующем проходе
        halal_stats["new_this_pass"] += 1
    v = await halal_checker.check(base_coin)
    if v["status"] == halal.HARAM:
        blacklist.add(pair)
        schedule_save()
        halal_stats["blocked"] += 1
        print(f"[HALAL] ХАРАМ {base_coin}{' (' + v['note'] + ')' if v.get('note') else ''}: сигнал не отправлен, "
              f"монета в ЧС ({v.get('link') or 'без ссылки'})", flush=True)
        return False, "", v
    if v["status"] == halal.HALAL:
        return True, "🕌 Халяль: <b>مباح ✅</b>", v
    if settings["halal_only"]:
        halal_stats["skipped"] += 1
        if time.time() - _halal_skip_logged.get(base_coin, 0) > 3600:  # в лог — раз в час на монету, а не каждые /cd
            _halal_skip_logged[base_coin] = time.time()
            print(f"[HALAL] строгий режим: {base_coin} пропущен — не проверено ({v.get('note')})", flush=True)
        return False, "", v
    return True, f"🕌 Халяль: не проверено ({html.escape(v.get('note') or 'нет ответа')})", v


EX_ALL = {"htx": "HTX", "gate": "Gate", **exchanges.TITLES}


def ex_on(side, ex):
    """Включена ли биржа на стороне side ("buy"/"sell") в меню «⚙️ Биржи»."""
    return bool((settings.get(f"{side}_ex") or {}).get(ex, True))


def halal_mode():
    if not settings["halal_check"]:
        return "выкл"
    return "ТОЛЬКО ХАЛЯЛЬ" if settings["halal_only"] else "вкл (харам → ЧС)"


SIGNAL_MAX_DELAY = 300  # сигнал, который Telegram не дал отправить дольше 5 мин., уже устарел — не шлём


async def _send_alert(chat, text, markup):
    """Отправка сигнала с учётом флуд-контроля Telegram. Раньше при «Too Many Requests» сигнал просто терялся
    (16–17.12: 41 раз). Теперь ждём, сколько просит Telegram (общая пауза с автоарбитражем — arbitrage._tg_flood),
    и пробуем снова; устаревший (старше SIGNAL_MAX_DELAY) не шлём."""
    born = time.time()
    for _ in range(4):
        wait = arbitrage._tg_flood["until"] - time.time()
        if wait > 0:
            if time.time() + wait - born > SIGNAL_MAX_DELAY:
                print(f"[TG] сигнал в {chat} не отправлен: Telegram просит ждать ещё {int(wait)} с — устарел", flush=True)
                return
            await asyncio.sleep(wait)
        try:
            await bot.send_message(chat, text, parse_mode="HTML", reply_markup=markup, disable_web_page_preview=True)
            return
        except TelegramRetryAfter as e:
            arbitrage._tg_flood["until"] = max(arbitrage._tg_flood["until"], time.time() + e.retry_after)
        except Exception as e:
            print(f"Ошибка отправки в {chat}: {e}", flush=True)
            return


def _send_bg(chat, text, markup):
    """Сигнал — в фоне: ожидание флуд-контроля не должно тормозить проход сканера."""
    t = asyncio.create_task(_send_alert(chat, text, markup))
    _background_tasks.add(t)
    t.add_done_callback(_background_tasks.discard)


# Связки с доп. биржами проверяем ВСЕ: закрытые (вывод/депозит) отсеиваются до загрузки стаканов, остаётся ~8,
# максимум за 10 дней — 20 за проход. Предел — только страховка от сбоя данных; если его достигли, первыми идут
# те, что дольше не проверялись (никто не остаётся непроверенным навсегда).
MULTI_MAX_CANDIDATES = 60
_multi_checked = {}      # связка → когда последний раз грузили её стаканы
_multi_closed_log = {}   # связка → когда последний раз писали «закрыта» в данные (/arb_data) — раз в 10 мин.


def _book_gap(q):
    """Разрыв бид/аск, % от бида (нет бида — бесконечный)."""
    return (q["ask"] - q["bid"]) / q["bid"] * 100 if q.get("bid") and q["bid"] > 0 else float("inf")


def htx_unbuyable(hpair, ask):
    """HTX не даст купить по этой цене (потолок цены): сигнал «купи на HTX» был бы ложным."""
    cap = arbitrage.exact_cap(hpair)
    return cap is not None and arbitrage.D(str(ask)) > cap


QUIET_RETRY_SEC = 60
_quiet_tried = {}  # связка → когда «тихо» предлагали автоарбитражу: повтор не чаще раза в минуту


def quiet_auto(key, coin, spread, fees_pct, now, bingx=False):
    """Сигнал слать рано (спред держится меньше /ss или идёт пауза /cd), но новую монету автоарбитраж может взять сразу:
    /ss — условие для сообщений, а не для покупки. Все остальные проверки — те же."""
    a = arbitrage.arb
    if not a.get("auto_on") or not a.get("enabled") or now - _quiet_tried.get(key, 0) < QUIET_RETRY_SEC:
        return False
    if spread < float(a.get("auto_net_pct", 3)) + fees_pct:
        return False
    if bingx:
        return bool(a.get("bx_on", True) and exchanges.BINGX["key"]) and (coin not in arbitrage.deals or arbitrage.deal_smooth(arbitrage.deals[coin]))
    return coin not in a["coins"]


def _net_names(nets):
    """Названия сетей для сигнала: «TELOSZERO, ERC20 (закрыта)»."""
    out = []
    for n in nets or []:
        name = next((x for x in n.get("names") or [] if x), "?")
        shut = not any(n.get(k) for k in ("withdraw", "withdraw_enable", "deposit", "deposit_enable"))
        out.append(html.escape(str(name)) + (" (закрыта)" if shut else ""))
    return ", ".join(out[:5]) or "нет данных"


def _main_route_lines(c, gate_contracts):
    """Сигнал HTX ↔ Gate: (строки о сети и комиссии вывода, строка о контракте)."""
    buy_ex, sell_ex, base_coin, route = c["buy_ex"], c["sell_ex"], c["base_coin"], c["route"]
    withdraw_fee_usd = c["withdraw_fee_usd"]
    from_ex, to_ex = buy_ex, sell_ex
    transfer_lines = []
    best = route.get("best")
    if route["state"] == "open" and best:
        net_name = best["htx"]["names"][0] or best["htx"]["chain"]
        transfer_lines.append(
            f"🚚 Общая сеть: <b>{net_name}</b> — вывод {from_ex} ✅ · депозит {to_ex} ✅")
        if best["htx"].get("wdesc") and buy_ex == "HTX":
            transfer_lines.append(f"ℹ️ HTX о выводе: {best['htx']['wdesc'][:200].replace('<', '')}")
        if best["fee"] is not None:
            transfer_lines.append(
                f"💸 Комиссия вывода с {from_ex}: {best['fee']:g} {base_coin} (~{fmt_money(withdraw_fee_usd)}$)")
        else:
            transfer_lines.append(f"💸 Комиссию вывода {from_ex} не отдал")
    elif route["state"] == "closed":
        transfer_lines.append(f"🚚 ❌ Нет общей сети, где открыт вывод {from_ex} и депозит {to_ex}")
    elif route["state"] == "nomatch":
        transfer_lines.append(
            "🚚 ⚠️ Сети называются по-разному, не знаю, одна ли это сеть: HTX — "
            f"{_net_names((c['htx_coin_status'] or {}).get('chains'))}; Gate — {_net_names(gate_contracts.get(base_coin))}. "
            "Проверь вручную")
    else:
        hs = c["htx_coin_status"]
        leg = "вывод" if buy_ex == "HTX" else "ввод"
        if hs is None:
            transfer_lines.append(f"🚚 HTX ({leg}): ❔ статус неизвестен · Gate: нет данных")
        else:
            ok = hs.get("withdraw" if buy_ex == "HTX" else "deposit")
            transfer_lines.append(f"🚚 HTX ({leg}): {'✅ открыт' if ok else '❌ закрыт'} в какой-то сети · Gate: нет данных")
        if buy_ex == "HTX" and hs and hs.get("fee") is not None:
            transfer_lines.append(f"💸 Комиссия вывода с HTX ({hs.get('fee_chain') or '?'}): {hs['fee']:g} {base_coin} (~{fmt_money(withdraw_fee_usd)}$)")

    if route["contract"] == "ok":
        contract_line = "🔗 Контракт: ✅ совпадает на обеих биржах"
    elif route["contract"] == "mismatch":
        contract_line = "🔗 Контракт: ⛔ РАЗНЫЙ на биржах — скорее всего разные монеты (/ca выключает проверку)"
    else:
        gate_cas = [n["contract"] for n in gate_contracts.get(base_coin, []) if n.get("contract")]
        contract_line = ("🔗 Контракт: ⚠️ не сверен (HTX не отдал) — Gate: "
                         + (", ".join(gate_cas[:2]) if gate_cas else "нет данных"))
    return transfer_lines, contract_line


def _multi_route_lines(coin, b, sl, route, nets, price):
    """Сигнал с доп. биржей: строки о сети, комиссии вывода и контракте."""
    B, S = EX_ALL[b], EX_ALL[sl]
    fee = (route.get("best") or {}).get("fee")
    fee_usd = fee * price if fee is not None else None
    best = route.get("best")
    if route["state"] == "open" and best:
        net_name = (best["buy"].get("names") or ["?"])[0] or "?"
        tline = f"🚚 Общая сеть: <b>{html.escape(net_name)}</b> — вывод {B} ✅ · депозит {S} ✅"
        fline = (f"💸 Комиссия вывода с {B}: {fee:g} {coin} (~{fmt_money(fee_usd)}$)" if fee is not None
                 else f"💸 Комиссию вывода {B} не отдал")
    elif route["state"] == "closed":
        tline, fline = f"🚚 ❌ Нет общей сети, где открыт вывод {B} и депозит {S}", ""
    elif route["state"] == "nomatch":
        tline, fline = (f"🚚 ⚠️ Сети называются по-разному, не знаю, одна ли это сеть: {B} — {_net_names(nets(b, coin))}; "
                        f"{S} — {_net_names(nets(sl, coin))}. Проверь вручную"), ""
    else:
        unknown = [x for x, n in ((B, nets(b, coin)), (S, nets(sl, coin))) if not n]
        bx_err = exchanges._nets_cache["bingx"].get("err")
        bx_why = ""
        if "BingX" in unknown:
            bx_why = (" (BingX — задай ключ на чтение: /arb_key bingx)" if not exchanges.BINGX["key"]
                      else f" (ключ BingX есть, но BingX отказал: {html.escape(bx_err[:100])} — /ex)" if bx_err
                      else f" (BingX не отдал сети по {coin})")
        tline = (f"🚚 ❔ {', '.join(unknown)}: сети неизвестны" + bx_why
                 + f"; на {B if B not in unknown else S} перевод открыт — остальное проверь вручную")
        fline = ""
    cline = {"ok": "🔗 Контракт: ✅ совпадает",
             "mismatch": "🔗 Контракт: ⛔ РАЗНЫЙ — скорее всего разные монеты"}.get(
        route["contract"], "🔗 Контракт: ⚠️ не сверен (биржа его не отдаёт)")
    return [tline, *([fline] if fline else []), cline]


# ---------- кнопка «🔄 Обновить» под сигналом ----------

_last_data = {}      # биржа → {пара: котировка} последнего прохода (для объёма за 24 ч и пересчёта комиссий)
_upd_busy = set()


def _upd_btn(b, sl, pair, hpair=None):
    data = f"upd:{b}:{sl}:{pair}" + (f":{hpair}" if hpair and hpair != pair else "")
    return [InlineKeyboardButton(text="🔄 Обновить", callback_data=data)] if len(data.encode()) <= 64 else []


async def _get_book(ex, pair):
    if ex == "htx":
        return await get_htx_book(pair.lower())
    if ex == "gate":
        return await get_gate_book(pair)
    return await exchanges.book(http_session, ex, pair)


async def refresh_signal(text, b, sl, pair, hpair):
    """Сигнал по свежим стаканам и статусам сетей: (новый текст, спред, чистый спред или None).
    Меняем строки от «💹» до «🔗»; шапку и всё, что ниже (автоарбитраж, рынок, халяль), оставляем."""
    coin, B, S = pair[:-4], EX_ALL[b], EX_ALL[sl]
    at = lambda ex: hpair if ex == "htx" else pair
    bbook, sbook, htx_transfer, gate_contracts = await asyncio.gather(
        _get_book(b, at(b)), _get_book(sl, at(sl)), get_htx_transfer_status(), get_gate_contracts())
    for ex, bk in ((B, bbook), (S, sbook)):
        if not bk or not bk[0] or not bk[1]:
            raise RuntimeError(f"{ex} не отдала стакан")
    ask, bid = bbook[1][0][0], sbook[0][0][0]
    sp = (bid - ask) / ask * 100
    old = text.split("\n")
    start = next(i for i, x in enumerate(old) if x.startswith("💹"))
    end = next(i for i, x in enumerate(old) if i > start and x.startswith("🔗"))
    head, tail = old[:start], old[end + 1:]
    thr = settings["spread_percent"]
    main = {b, sl} == {"htx", "gate"}
    if main:
        if b == "gate":
            thr = settings["spread_percent_gate_to_htx"] if settings["spread_percent_gate_to_htx"] > 0 else thr
        hs = htx_transfer.get(hpair[:-4])
        route = sq.find_route(B, (hs or {}).get("chains", []), gate_contracts.get(coin, []))
        c = {"buy_ex": B, "sell_ex": S, "base_coin": coin, "route": route, "htx_coin_status": hs, "buy_price": ask}
        fee_usd = c["withdraw_fee_usd"] = _withdraw_fee_usd(c)
        trade_fees = settings["fee_htx_pct"] + settings["fee_gate_pct"]
        transfer, contract = _main_route_lines(c, gate_contracts)
        route_lines = [*transfer, contract]
        head = [x for x in head if not x.startswith("🔴")]
        if b == "htx" and (hs is None or route["state"] == "nomatch"):
            head.insert(1, "🔴🔴🔴 <b>НЕ УДАЛОСЬ ПРОВЕРИТЬ, ОТКРЫТ ЛИ ВЫВОД НА HTX</b> 🔴🔴🔴")
        books = [f"{'📥' if n == 'Gate' else '📤'} {n}: bid {fmt_price(k[0][0][0])} / ask {fmt_price(k[1][0][0])}"
                 for n, k in sorted(((B, bbook), (S, sbook)), key=lambda x: x[0])]
        books += [x for x in old[start:end] if x.startswith("💰 Объём")]
    else:
        nets = await _multi_nets({**_last_data, b: _last_data.get(b, {}), sl: _last_data.get(sl, {})}, htx_transfer, gate_contracts)
        route = sq.find_route_any(nets(b, coin), nets(sl, coin), coin)
        fee = (route.get("best") or {}).get("fee")
        fee_usd = fee * ask if fee is not None else None
        fees = {"htx": settings["fee_htx_pct"], "gate": settings["fee_gate_pct"], **exchanges.TAKER_FEE}
        trade_fees = fees[b] + fees[sl]
        route_lines = _multi_route_lines(coin, b, sl, route, nets, ask)

        def vol(ex, icon):
            q = (_last_data.get(ex) or {}).get(pair)
            if q:
                return f" · объём 24ч {fmt_money(q['vol'])}$"
            was = next((x for x in old[start:end] if x.startswith(icon)), "")
            return was[was.index(" · объём"):] if " · объём" in was else ""
        books = [f"📤 {B}: bid {fmt_price(bbook[0][0][0])} / ask {fmt_price(ask)}{vol(b, '📤')}",
                 f"📥 {S}: bid {fmt_price(bid)} / ask {fmt_price(sbook[1][0][0])}{vol(sl, '📥')}"]
    r = sq.arb_volume_net(bbook[1], sbook[0], trade_fees, fee_usd or 0.0, thr)
    if r["cost"] is None:
        net = None
        best = r.get("best_net")
        calc = [f"📦 <b>Спреда уже нет</b>: чистыми ≥ {thr:g}% сейчас не выходит ни на каком объёме",
                f"🧮 Самое большее сейчас: <b>{best:+.2f}%</b> чистыми" if best is not None else
                f"🧮 По лучшей цене за вычетом торговых {trade_fees:g}%: <b>{sp - trade_fees:+.2f}%</b>"]
    else:
        cost, net = r["cost"], r["net"]
        note = (f"торговые {trade_fees:g}% и вывод ~{fmt_money(fee_usd)}$ на {fmt_money(cost)}$" if fee_usd is not None
                else f"торговые {trade_fees:g}%; комиссия вывода неизвестна — не учтена")
        deep = "+ (стакан глубже загруженного)" if main and r["capped"] and max(len(bbook[1]), len(sbook[0])) >= 100 else ""
        calc = [f"📦 Прокрутить с чистым спредом ≥ {thr:g}%: <b>~{fmt_money(cost)}$</b>{deep}, грязный спред на этот объём {r['gross']:+.2f}%",
                f"🧮 Чистый спред ≈ <b>{net:+.2f}%</b> = <b>{cost * net / 100:+,.2f}$</b> с {fmt_money(cost)}$ (минус {note})"]
    tail = [x for x in tail if not x.startswith("🔄 ")]
    while tail and not tail[-1]:
        tail.pop()
    msk = time.strftime("%H:%M:%S", time.gmtime(time.time() + 3 * 3600))
    new = [*head, f"💹 <b>{sp:+.2f}%</b> по лучшей цене · Купить на <b>{B}</b> ({fmt_price(ask)}) → Продать на <b>{S}</b> ({fmt_price(bid)})",
           *calc, "", *books, "", *route_lines, *tail,
           "", f"🔄 Обновлено в {msk} МСК. Сети — по последней проверке (до 30 минут назад), автоарбитраж, рынок и халяль — на момент сигнала"]
    return "\n".join(new), sp, net


@dp.callback_query(lambda c: (c.data or "").startswith("upd:"))
async def refresh_button(callback: types.CallbackQuery):
    """Кнопка «🔄 Обновить» под сигналом: пересчитать его прямо в том же сообщении."""
    _, b, sl, pair, *rest = callback.data.split(":")
    msg = callback.message
    key = (msg.chat.id, msg.message_id) if msg else None
    if not key or key in _upd_busy:
        await callback.answer("Уже обновляю…")
        return
    _upd_busy.add(key)
    try:
        text, sp, net = await asyncio.wait_for(refresh_signal(msg.html_text, b, sl, pair, rest[0] if rest else pair), 12)
        await msg.edit_text(text, parse_mode="HTML", reply_markup=msg.reply_markup, disable_web_page_preview=True)
        say = f"🔄 {pair[:-4]}: {sp:+.2f}%, чистыми {net:+.2f}%" if net is not None else f"🔄 {pair[:-4]}: {sp:+.2f}%, выгоды уже нет"
    except TelegramRetryAfter as e:
        say = f"Telegram просит подождать {e.retry_after} с"
    except Exception as e:
        if "not modified" in str(e).lower():
            say = "Ничего не изменилось"
        else:
            print(f"[обновить] {pair} {b}>{sl}: {type(e).__name__} {e}", flush=True)
            say = f"Не обновил: {e if isinstance(e, RuntimeError) else 'биржа долго не отвечает' if isinstance(e, asyncio.TimeoutError) else 'сбой, нажми ещё раз'}"
    finally:
        _upd_busy.discard(key)
    try:
        await callback.answer(say[:190])
    except Exception:
        pass


REPEAT_GROW = 0.5         # сигнал по той же связке повторяем, если спред вырос хотя бы на столько…
REPEAT_GONE_SEC = 1800    # …или пропадал на полчаса и появился снова…
REPEAT_MAX_SEC = 3 * 3600  # …или прошло три часа


def seen_already(prev, spread, now, cooldown):
    """Об этом спреде уже писали, и ничего нового (TLOS 25.12: 45 одинаковых сигналов за 1 ч 45 мин.)."""
    if not prev:
        return False
    if now - (prev.get("seen") or prev["last_msg"]) >= REPEAT_GONE_SEC:
        prev["back"] = True  # спред пропадал и вернулся — это новый случай, пока о нём не написали
    prev["seen"] = now
    if now - prev["last_msg"] < cooldown:
        return True
    return not prev.get("back") and spread < prev["spread"] + REPEAT_GROW and now - prev["last_msg"] < REPEAT_MAX_SEC


def _keep_auto(coin, venue="gate"):
    """Спред держится, а сигнал не повторяем: монету, взятую с рынка, из списка не убираем."""
    cfg = arbitrage.arb["coins"].get(coin)
    if cfg and cfg.get("auto") and (cfg.get("sell_ex") or "gate") == venue:
        cfg["auto_until"] = time.time() + arbitrage.AUTO_TTL


def _bot_route(b, sl):
    """Связки с доп. биржами, которые бот отрабатывает сам."""
    return (b == "bingx" and sl in ("gate", "bybit")) or (b == "htx" and sl in ("bybit", "bingx"))


def _quiet_mark(key, now):
    for k in [k for k, t in _quiet_tried.items() if now - t > 3600]:
        _quiet_tried.pop(k)
    _quiet_tried[key] = now


async def multi_exchange_pass(gate_data, huobi_data, extra_data, htx_transfer, gate_contracts):
    """Сигналы по связкам с дополнительными биржами (BingX, DigiFinex, Bybit, Bitunix): покупка на одной,
    продажа на другой, хотя бы одна из двух — новая. Фильтры те же, что у основного сканера:
    объём, ЧС/мут, кулдаун, чистый спред по стакану после комиссий, /mt, /mp, сеть, халяль.
    Только сигналы: автоарбитраж по-прежнему HTX→Gate."""
    now = time.time()
    names = {"htx": "HTX", "gate": "Gate", **exchanges.TITLES}
    data = {"htx": huobi_data or {}, "gate": gate_data or {}, **{k: v for k, v in extra_data.items() if v}}
    fees = {"htx": settings["fee_htx_pct"], "gate": settings["fee_gate_pct"], **exchanges.TAKER_FEE}
    _last_data.update(data)
    new = set(extra_data)
    thr, vmin, smax = settings["spread_percent"], settings["min_volume"], settings["max_spread_percent"]
    gap = float(settings.get("max_book_gap_pct", 15) or 0)
    debug_stats["multi_candidates"] = debug_stats["multi_alerts"] = debug_stats["multi_median_blocked"] = 0

    nets = await _multi_nets(data, htx_transfer, gate_contracts)
    pairs = set().union(*[set(data[k]) for k in new if k in data])
    cands, seen, dead = [], set(), []
    quiet = set()

    def dead_route(pair, b, sl):
        """Связка, по которой монету не перевести (или это разные монеты) при включённых фильтрах /tr и /ca."""
        r = sq.find_route_any(nets(b, pair[:-4]), nets(sl, pair[:-4]), pair[:-4])
        if settings["check_contracts"] and r["contract"] == "mismatch":
            return "contract", r
        if settings["require_transferable"] and r["state"] == "closed":
            return "closed", r
        return None, r
    for pair in pairs:
        if pair in blacklist:
            continue
        mute = muted_until.get(pair)
        if mute is not None and now < mute:
            continue
        quotes = {ex: d[pair] for ex, d in data.items() if pair in d and d[pair]["vol"] >= vmin
                  and not (gap > 0 and _book_gap(d[pair]) > gap)}
        if len(quotes) < 2 or not (set(quotes) & new):
            continue
        combos = []
        for b, qb in quotes.items():
            if b == "htx" and htx_unbuyable(pair, qb["ask"]):
                continue
            for sl, qs in quotes.items():
                if b == sl or not ({b, sl} & new) or not ex_on("buy", b) or not ex_on("sell", sl):
                    continue
                sp = (qs["bid"] - qb["ask"]) / qb["ask"] * 100
                if sp >= thr and not (smax > 0 and sp > smax):
                    combos.append((sp, b, sl))
        # Лучшая связка монеты — из тех, где перевод открыт: закрытая с бо́льшим спредом не заслоняет рабочую.
        best = None
        for c in sorted(combos, reverse=True):
            why, r = dead_route(pair, c[1], c[2])
            if why is None:
                best = c
                break
            dead.append((c, pair, why, r))
        if not best:
            continue
        sp, b, sl = best
        key = f"{pair}|{b}>{sl}"
        seen.add(key)
        early = False
        if settings["spread_stable_sec"] > 0:
            first = spread_track.setdefault(key, now)
            early = now - first < settings["spread_stable_sec"]
        prev = alert_memory.get(key)
        known = seen_already(prev, sp, now, settings["cooldown_min"] * 60)
        if known and b == "htx":
            _keep_auto(pair[:-4], sl)
        if early or known:
            if not (_bot_route(b, sl) and quiet_auto(key, pair[:-4], sp, fees[b] + fees[sl], now, bingx=b == "bingx")):
                continue
            quiet.add((pair, b, sl))  # без сообщения — только автоарбитражу
        cands.append((sp, pair, b, sl, prev))
    for k in [k for k in spread_track if "|" in k and k not in seen]:
        spread_track.pop(k, None)  # спред по связке упал ниже порога — отсчёт /ss заново
    dead = [x for x in dead if now - _multi_closed_log.get((x[1], x[0][1], x[0][2]), 0) > 600]
    if not cands and not dead:
        return []
    cands.sort(reverse=True, key=lambda c: c[0])
    names_ = {"htx": "HTX", "gate": "Gate", **exchanges.TITLES}
    log = {}  # (pair, b, sl) → запись для данных (/arb_data): связка доп. бирж и чем кончилась

    def _log(pair, b, sl, sp, out, **kw):
        qb, qs = data[b][pair], data[sl][pair]
        log[(pair, b, sl)] = dict({"c": pair[:-4], "hc": None, "dir": f"{names_[b]}>{names_[sl]}", "sp": round(sp, 3),
                                   "bp": qb["ask"], "spp": qs["bid"], "thr": thr, "usd": None, "avg": None, "net": None,
                                   "fee": None, "route": None, "ca": None, "wu": None, "hv": round(qb["vol"]),
                                   "gv": round(qs["vol"]), "first": None, "out": out, "auto": None}, **kw)
    for (sp, b, sl), pair, why, r in dead:
        _log(pair, b, sl, sp, why, route=r.get("state"), ca=r.get("contract"))
        _multi_closed_log[(pair, b, sl)] = now
    if len(cands) > MULTI_MAX_CANDIDATES:
        cands.sort(key=lambda c: (_multi_checked.get(c[1:4], 0), -c[0]))
        for sp, pair, b, sl, _ in cands[MULTI_MAX_CANDIDATES:]:
            _log(pair, b, sl, sp, "top")  # не вошла в число связок, по которым за проход грузим стаканы
        cands = sorted(cands[:MULTI_MAX_CANDIDATES], reverse=True, key=lambda c: c[0])
    for c in cands:
        _multi_checked[c[1:4]] = now
    for memo in (_multi_checked, _multi_closed_log):
        for k in [k for k, t in memo.items() if now - t > 3600]:
            memo.pop(k)
    debug_stats["multi_candidates"] = len(cands)
    try:
        return await _multi_finish(cands, data, names, fees, thr, _log, log, nets, now, quiet)
    finally:
        try:
            for row in log.values():
                datalog.log.add("sig", row)
        except Exception as e:
            print(f"[datalog] сигналы доп. бирж: {type(e).__name__} {e}", flush=True)


MEDIAN_RECHECK_SEC = 600  # сигнал не прошёл сверку с медианой — столько монету не сверяем снова (каждая сверка —
_median_blocked = {}      # вопрос @SpreaderApp с твоего аккаунта); раньше — если спред вырос. Пара → (когда, спред)


def median_blocked(pair, spread, now):
    t, was = _median_blocked.get(pair) or (0, 0)
    return now - t < MEDIAN_RECHECK_SEC and spread < was + 1


async def market_gate(pair, coin, buy_price, sell_price, spread, sell_ex, fees_pct, thr):
    """Сверка сигнала с медианой рынка (@SpreaderApp): (слать ли, строка для сигнала). Медиана ниже цены продажи больше
    допуска (/arb_markets pct) — задрана одна биржа: шлём, только если и до медианы чистыми остаётся порог сигнала."""
    if not ub.is_configured():
        return True, ""
    try:
        spr = await spreader_checker.check(coin, ref=buy_price)  # цена покупки, а не проверяемая цена продажи
    except Exception as e:
        spr = {"status": "unknown", "note": f"{type(e).__name__} {e}"}
    if spr["status"] != "ok":
        return True, f"📊 Рынок: не проверено ({html.escape(str(spr.get('note') or '')[:80])})"
    ok, why = spreader.verdict(spr, sell_price, spread, None, float(arbitrage.arb.get("auto_median_share", 50)))
    median = spr.get("median")
    real = (float(median) / buy_price - 1) * 100 if median else None
    line = "📊 Рынок: " + html.escape(why.replace("к Gate", f"к {sell_ex}"))
    if real is not None and (spr.get("n") or 0) > 2:
        line += f"\n📊 Спред до медианы рынка: <b>{real:+.2f}%</b>"
    if ok:
        return True, line
    if median and not 0.5 < float(median) / sell_price < 1.5:  # под этим тикером в Spreader другая монета
        return True, "⚠️ 📊 Рынок: " + html.escape(why.replace("к Gate", f"к {sell_ex}"))
    if real is not None and real - fees_pct >= thr:
        return True, "⚠️ " + line
    _median_blocked[pair] = (time.time(), spread)
    return False, line


async def _multi_nets(data, htx_transfer, gate_contracts):
    """Функция (биржа, монета) → сети монеты с вводом/выводом в общем виде (None — биржа не отдаёт). Из кэшей."""
    dfx = await exchanges.nets_digifinex(http_session, data.get("digifinex", {})) if "digifinex" in data else {}
    bxn = await exchanges.nets_bingx(http_session) if "bingx" in data else {}
    byn = await exchanges.nets_bybit(http_session) if "bybit" in data else {}
    bun = await exchanges.nets_bitunix(http_session) if "bitunix" in data else {}

    def nets(ex, coin):
        if ex == "htx":
            return sq.unify_htx((htx_transfer.get(coin) or {}).get("chains")) or None
        if ex == "gate":
            return sq.unify_gate(gate_contracts.get(coin)) or None
        if ex == "digifinex":
            return dfx.get(coin) or None
        if ex == "bingx":
            return bxn.get(coin) or None  # только с ключом /arb_key bingx
        if ex == "bybit":
            return byn.get(coin) or None  # только с ключом /arb_key bybit
        if ex == "bitunix":
            return bun.get(coin) or None
        return None
    return nets


async def _multi_finish(cands, data, names, fees, thr, _log, log, nets, now, quiet=()):
    """Стаканы, чистый спред, халяль, медиана и текст сигнала по связкам с доп. биржами."""

    books = await asyncio.gather(*[asyncio.gather(_get_book(b, pair), _get_book(sl, pair)) for _, pair, b, sl, _ in cands],
                                 return_exceptions=True)
    out = []
    for (sp, pair, b, sl, prev), res in zip(cands, books):
        coin = pair[:-4]
        qb, qs = data[b][pair], data[sl][pair]
        bbook, sbook = (None, None) if isinstance(res, Exception) else res
        if not bbook or not sbook:
            _log(pair, b, sl, sp, "book")
            continue
        if "bitunix" in (b, sl):
            # Цены Bitunix собраны обходом и могут отставать на минуту — дальше считаем и пишем по свежим стаканам.
            if not bbook[1] or not sbook[0]:
                _log(pair, b, sl, sp, "book")
                continue
            qb = dict(qb, ask=bbook[1][0][0], bid=bbook[0][0][0] if bbook[0] else qb["bid"])
            qs = dict(qs, bid=sbook[0][0][0], ask=sbook[1][0][0] if sbook[1] else qs["ask"])
            sp = (qs["bid"] - qb["ask"]) / qb["ask"] * 100
        route = sq.find_route_any(nets(b, coin), nets(sl, coin), coin)
        _log(pair, b, sl, sp, "?", route=route.get("state"), ca=route.get("contract"))
        if settings["check_contracts"] and route["contract"] == "mismatch":
            log[(pair, b, sl)]["out"] = "contract"
            continue
        if settings["require_transferable"] and route["state"] == "closed":
            log[(pair, b, sl)]["out"] = "closed"
            continue
        fee = (route.get("best") or {}).get("fee")
        fee_usd = fee * qb["ask"] if fee is not None else None
        trade_fees = fees[b] + fees[sl]
        r = sq.arb_volume_net(bbook[1], sbook[0], trade_fees, fee_usd or 0.0, thr)
        row = log[(pair, b, sl)]
        row["fee"] = round(fee_usd, 3) if fee_usd is not None else None
        if r["cost"] is None:
            row["out"] = "net"
            continue
        tradable, gross, net = r["cost"], r["gross"], r["net"]
        anet, ausd = auto_net(bbook[1], sbook[0], trade_fees, fee_usd)
        row.update(usd=round(tradable, 2), avg=round(gross, 3), net=round(net, 3))
        if settings["min_turnover_usd"] > 0 and tradable < settings["min_turnover_usd"]:
            row["out"] = "mt"
            continue
        if settings["min_profit_usd"] > 0 and tradable * net / 100 < settings["min_profit_usd"]:
            row["out"] = "mp"
            continue
        is_quiet = (pair, b, sl) in quiet
        if is_quiet:
            row["out"] = "quiet"
            if route["state"] != "open" or anet is None or anet < float(arbitrage.arb.get("auto_net_pct", 3)):
                continue
        send, halal_line, halal_v = await halal_gate(coin, pair)
        if send is None:
            row["out"] = "halal_later"
            continue
        if is_quiet:
            _quiet_mark(f"{pair}|{b}>{sl}", now)
        else:
            alert_memory[f"{pair}|{b}>{sl}"] = {"time": prev["time"] if prev else now, "last_msg": now, "spread": sp}
        if not send:
            row["out"] = "halal"
            continue
        # Сверка с медианой цены по рынку (@SpreaderApp), как в автоарбитраже: медиана не ниже цены
        # продажи больше доли спреда (/arb_markets pct). Иначе задрана одна биржа продажи — сигнал не шлём.
        market_line, market_ok = "", False
        if ub.is_configured():
            spr = await spreader_checker.check(coin, ref=qb["ask"])  # цена покупки, а не проверяемая цена продажи
            if spr["status"] == "ok":
                ok_m, why_m = spreader.verdict(spr, qs["bid"], sp, None,
                                               float(arbitrage.arb.get("auto_median_share", 50)))
                if not ok_m:
                    debug_stats["multi_median_blocked"] = debug_stats.get("multi_median_blocked", 0) + 1
                    row["out"] = "median"
                    continue
                market_line = "📊 Рынок: " + html.escape(why_m.replace("к Gate", f"к {names[sl]}").replace("на HTX и Gate", f"на {names[b]} и {names[sl]}"))
                market_ok = True
            else:
                market_line = f"📊 Рынок: не проверено ({html.escape(str(spr.get('note') or '')[:80])})"
        async def offer():
            """Предложить связку автоарбитражу всего рынка: строка для сигнала."""
            if b == "bingx":
                return await arbitrage.bx_auto(coin, route["contract"], halal_v, anet, trade_fees, market_ok, ausd or tradable, venue=sl)
            need = float(arbitrage.arb.get("auto_net_pct", 3))
            if coin not in arbitrage.arb["coins"] and (anet is None or anet < need):
                return f"🤖 Автоарбитраж: не беру — {f'чистый спред не больше {anet:.2f}%, это' if anet is not None else 'чистый спред только на сумме меньше 10$,'} ниже порога {need:g}% (/arb_auto)"
            g = data["gate"].get(pair)
            if g and g["bid"] >= qs["bid"] and sq.find_route_any(nets(b, coin), nets("gate", coin), coin)["state"] == "open":
                return f"🤖 Автоарбитраж: на {names[sl]} не везу — на Gate цена не хуже, такие сделки беру через Gate"
            return await arbitrage.auto_offer(coin, htx_net, route["contract"], halal_v, sp, anet, qs["bid"], qb["ask"],
                                              trade_fees, venue=sl)

        rb = route.get("best") or {}
        htx_net = arbitrage.net_from_names(*((rb.get("buy") or {}).get("names") or []), *((rb.get("sell") or {}).get("names") or [])) \
            if b == "htx" and rb else None
        if is_quiet:
            try:
                auto_line = re.sub(r"<[^>]+>", "", await offer())
                row["auto"] = auto_line[:300]
                print(f"[auto {b}>{sl}] {coin} сразу, спред {sp:.2f}%: {auto_line[:200]}", flush=True)
                if "не на что" in auto_line:  # сигнала не будет — о нехватке денег скажем отдельно
                    await arbitrage.note_once(
                        f"bxmoney:{coin}", f"❗️ <b>{coin}</b>: хотел купить на BingX → {names[sl]}, чистыми {anet:+.2f}%, но на BingX "
                                           f"нет денег. Переведи туда USDT.", every=6 * 3600)
            except Exception as e:
                print(f"[auto bingx] {coin}: {type(e).__name__} {e}", flush=True)
            continue
        debug_stats["multi_alerts"] += 1
        row["out"] = "sent"
        B, S = names[b], names[sl]
        route_lines = _multi_route_lines(coin, b, sl, route, nets, qb["ask"])
        fee_note = (f"торговые {trade_fees:g}% и вывод ~{fmt_money(fee_usd)}$ на {fmt_money(tradable)}$"
                    if fee_usd is not None else f"торговые {trade_fees:g}%; комиссия вывода неизвестна — не учтена")
        lines = [
            f"🔀 <b>СПРЕД: <code>{coin}</code></b> · {B} → {S}",
            "",
            f"💹 <b>{sp:+.2f}%</b> по лучшей цене · Купить на <b>{B}</b> ({fmt_price(qb['ask'])}) → "
            f"Продать на <b>{S}</b> ({fmt_price(qs['bid'])})",
            f"📦 Прокрутить с чистым спредом ≥ {thr:g}%: <b>~{fmt_money(tradable)}$</b>, грязный спред на этот объём {gross:+.2f}%",
            f"🧮 Чистый спред ≈ <b>{net:+.2f}%</b> = <b>{tradable * net / 100:+,.2f}$</b> с {fmt_money(tradable)}$ (минус {fee_note})",
            "",
            f"📤 {B}: bid {fmt_price(qb['bid'])} / ask {fmt_price(qb['ask'])} · объём 24ч {fmt_money(qb['vol'])}$",
            f"📥 {S}: bid {fmt_price(qs['bid'])} / ask {fmt_price(qs['ask'])} · объём 24ч {fmt_money(qs['vol'])}$",
            "",
            *route_lines,
        ]
        own = _bot_route(b, sl)  # эти связки бот отрабатывает сам
        if b == "htx" and sl == "bingx" and coin in arbitrage.hold_coins():
            lines.append(f"🛒 Покупаю сам от {arbitrage.hold_coins()[coin]:g}% чистыми и держу на HTX, выводишь ты (/arb_hold)")
        elif b == "htx" and sl == "bingx" and (arbitrage.arb["coins"].get(coin) or {}).get("net") == "telos":
            lines.append(f"🤖 Покупаю сам от {arbitrage.arb['coins'][coin]['pct']:g}% (с торговыми), вожу через мост (/arb_telos)")
        elif not own:
            lines.append(f"✋ <i>Сам не куплю: {B} → {S} — только вручную. Сам бот возит HTX → Gate / Bybit / BingX и BingX → Gate / Bybit.</i>")
        elif route["state"] != "open":
            lines.append("✋ <i>Сам не куплю: не уверен, что у бирж есть общая сеть для этой монеты.</i>")
        else:
            try:
                auto_line = (await offer() if arbitrage.arb.get("auto_on") else
                             "🤖 Сам не беру — «🌍 Весь рынок» выключен (/coin). Купить можно кнопкой ⚡ ниже")
            except Exception as e:  # сбой автоарбитража не должен терять сигналы прохода
                print(f"[auto {b}>{sl}] {coin}: {type(e).__name__} {e}", flush=True)
                auto_line = f"🤖 Автоарбитраж: не беру — ошибка проверки ({html.escape(type(e).__name__)})"
            lines.append(auto_line)
            money = await arbitrage.bx_money(tradable) if b == "bingx" else ""
            if money:
                lines.append(money)
            row["auto"] = re.sub(r"<[^>]+>", "", auto_line)[:300]
        if market_line:
            lines.append(market_line)
        if halal_line:
            lines.append(halal_line)
        text = "\n".join(lines)
        rows_kb = []
        if b == "htx" and own and htx_net and route["state"] == "open":
            to = ":by" if sl == "bybit" else ":bx"
            rows_kb.append([InlineKeyboardButton(text=f"⚡ Отработать сейчас (от {thr:g}% чистыми)",
                                                 callback_data=f"arbgo:{coin}:{htx_net}:{round(thr + trade_fees, 2):g}{to}"),
                            InlineKeyboardButton(text="⚡ Свой % (20 мин)",
                                                 callback_data=f"arbgox:{coin}:{htx_net}:{round(trade_fees, 4):g}{to}")])
        if b == "bingx" and own and route["state"] == "open":
            # Сделка ботом: покупка на BingX, вывод сразу на Gate, продажа на Gate (как «⚡» у HTX→Gate).
            go_pct, by = round(thr + trade_fees, 2), ":by" if sl == "bybit" else ""
            rows_kb.append([InlineKeyboardButton(text=f"⚡ Отработать через BingX (от {thr:g}% чистыми)",
                                                 callback_data=f"bxgo:{coin}:{go_pct:g}{by}"),
                            InlineKeyboardButton(text="⚡ Свой % (20 мин)",
                                                 callback_data=f"bxgox:{coin}:{round(trade_fees, 4):g}{by}")])
        rows_kb.append([*_upd_btn(b, sl, pair), InlineKeyboardButton(text=f"🚫 {coin} в ЧС", callback_data=f"bl:{pair}")])
        markup = InlineKeyboardMarkup(inline_keyboard=rows_kb)
        if settings["chat_id"]:
            out.append((settings["chat_id"], text, markup))
        if settings["channel_id"]:
            out.append((settings["channel_id"], text, None))
    return out


async def _refresh_htx_names(pair_map):
    """Полные названия монет на HTX (раз в 6 ч): если Gate названия не отдал или оно в @SpreaderApp
    другое, монету под общим тикером ищем по названию с HTX."""
    try:
        data = await _htx_json("https://api.huobi.pro/v1/settings/common/currencys")
        by_htx = {str(r.get("name", "")).upper(): str(r.get("fn") or "").strip()
                  for r in data.get("data") or [] if r.get("fn")}
        htx_names.update(by_htx)
        for pair, hpair in pair_map.items():  # тот же контракт под другим тикером (MON на Gate — MONAD на HTX)
            if hpair != pair and by_htx.get(hpair[:-4]):
                htx_names[pair[:-4]] = by_htx[hpair[:-4]]
    except Exception as e:
        htx_names_state["ts"] = time.time() - 6 * 3600 + 600  # не вышло — повторим через 10 мин.
        print(f"[SPREADER] названия монет HTX не загрузил: {type(e).__name__} {e}", flush=True)


def _datalog_pass(pair_map, gate_data, huobi_data, htx_transfer, gate_contracts, extra_data):
    """Проход сканера в данные для анализа: спреды всего рынка, смены статусов сетей, профили монет."""
    try:
        dl = datalog.log
        dl.scan_pass()
        prices = {}
        for pair, hpair in pair_map.items():
            m, h = gate_data[pair], huobi_data[hpair]
            dl.scan_tick(pair[:-4], h, m)
            prices[pair[:-4]] = (h["ask"], m["bid"])
            if hpair != pair:
                prices.setdefault(hpair[:-4], (h["ask"], m["bid"]))
        dl.net_status(htx_transfer, gate_contracts, prices)
        if dl.profile_due():
            task = asyncio.create_task(_datalog_profiles(pair_map, gate_data, huobi_data, htx_transfer,
                                                         gate_contracts, extra_data))
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)
    except Exception as e:
        print(f"[datalog] сканер: {type(e).__name__} {e}", flush=True)


def _datalog_signals(cands):
    """Каждый кандидат прохода (дошёл до стаканов) — с цифрами и тем, чем закончился."""
    try:
        for c in cands:
            m, h = c["m"], c["h"]
            datalog.log.add("sig", {
                "c": c["base_coin"], "hc": c["htx_base"] if c["htx_base"] != c["base_coin"] else None,
                "dir": f"{c['buy_ex']}>{c['sell_ex']}", "sp": round(c["best_spread"], 3),
                "bp": c["buy_price"], "spp": c["sell_price"], "thr": c["threshold"],
                "usd": round(c["tradable_usd"], 2) if c.get("tradable_usd") is not None else None,
                "avg": round(c["avg_spread"], 3) if c.get("avg_spread") is not None else None,
                "net": round(c["net"], 3) if c.get("net") is not None else None,
                "fee": round(c["withdraw_fee_usd"], 3) if c.get("withdraw_fee_usd") is not None else None,
                "route": c["route"].get("state"), "ca": c["route"].get("contract"),
                "wu": c["withdraw_unknown"] or None, "hv": round(h["vol"]), "gv": round(m["vol"]),
                "first": c["prev"]["time"] if c.get("prev") else None,
                "out": c.get("out", "?"), "auto": c.get("auto")})
    except Exception as e:
        print(f"[datalog] сигналы: {type(e).__name__} {e}", flush=True)


async def _datalog_profiles(pair_map, gate_data, huobi_data, htx_transfer, gate_contracts, extra_data):
    """Раз в сутки — профиль каждой общей монеты HTX/Gate: объёмы, спред стакана, сети, комиссии,
    даты листинга, на каких ещё биржах есть, сколько спот-рынков. Чтобы понять, чем подходящие
    монеты (как DKA) отличаются от остальных."""
    htx_sym, gate_pairs = {}, {}
    try:
        data = await _htx_json("https://api.huobi.pro/v2/settings/common/symbols")
        for r in data.get("data") or []:
            if str(r.get("qc", "")).lower() == "usdt":
                htx_sym[str(r.get("bc", "")).upper()] = {k: r.get(k) for k in ("state", "toa", "tags", "at", "w", "lr", "smlr") if k in r}
    except Exception as e:
        print(f"[datalog] HTX symbols: {e}", flush=True)
    try:
        async with http_session.get("https://api.gateio.ws/api/v4/spot/currency_pairs", timeout=TIMEOUT_HEAVY) as resp:
            for r in await resp.json(content_type=None) or []:
                if str(r.get("quote", "")).upper() == "USDT":
                    gate_pairs[str(r.get("base", "")).upper()] = {k: r.get(k) for k in ("trade_status", "buy_start", "sell_start", "fee", "type") if k in r}
    except Exception as e:
        print(f"[datalog] Gate pairs: {e}", flush=True)
    extra_sets = {k: set(v or {}) for k, v in (extra_data or {}).items()}
    for pair, hpair in pair_map.items():
        try:
            coin, hcoin = pair[:-4], hpair[:-4]
            m, h = gate_data[pair], huobi_data[hpair]
            hst = htx_transfer.get(hcoin) or {}
            mk = spreader_checker.known_markets(coin)
            datalog.log.add("prof", {
                "c": coin, "hc": hcoin if hcoin != coin else None,
                "hv": round(h["vol"]), "gv": round(m["vol"]),
                "hsp": round((h["ask"] - h["bid"]) / h["ask"] * 100, 3),
                "gsp": round((m["ask"] - m["bid"]) / m["ask"] * 100, 3),
                "px": m["bid"],
                "hch": [[ch.get("names", [None])[0] or ch.get("chain"), int(bool(ch.get("withdraw"))),
                         int(bool(ch.get("deposit"))), ch.get("fee")] for ch in hst.get("chains") or []],
                "gch": [[n.get("network"), int(bool(n.get("withdraw_enable"))), int(bool(n.get("deposit_enable")))]
                        for n in gate_contracts.get(coin) or []],
                "hs": htx_sym.get(hcoin), "gs": gate_pairs.get(coin),
                "ex": sorted(k for k, s in extra_sets.items() if f"{coin}USDT" in s or coin in s) or None,
                "mk": mk[0] if mk else None,
                "bl": pair in blacklist or None, "mute": pair in muted_until or None})
        except Exception:
            continue


async def _auto_offer(c, halal_verdict):
    """Кандидат сканера HTX→Gate → автоарбитражу всего рынка. Строка для сигнала."""
    best, names = c["route"].get("best"), []
    if best:
        names = list(best["htx"].get("names", [])) + list(best["gate"].get("names", []))
    try:
        return await arbitrage.auto_offer(
            c["base_coin"], arbitrage.net_from_names(*names) if names else None, c["route"]["contract"],
            halal_verdict, c["best_spread"], c.get("auto_net", c["net"]), c["sell_price"], c["buy_price"],
            settings["fee_htx_pct"] + settings["fee_gate_pct"])
    except Exception as e:  # сбой автоарбитража не должен терять сигналы всего прохода
        print(f"[auto] {c['base_coin']}: {type(e).__name__} {e}", flush=True)
        return f"🤖 Автоарбитраж: не беру — ошибка проверки ({html.escape(type(e).__name__)})"


async def scanner_task():
    while True:
        try:
            extra_on = [k for k in exchanges.TITLES if ex_on("buy", k) or ex_on("sell", k)]
            extra_task = asyncio.gather(*[exchanges.tickers(http_session, k) for k in extra_on])
            gate_data, huobi_data, htx_transfer, gate_contracts = await asyncio.gather(
                fetch_gate_data(), fetch_huobi_data(),
                get_htx_transfer_status(), get_gate_contracts(),
            )
            extra_data = dict(zip(extra_on, await extra_task))
            for _sym, _h in huobi_data.items():  # последняя цена HTX — для потолка цены заявок автоарбитража
                if _h.get("last"):
                    arbitrage.htx_last[_sym] = _h["last"]
            debug_stats["ts"] = time.time()
            debug_stats["gate_ok"] = bool(gate_data)
            debug_stats["huobi_ok"] = bool(huobi_data)
            for k in ("passed_volume_floor", "passed_spread_filter", "passed_stability",
                      "passed_turnover_filter", "passed_transfer_check", "blocked_by_transfer",
                      "passed_cooldown", "alerts_sent", "skipped_gate", "skipped_htx",
                      "skipped_htx_transfer", "blocked_by_sanity", "blocked_by_gap", "blocked_by_unknown_depth",
                      "depth_fallback", "blocked_by_contract", "route_unmatched", "blocked_by_net",
                      "blocked_by_profit"):
                debug_stats[k] = 0

            halal_stats["new_this_pass"] = 0
            if time.time() - halal_stats["last_log"] >= 900 and settings["halal_check"]:
                halal_stats["last_log"] = time.time()
                print(f"[HALAL] режим {halal_mode()}; юзербот {ub.describe()}; в кэше {len(halal_checker.cache)}; "
                      f"харам → ЧС: {halal_stats['blocked']}; пропущено строгим режимом: {halal_stats['skipped']}",
                      flush=True)

            if any(extra_data.values()):
                try:
                    multi = await multi_exchange_pass(gate_data, huobi_data, extra_data, htx_transfer, gate_contracts)
                    for ch, t, mk in multi:
                        _send_bg(ch, t, mk)
                except Exception as e:  # сбой доп. бирж не должен мешать основному сканеру
                    debug_stats["last_error"] = f"доп. биржи: {type(e).__name__} {e}"
                    print(f"Ошибка доп. бирж: {type(e).__name__} {e}", flush=True)

            if not gate_data or not huobi_data:
                await asyncio.sleep(settings["check_interval"])
                continue

            pair_map = build_pair_map(gate_data, huobi_data, htx_transfer, gate_contracts)
            common = set(pair_map) - blacklist
            debug_stats["common_pairs"] = len(common)
            _datalog_pass(pair_map, gate_data, huobi_data, htx_transfer, gate_contracts, extra_data)
            if time.time() - htx_names_state["ts"] >= 6 * 3600:
                htx_names_state["ts"] = time.time()
                t_ = asyncio.create_task(_refresh_htx_names(dict(pair_map)))
                _background_tasks.add(t_)
                t_.add_done_callback(_background_tasks.discard)

            now = time.time()

            # Чистим память алертов старше суток — кулдаун всё равно считается
            # минутами, а без этого словарь только рос всё время работы процесса.
            stale = [p for p, a in alert_memory.items() if (now - a["last_msg"]) >= 86400]
            for p in stale:
                del alert_memory[p]

            # ===== ФАЗА 1: синхронная фильтрация, без единого сетевого вызова =====
            candidates = []
            for pair in common:
                # Мут (/mute) — проверяем раньше всего, дешёвая проверка по словарю.
                mute_expiry = muted_until.get(pair)
                if mute_expiry is not None:
                    if now < mute_expiry:
                        continue  # ещё в муте
                    del muted_until[pair]  # мут истёк — снимаем и чистим память

                m = gate_data[pair]
                hpair = pair_map[pair]  # пара на HTX (тикер может отличаться, если совпал контракт)
                h = huobi_data[hpair]

                if m["vol"] < settings["min_volume"] or h["vol"] < settings["min_volume"]:
                    continue
                gap_max = float(settings.get("max_book_gap_pct", 15) or 0)
                if gap_max > 0 and (_book_gap(h) > gap_max or _book_gap(m) > gap_max):
                    debug_stats["blocked_by_gap"] = debug_stats.get("blocked_by_gap", 0) + 1
                    # Сигнал не шлём, но монету автоарбитража со спредом не «забываем»: по таким (пустым) монетам
                    # стоят заявки-засады, а без продления auto_until монета через 30 мин. ушла бы из списка.
                    cfg0 = arbitrage.arb["coins"].get(pair[:-4])
                    if cfg0 and cfg0.get("auto") and (m["bid"] - h["ask"]) / h["ask"] * 100 >= settings["spread_percent"]:
                        cfg0["auto_until"] = time.time() + arbitrage.AUTO_TTL
                    continue  # стакан пустой: цена — одинокая заявка (/gap)
                debug_stats["passed_volume_floor"] += 1

                # Направление 1: купить на Gate по ask, продать на HTX по bid
                spread_gate_to_htx = (h["bid"] - m["ask"]) / m["ask"] * 100
                # Направление 2: купить на HTX по ask, продать на Gate по bid
                spread_htx_to_gate = (m["bid"] - h["ask"]) / h["ask"] * 100

                gate_to_htx_threshold = (
                    settings["spread_percent_gate_to_htx"]
                    if settings["spread_percent_gate_to_htx"] > 0
                    else settings["spread_percent"]
                )
                htx_to_gate_threshold = settings["spread_percent"]

                dir_candidates = []
                if settings["scan_gate_to_htx"] and ex_on("buy", "gate") and ex_on("sell", "htx") \
                        and spread_gate_to_htx >= gate_to_htx_threshold:
                    dir_candidates.append(("Gate", "HTX", spread_gate_to_htx, m["ask"], h["bid"], gate_to_htx_threshold))
                if ex_on("buy", "htx") and ex_on("sell", "gate") and spread_htx_to_gate >= htx_to_gate_threshold \
                        and not htx_unbuyable(hpair, h["ask"]):
                    dir_candidates.append(("HTX", "Gate", spread_htx_to_gate, h["ask"], m["bid"], htx_to_gate_threshold))

                # ===== САНИТИ-ОТСЕЧКА СВЕРХУ =====
                # Отбрасываем направления с неправдоподобно большим спредом ДО
                # выбора лучшего — иначе "спред" в 900%, возникший из-за разной
                # деноминации одноимённых тикеров, всегда побеждал бы в max().
                if settings["max_spread_percent"] > 0:
                    sane = [c for c in dir_candidates if c[2] <= settings["max_spread_percent"]]
                    if len(sane) != len(dir_candidates):
                        debug_stats["blocked_by_sanity"] += 1
                    dir_candidates = sane

                if not dir_candidates:
                    spread_track.pop(pair, None)  # ни одно направление не прошло свой порог — сбрасываем отсчёт
                    continue
                debug_stats["passed_spread_filter"] += 1

                # Если прошли оба направления — берём то, где спред больше.
                buy_ex, sell_ex, best_spread, buy_price, sell_price, threshold = max(dir_candidates, key=lambda c: c[2])

                # ============ ФИЛЬТР СТАБИЛЬНОСТИ СПРЕДА (/ss) ============
                # Условие — только для сообщения: новую монету автоарбитраж берёт сразу (quiet_auto).
                early = False
                if settings["spread_stable_sec"] > 0:
                    early = now - spread_track.setdefault(pair, now) < settings["spread_stable_sec"]
                may_quiet = buy_ex == "HTX" and quiet_auto(pair, pair[:-4], best_spread,
                                                           settings["fee_htx_pct"] + settings["fee_gate_pct"], now)
                if early and not may_quiet:
                    continue  # ещё не набрали нужную длительность
                debug_stats["passed_stability"] += 1

                # Именно срез, а не replace("USDT", ""): replace вырезает ВСЕ вхождения.
                base_coin = pair[:-4]
                htx_base = hpair[:-4]
                htx_coin_status = htx_transfer.get(htx_base)

                # ===== ОБЩАЯ СЕТЬ + СВЕРКА КОНТРАКТА =====
                # Перевести монету можно только по ОДНОЙ сети, где на бирже покупки
                # открыт вывод, а на бирже продажи — депозит. И одинаковый тикер ещё
                # не значит одну монету — сверяем контракты, где биржи их отдают.
                route = sq.find_route(
                    buy_ex,
                    (htx_coin_status or {}).get("chains", []),
                    gate_contracts.get(base_coin, []),
                )
                if settings["check_contracts"] and route["contract"] == "mismatch":
                    debug_stats["blocked_by_contract"] += 1
                    continue

                if route["state"] == "nodata":
                    # Нет данных по сетям одной из бирж (Gate не ответил и т.п.) —
                    # как раньше, смотрим только агрегированный статус HTX.
                    htx_leg = "withdraw" if buy_ex == "HTX" else "deposit"
                    htx_ok = htx_coin_status.get(htx_leg, False) if htx_coin_status else True
                    transfer_blocked = htx_coin_status is not None and not htx_ok
                elif route["state"] == "nomatch":
                    debug_stats["route_unmatched"] += 1
                    transfer_blocked = False  # не смогли сопоставить названия — не режем, но пометим
                else:
                    transfer_blocked = route["state"] == "closed"

                if settings["require_transferable"] and transfer_blocked:
                    debug_stats["blocked_by_transfer"] += 1
                    continue
                debug_stats["passed_transfer_check"] += 1

                # Анти-спам: простой кулдаун по времени.
                # Не удалось понять, открыт ли вывод с HTX (сеть не определилась или
                # HTX не отдал статус) — такие сигналы помечаем красным и шлём не по
                # обычному кулдауну, а раз в UNKNOWN_WITHDRAW_COOLDOWN сек.
                withdraw_unknown = buy_ex == "HTX" and (
                    htx_coin_status is None or route["state"] == "nomatch")
                prev = alert_memory.get(pair)
                cooldown = UNKNOWN_WITHDRAW_COOLDOWN if withdraw_unknown else settings["cooldown_min"] * 60
                known = seen_already(prev, best_spread, now, cooldown)
                if known and buy_ex == "HTX":
                    _keep_auto(base_coin)
                quiet = early or known
                if quiet and not may_quiet:
                    continue
                debug_stats["passed_cooldown"] += 1

                candidates.append({
                    "pair": pair, "m": m, "h": h,
                    "buy_ex": buy_ex, "sell_ex": sell_ex, "best_spread": best_spread,
                    "buy_price": buy_price, "sell_price": sell_price, "threshold": threshold,
                    "base_coin": base_coin, "htx_coin_status": htx_coin_status,
                    "hpair": hpair, "htx_base": htx_base,
                    "route": route, "prev": prev, "withdraw_unknown": withdraw_unknown,
                    "quiet": quiet,
                })

            if not candidates:
                await asyncio.sleep(settings["check_interval"])
                continue

            # ===== ФАЗА 2: стаканы обеих бирж по кандидатам =====
            # Лучшая цена часто держит монет на $20 — по ней спред красивый, а на
            # реальную сумму его нет. Поэтому по каждому кандидату тянем стаканы и
            # считаем, сколько $ можно прокрутить, пока спред на очередном уровне
            # не ниже порога, и какой средний спред на этот объём. Кандидатов после
            # фильтров единицы, так что запросов немного; ограничиваем сверху.
            candidates.sort(key=lambda c: (c["quiet"], -c["best_spread"]))
            candidates = candidates[:MAX_DEPTH_CANDIDATES]
            all_candidates = list(candidates)  # для данных: каждый кандидат с итогом (/arb_data)
            books = await asyncio.gather(
                *[asyncio.gather(get_htx_book(c["hpair"].lower()), get_gate_book(c["pair"]))
                  for c in candidates],
                return_exceptions=True,
            )
            # Порог /sp — это ЧИСТЫЙ спред: после торговых комиссий обеих бирж и
            # комиссии вывода. Сигнал проходит, только если есть объём, на котором
            # чистый спред не ниже порога; этот объём и чистый спред и показываем.
            trade_fees = settings["fee_htx_pct"] + settings["fee_gate_pct"]
            passed = []
            for c, res in zip(candidates, books):
                htx_book, gate_book = (None, None) if isinstance(res, Exception) else res
                c["tradable_usd"] = c["avg_spread"] = c["net"] = None
                c["depth_capped"] = False
                c["withdraw_fee_usd"] = _withdraw_fee_usd(c)
                fee_usd = c["withdraw_fee_usd"] or 0.0
                if htx_book and gate_book:
                    if c["buy_ex"] == "HTX":
                        asks, bids = htx_book[1], gate_book[0]
                    else:
                        asks, bids = gate_book[1], htx_book[0]
                    r = sq.arb_volume_net(asks, bids, trade_fees, fee_usd, c["threshold"])
                    if r["cost"] is None:
                        debug_stats["blocked_by_net"] += 1
                        c["out"] = "net"
                        continue
                    c["tradable_usd"], c["avg_spread"], c["net"] = r["cost"], r["gross"], r["net"]
                    c["auto_net"] = auto_net(asks, bids, trade_fees, fee_usd)[0]
                    # «Стакан глубже загруженного» — только если упёрлись в лимит
                    # загрузки (100+ уровней), а не в настоящий конец тонкого стакана.
                    c["depth_capped"] = r["capped"] and max(len(asks), len(bids)) >= 100
                else:
                    debug_stats["depth_fallback"] += 1
                    # Запасной вариант — объём только на лучшей цене из bulk-ответов.
                    if c["buy_ex"] == "Gate":
                        bq, sq_ = c["m"].get("ask_qty"), c["h"].get("bid_qty")
                    else:
                        bq, sq_ = c["h"].get("ask_qty"), c["m"].get("bid_qty")
                    if bq is not None and sq_ is not None and bq * sq_ > 0:
                        c["tradable_usd"] = min(bq, sq_) * c["buy_price"]
                        c["net"] = c["best_spread"] - trade_fees - fee_usd / c["tradable_usd"] * 100
                    if c["net"] is None or c["net"] < c["threshold"]:
                        debug_stats["blocked_by_net"] += 1
                        c["out"] = "net"
                        continue
                passed.append(c)
            candidates = passed

            # ===== ФАЗА 3: фильтр мин. оборота + сборка сообщений =====
            messages = []  # [(chat_id_или_channel, текст), ...] — отправим все разом в конце

            for c in candidates:
                pair, m, h = c["pair"], c["m"], c["h"]
                buy_ex, sell_ex = c["buy_ex"], c["sell_ex"]
                best_spread, buy_price, sell_price = c["best_spread"], c["buy_price"], c["sell_price"]
                base_coin, route, prev = c["base_coin"], c["route"], c["prev"]
                tradable_usd, avg_spread = c["tradable_usd"], c["avg_spread"]

                # ============ ФИЛЬТР МИН. ОБОРОТА (/mt) ============
                # Если фильтр включён, а объём посчитать не удалось — пара НЕ проходит.
                if settings["min_turnover_usd"] > 0:
                    if tradable_usd is None:
                        debug_stats["blocked_by_unknown_depth"] += 1
                        c["out"] = "depth?"
                        continue
                    if tradable_usd < settings["min_turnover_usd"]:
                        c["out"] = "mt"
                        continue
                debug_stats["passed_turnover_filter"] += 1

                # ============ ФИЛЬТР МИН. ЧИСТОЙ ПРИБЫЛИ В $ (/mp) ============
                if settings["min_profit_usd"] > 0:
                    profit = (tradable_usd or 0) * (c["net"] or 0) / 100
                    if profit < settings["min_profit_usd"]:
                        debug_stats["blocked_by_profit"] += 1
                        c["out"] = "mp"
                        continue

                if median_blocked(pair, best_spread, now):
                    c["out"] = "median"
                    continue
                if c["quiet"]:
                    c["out"] = "quiet"
                    anet = c.get("auto_net", c["net"])
                    if anet is None or anet < float(arbitrage.arb.get("auto_net_pct", 3)):
                        continue

                # ============ ХАЛЯЛЬ (после всех дешёвых фильтров, прямо перед отправкой) ============
                send, halal_line, halal_verdict = await halal_gate(base_coin, pair)
                if send is None:
                    c["out"] = "halal_later"
                    continue  # новых халяль-проверок за проход достаточно — эта монета в следующий
                if c["quiet"]:
                    # Сообщение слать рано, а купить можно: сверку с рынком auto_offer делает сам.
                    _quiet_mark(pair, now)
                    if send:
                        auto_line = re.sub(r"<[^>]+>", "", await _auto_offer(c, halal_verdict))
                        c["auto"] = auto_line[:300]
                        print(f"[auto] {base_coin} сразу, спред {best_spread:.2f}%: {auto_line[:200]}", flush=True)
                    continue
                if not send:
                    c["out"] = "halal"

                    # Пропущено (харам → ЧС или строгий режим): не перепроверять каждый проход,
                    # а как обычный сигнал — не чаще кулдауна /cd (и без спама в логе).
                    alert_memory[pair] = {"time": prev["time"] if prev else now, "last_msg": now,
                                          "spread": best_spread}
                    continue

                # ============ СВЕРКА С МЕДИАНОЙ РЫНКА ============
                fee_pct = (c["withdraw_fee_usd"] / tradable_usd * 100) if c["withdraw_fee_usd"] and tradable_usd else 0
                send, market_line = await market_gate(pair, base_coin, buy_price, sell_price, best_spread, sell_ex,
                                                      settings["fee_htx_pct"] + settings["fee_gate_pct"] + fee_pct,
                                                      c["threshold"])
                if not send:
                    debug_stats["blocked_by_median"] = debug_stats.get("blocked_by_median", 0) + 1
                    c["out"] = "median"
                    continue

                if avg_spread is None:
                    depth_line = (f"📦 Прокрутить с чистым спредом ≥ {c['threshold']:g}%: ~{fmt_money(tradable_usd)}$ "
                                  f"(только лучшая цена — стакан не загрузился)")
                else:
                    depth_line = (f"📦 Прокрутить с чистым спредом ≥ {c['threshold']:g}%: <b>~{fmt_money(tradable_usd)}$</b>"
                                  f"{'+ (стакан глубже загруженного)' if c['depth_capped'] else ''}, "
                                  f"грязный спред на этот объём {avg_spread:+.2f}%")

                alert_memory[pair] = {
                    "time": prev["time"] if prev else now,
                    "last_msg": now,
                    "spread": best_spread,
                }
                debug_stats["alerts_sent"] += 1

                # ----- Перевод: какая сеть и что с ней -----
                withdraw_fee_usd = c["withdraw_fee_usd"]
                transfer_lines, contract_line = _main_route_lines(c, gate_contracts)

                # ----- Чистый спред (уже посчитан в фазе 2 по стакану) -----
                net = c["net"]
                if withdraw_fee_usd is not None and tradable_usd:
                    net_note = f"торговые {trade_fees:g}% и вывод ~{fmt_money(withdraw_fee_usd)}$ на {fmt_money(tradable_usd)}$"
                elif withdraw_fee_usd is not None:
                    net_note = f"торговые {trade_fees:g}%; вывод ~{fmt_money(withdraw_fee_usd)}$ не учтён — неизвестен объём"
                else:
                    net_note = f"торговые {trade_fees:g}%; комиссия вывода неизвестна — не учтена"

                lines = [
                    f"🔀 <b>СПРЕД: <code>{base_coin}</code></b>"
                    + (f" (на HTX: <code>{c['htx_base']}</code>, тот же контракт)"
                       if c["htx_base"] != base_coin else ""),
                    *(["🔴🔴🔴 <b>НЕ УДАЛОСЬ ПРОВЕРИТЬ, ОТКРЫТ ЛИ ВЫВОД НА HTX</b> 🔴🔴🔴"]
                      if c["withdraw_unknown"] else []),
                    "",
                    f"💹 <b>{best_spread:+.2f}%</b> по лучшей цене · Купить на <b>{buy_ex}</b> ({fmt_price(buy_price)}) "
                    f"→ Продать на <b>{sell_ex}</b> ({fmt_price(sell_price)})",
                    depth_line,
                    f"🧮 Чистый спред ≈ <b>{net:+.2f}%</b>"
                    + (f" = <b>{tradable_usd * net / 100:+,.2f}$</b> с {fmt_money(tradable_usd)}$" if tradable_usd else "")
                    + f" (минус {net_note})",
                    "",
                    f"📥 Gate: bid {fmt_price(m['bid'])} / ask {fmt_price(m['ask'])}",
                    f"📤 HTX: bid {fmt_price(h['bid'])} / ask {fmt_price(h['ask'])}",
                    f"💰 Объём 24ч: Gate {fmt_money(m['vol'])}$ · HTX {fmt_money(h['vol'])}$",
                    "",
                    *transfer_lines,
                    contract_line,
                    "<i>Статусы перевода — со слов бирж (HTX часто неточен), сверяй перед крупным переводом.</i>",
                ]
                if market_line:
                    lines.append(market_line)
                if halal_line:
                    lines.append(halal_line)
                # Автоарбитраж всего рынка (/arb_auto): только HTX→Gate и только подтверждённые халяль.
                if buy_ex == "HTX" and arbitrage.arb.get("auto_on"):
                    auto_line = await _auto_offer(c, halal_verdict)
                    if auto_line:
                        lines.append(auto_line)
                        c["auto"] = re.sub(r"<[^>]+>", "", auto_line)[:300]
                alert_text = "\n".join(lines)
                c["out"] = "sent"

                # Кнопка «В автоарбитраж» — только для направления HTX→Gate и сети,
                # которую автоарбитраж умеет (EVM/Sui/Cosmos и свои EVM-сети).
                rows = []
                if buy_ex == "HTX":
                    names = []
                    if route.get("best"):
                        names = list(route["best"]["htx"].get("names", [])) + list(route["best"]["gate"].get("names", []))
                    net = arbitrage.net_from_names(*names) if names else None
                    if net:
                        # «Отработать»: сразу в работу на 30 мин. с порогом сигнала (/sp) + торговые комиссии —
                        # бот покупает, пока чистый спред не ниже /sp, проверки MEXC и медианы — как обычно.
                        go_pct = round(settings["spread_percent"] + settings["fee_htx_pct"] + settings["fee_gate_pct"], 2)
                        fees = round(settings["fee_htx_pct"] + settings["fee_gate_pct"], 4)
                        rows.append([InlineKeyboardButton(
                            text=f"⚡ Отработать сейчас (от {settings['spread_percent']:g}% чистыми)",
                            callback_data=f"arbgo:{base_coin}:{net}:{go_pct:g}"),
                            InlineKeyboardButton(text="⚡ Свой % (20 мин)",
                                                 callback_data=f"arbgox:{base_coin}:{net}:{fees:g}"[:64])])
                        rows.append([InlineKeyboardButton(
                            text=f"➕ {base_coin} в автоарбитраж ({arbitrage.NET_TITLES[net]})",
                            callback_data=f"arbadd:{base_coin}:{net}")])
                rows.append([*_upd_btn(buy_ex.lower(), sell_ex.lower(), pair, c["hpair"]),
                             InlineKeyboardButton(text=f"🚫 {base_coin} в ЧС", callback_data=f"bl:{pair}")])
                markup = InlineKeyboardMarkup(inline_keyboard=rows)
                if settings["chat_id"]:
                    messages.append((settings["chat_id"], alert_text, markup))
                if settings["channel_id"]:
                    messages.append((settings["channel_id"], alert_text, None))

            _datalog_signals(all_candidates)

            # ===== Отправка всех сообщений этого прохода — в фоне, с учётом флуд-контроля =====
            for chat, text, markup in messages:
                _send_bg(chat, text, markup)

        except Exception as e:
            print(f"Ошибка сканера: {e}", flush=True)
            debug_stats["last_error"] = str(e)

        await asyncio.sleep(settings["check_interval"])


# ================= WEB & RUN =================

# Меню команд Telegram (по «/»). Остальное — кнопками на этих экранах (panel.py); прежние команды работают, но в меню их нет.
BOT_COMMANDS = [BotCommand(command=c, description=d) for c, d in (
    ("arb", "🤖 Главный экран · /arb on · test · off"),
    ("coin", "🪙 Монета: /coin DKA — или просто напиши DKA"),
    ("money", "💸 Деньги: пороги вывода, запас HTX, ключи"),
    ("signals", "📡 Сигналы: порог, биржи, чёрный список, халяль"),
    ("stats", "📈 Прибыль и выгрузка данных"),
    ("arb_on", "▶️ Включить: покупать, продолжить остановленное"),
    ("arb_off", "⏸ Не покупать, текущие сделки довести"),
    ("arb_stop", "🛑 Остановить всё, и текущие сделки"),
    ("stop", "🆘 Остановить спам и аварии"),
    ("help", "📖 Справка"),
)]

# Остальные команды — в конце того же списка: скрытых подсказок в Telegram не бывает, он подсказывает только то, что в списке.
# Набираешь «/arb_m» — остаются подходящие.
_MORE = [(c, d) for c, d in arbitrage.BOT_COMMANDS] + [
    ("upload", "📤 Перенести данные из Upstash файлом"),
    ("arb_data", "Выгрузка данных"), ("arb_reset", "Забыть сделку: да DKA"), ("arb_test", "Проверка связи с биржами"),
    ("settings", "Настройки"), ("menu", "Кнопки внизу экрана"), ("sp", "Порог чистого спреда для сигналов, %"),
    ("spm", "Порог спреда Gate → HTX, %"), ("spmax", "Самый большой спред, %"), ("gap", "Самый большой разрыв в стакане, %"),
    ("v", "Мин. оборот за сутки, $"), ("mt", "Мин. объём для прокрутки, $"), ("mp", "Мин. прибыль в сигнале, $"),
    ("ss", "Сколько секунд спред должен держаться"), ("cd", "Пауза между сигналами, мин"), ("int", "Как часто проверять рынок, сек"),
    ("fee", "Комиссии бирж"), ("dir", "Сигналы Gate → HTX вкл/выкл"), ("ca", "Сверка контрактов вкл/выкл"),
    ("tr", "Только открытые переводы вкл/выкл"), ("ex", "Биржи в сигналах"), ("b", "Чёрный список: добавить или убрать"),
    ("bl", "Показать чёрный список"), ("mute", "Заглушить монету"), ("unmute", "Вернуть монету"), ("channel", "Канал для сигналов"),
    ("halal", "Проверка халяль"), ("ask", "Спросить бота халяль о монете"), ("debug", "Почему нет сигналов"),
]
_main = {c.command for c in BOT_COMMANDS}
ALL_COMMANDS = BOT_COMMANDS + [BotCommand(command=c, description=d[:256]) for c, d in dict(reversed(_MORE)).items() if c not in _main]
ALL_COMMANDS[len(BOT_COMMANDS):] = sorted(ALL_COMMANDS[len(BOT_COMMANDS):], key=lambda c: c.command)

unknown_router = Router()


@unknown_router.message(F.text.startswith("/"))
async def unknown_command(message: types.Message):
    """Отправлено только начало команды (или с ошибкой) — показываем подходящие, их можно нажать."""
    word = message.text[1:].split()[0].split("@")[0].lower() if message.text[1:].split() else ""
    hits = [c for c in ALL_COMMANDS if c.command.startswith(word)] or [c for c in ALL_COMMANDS if len(word) > 2 and word in c.command]
    if not hits:
        await message.answer("Такой команды нет. Все команды: набери / или /help")
        return
    await message.answer("\n".join(f"/{c.command} — {html.escape(c.description)}" for c in hits[:40]), parse_mode="HTML")


dp.include_router(unknown_router)  # последним: сюда попадает только то, что не узнали остальные


async def handle_ping(request):
    return web.Response(text="OK", status=200)


async def main():
    global http_session

    app = web.Application()
    app.router.add_get('/', handle_ping)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', int(os.environ.get("PORT", 10000)))
    await site.start()

    # Общая сессия на всё время жизни процесса: пул соединений (keep-alive) +
    # DNS-кэш — реальная экономия задержки на каждом запросе к тем же хостам.
    # Только IPv4: у сервера есть и IPv6, и до бирж с IPv6 (BingX) запросы шли с него — а в белых списках
    # API-ключей бирж стоит IPv4 сервера. Один адрес для всех бирж — 189.105.51.79.
    connector = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300, family=socket.AF_INET)
    http_session = aiohttp.ClientSession(connector=connector)

    scanner = None
    state_retry = None
    arb_tasks = []

    def _set_chat(chat_id):
        settings["chat_id"] = chat_id
        schedule_save()

    panel.setup(sys.modules[__name__])
    arbitrage.ctx.signal_cooldown = lambda: max(60, int(settings["cooldown_min"]) * 60)  # пауза /cd для повторов
    arbitrage.ctx.signal_stable = lambda: float(settings["spread_stable_sec"] or 0)  # /ss: спред держится N сек
    arbitrage.setup(
        bot,
        session_getter=lambda: http_session,
        redis_cmd=redis_cmd if UPSTASH_REDIS_REST_URL or localstore.enabled() else None,
        chat_get=lambda: settings["chat_id"],
        chat_set=_set_chat,
    )
    try:
        # Порядок важен: дефолты в коде → переменные окружения (переживают
        # перезапуск Render) → Upstash (живое состояние, выставленное командами).
        apply_env_overrides()
        await load_state()  # восстанавливаем settings/blacklist/muted из Upstash, если настроен
        if (UPSTASH_REDIS_REST_URL or localstore.enabled()) and not state_loaded["ok"]:
            state_retry = asyncio.create_task(retry_load_state())

        print(f"--- Старт: сборка {BUILD_TAG} ({BUILD_COMMIT}), "
              f"mt={settings['min_turnover_usd']}, sp={settings['spread_percent']}, "
              f"данные: {'на сервере' if localstore.enabled() and localstore.ready() else 'Upstash'} ---", flush=True)

        # Регистрируем список команд в Telegram — по нажатию "/" в чате сразу
        # всплывает меню с подсказками, без этого вызова Telegram о командах не знает.
        await bot.set_my_commands(ALL_COMMANDS)

        # Нажатия и команды, пришедшие за время обновления, выполняем, а не теряем.
        await bot.delete_webhook(drop_pending_updates=await load_session() if UPSTASH_REDIS_REST_URL or localstore.enabled() else True)
        ub_task = asyncio.create_task(ub.keep_connected())  # не задерживает старт; не вышло — повторит
        _background_tasks.add(ub_task)
        ub_task.add_done_callback(_background_tasks.discard)
        bl_task = asyncio.create_task(bl_recheck_once())
        _background_tasks.add(bl_task)
        bl_task.add_done_callback(_background_tasks.discard)
        old_chat = asyncio.create_task(chatlog.backfill(ub, (await bot.get_me()).username))
        _background_tasks.add(old_chat)
        old_chat.add_done_callback(_background_tasks.discard)
        scanner = asyncio.create_task(scanner_task())
        if localstore.enabled():
            arb_tasks_store = [asyncio.create_task(localstore.upload_loop(arbitrage.notify)),
                               asyncio.create_task(localstore.keep_loop(upstash_cmd if UPSTASH_REDIS_REST_URL else None))]
            _background_tasks.update(arb_tasks_store)
        arb_tasks = await arbitrage.start()
        signalbot.start()  # сигналы платного бота со второго аккаунта, если подключён
        await dp.start_polling(bot)
    finally:
        # Render перезапускает процесс регулярно — закрываемся аккуратно, чтобы
        # не оставлять недописанное состояние и открытые соединения.
        if scanner is not None:
            scanner.cancel()
        if state_retry is not None:
            state_retry.cancel()
        try:
            chatlog.flush()
            await arbitrage.quiet_stop()  # начатую пересылку / покупку — до конца
        except Exception as e:
            print(f"[arb] остановка: {type(e).__name__} {e}", flush=True)
        for t in arb_tasks:
            t.cancel()
        await save_state()
        await arbitrage.save()
        try:
            if (UPSTASH_REDIS_REST_URL or localstore.enabled()) and state_loaded["ok"]:
                await save_session()
        except Exception as e:
            print(f"[стоп] сеанс не сохранил: {type(e).__name__} {e}", flush=True)
        try:
            await datalog.log.flush()  # не терять данные последних минут при перезапуске
        except Exception:
            pass
        await http_session.close()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
