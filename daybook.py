"""Таблица по дням: баланс и прибыль. Как исключаем ошибки:
  * баланс меряем много раз за день (раз в полчаса). Пока USDT идут с биржи на кошелёк, их не видно нигде и баланс кажется меньше;
    бывает и наоборот — деньги видны сразу в двух местах. Поэтому итог дня — наибольший из последних замеров, который
    ПОДТВЕРЖДЁН другим замером (разница до 0.5%), а не один случайный. Замеры, где биржа или кошелёк не ответили, не берём;
  * берём конец дня, а не максимум за весь день: иначе вывод денег днём был бы не виден;
  * прибыль — по истории сделок бирж, а не по балансу. Последние FIX_DAYS дней пересчитываются каждый час: что попало
    в историю с опозданием, само встаёт на место;
  * если баланс изменился не так, как прибыль, таблица это показывает: деньги ввели, вывели или что-то не посчиталось."""

import datetime
import html
import io
import json
import re
import time
import zipfile

MSK = datetime.timezone(datetime.timedelta(hours=3))
KEY = "arb:days"
FIX_DAYS = 7         # столько прошедших дней прибыль ещё пересчитывается
SHOW_DAYS = 30       # за столько дней прибыль берём из истории бирж в первый раз
LAST_HOURS = 6       # итог дня — по замерам последних часов
AGREE = 0.005        # замеры сошлись: разница до 0.5%
KEEP_READS = 3       # дней храним сами замеры, дальше — только итог
MONTHS = ("январь", "февраль", "март", "апрель", "май", "июнь", "июль", "август", "сентябрь", "октябрь", "ноябрь", "декабрь")

days = {}            # "2026-12-31" → {"r": [[время, всего, монеты, ошибка]], "bal", "pnl", "pt": когда посчитана прибыль, "part": неполная}
_st = {"loaded": False}


def day_of(t):
    return datetime.datetime.fromtimestamp(t, MSK).strftime("%Y-%m-%d")


def _end(day):
    return datetime.datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=MSK).timestamp() + 86400


def settle(reads):
    """Баланс дня по его замерам: (сумма, надёжно ли)."""
    good = [r for r in reads if not r[3]]
    if not good:
        return (max(r[1] for r in reads), False) if reads else (None, False)
    good.sort()
    pool = [r for r in good if r[0] >= good[-1][0] - LAST_HOURS * 3600]
    if len(pool) < 3:
        pool = good[-3:]
    calm = [r for r in pool if r[2] <= r[1] * 0.1]  # деньги в USDT, а не в монетах: цена монет не искажает итог
    v = sorted((r[1] for r in (calm if len(calm) >= 2 else pool)), reverse=True)
    for a, b in zip(v, v[1:]):
        if a - b <= a * AGREE:
            return a, True
    return v[0], False


async def load(redis):
    """Прочитать сохранённое. Не прочиталось — False: тогда и не пишем, чтобы не затереть."""
    if _st["loaded"]:
        return True
    if not redis:
        return False
    try:
        raw = await redis("GET", KEY)
        got = json.loads(raw) if raw else {}
    except Exception as e:
        print(f"[дни] не прочитал: {type(e).__name__} {str(e)[:100]}", flush=True)
        return False
    if _st["loaded"]:
        return True
    days.update(got)
    _st["loaded"] = True
    if not raw:
        try:
            seed()
        except Exception as e:
            print(f"[дни] прошлые отчёты не прочитал: {type(e).__name__} {str(e)[:100]}", flush=True)
    return True


async def save(redis):
    old = day_of(time.time() - KEEP_READS * 86400)
    for k, d in days.items():
        if k < old:
            d.pop("r", None)
    try:
        await redis("SET", KEY, json.dumps(days))
    except Exception as e:
        print(f"[дни] не сохранил: {type(e).__name__} {str(e)[:100]}", flush=True)


def add_read(total, coins, bad, t=None):
    t = t or time.time()
    d = days.setdefault(day_of(t), {})
    d.setdefault("r", []).append([round(t), round(float(total), 2), round(float(coins), 2), 1 if bad else 0])
    d["bal"], d["ok"] = settle(d["r"])


def add_pnl(by_day, partial, now=None):
    """Прибыль по дням из истории бирж {день: $}. Полный итог прошедшего дня неполным не заменяем."""
    now = now or time.time()
    first = not any("pnl" in d for d in days.values())
    for i in range(SHOW_DAYS if first else FIX_DAYS + 1):
        k = day_of(now - i * 86400)
        d = days.setdefault(k, {})
        done = "pnl" in d and not d.get("part") and d.get("pt", 0) > _end(k)
        if partial and done:
            continue
        d.update(pnl=round(float(by_day.get(k, 0)), 2), pt=round(now), part=1 if partial else 0)


def pnl_by_day(books, gas_log):
    """books: монета → (сделки, комиссии, списания, …). Прибыль считаем в день продажи, расходы — в день расхода."""
    out = {}
    for _, _, uses, *_ in books.values():
        for u in uses:
            if u["cost"] is None:
                continue
            if u["kind"] == "sell":
                x = u["usd"] - u["cost"]
            elif u["kind"] == "fee":
                x = -u["cost"]
            else:
                continue
            k = day_of(u["t"])
            out[k] = out.get(k, 0) + float(x)
    for g in gas_log or []:
        if g["c"] in books:
            k = day_of(g["t"])
            out[k] = out.get(k, 0) - float(g["usd"])
    return out


def seed():
    """Первый запуск: балансы прошлых дней — из отчётов «Прибыль», которые бот уже присылал (запись чата на сервере)."""
    import glob
    import os
    import chatlog
    if not chatlog.PATH:
        return
    folder, seen = os.path.dirname(chatlog.PATH), {}
    rows = list(chatlog.log)
    for path in glob.glob(os.path.join(folder, "chat-*.jsonl")) + [os.path.join(folder, "history.jsonl")]:
        try:
            with open(path) as f:
                rows += [json.loads(x) for x in f if "Капитал сейчас" in x]
        except (OSError, ValueError):
            continue

    def num(rx, text):
        m = re.search(rx + r"\s*([\d\s]+(?:\.\d+)?)\$", text)
        return float(re.sub(r"\s", "", m[1])) if m else None
    for r in rows:
        text = r.get("text") or ""
        total = num("Капитал сейчас:", text) if r.get("who") == "bot" else None
        if total:
            seen[int(r["t"])] = (total, num("• монеты", text) or 0, "Не посчитал" in text)
    last = None
    for t in sorted(seen):
        if seen[t] != last:  # тот же готовый отчёт, показанный ещё раз, — не новый замер
            add_read(*seen[t], t=t)
        last = seen[t]


# ---------- показ ----------

def rows(now=None):
    """[(день, баланс, прибыль, %, изменение баланса, расхождение, отметки)] от старых к новым."""
    today, out, prev = day_of(now or time.time()), [], None
    for k in sorted(days):
        d = days[k]
        bal, pnl = d.get("bal"), d.get("pnl")
        if bal is None and pnl is None:
            continue
        near = prev is not None and _end(k) - _end(prev[0]) == 86400 and bal is not None
        change = round(bal - prev[1], 2) if near else None
        gap = round(change - pnl, 2) if change is not None and pnl is not None else None
        marks = [m for m, on in (("день идёт", k == today), ("прибыль неполная", d.get("part")),
                                 ("баланс приблизительный", bal is not None and not d.get("ok"))) if on]
        out.append((k, bal, pnl, pnl / bal * 100 if bal and pnl is not None else None, change, gap, marks))
        prev = (k, bal) if bal is not None else None
    return out


def _n(x):
    return f"{x:,.0f}".replace(",", " ")


def big_gap(r):
    return r[5] is not None and abs(r[5]) >= max(15, (r[1] or 0) * 0.01) and "день идёт" not in r[6]


def text(month=None, now=None):
    """Таблица за месяц, без месяца — последние 31 день. Возвращает (сообщение, [месяцы, за которые есть данные])."""
    all_rows = rows(now)
    if not all_rows:
        return "📅 <b>По дням</b>\nЗамеров ещё нет, первый появится в течение часа.", []
    months = sorted({r[0][:7] for r in all_rows})
    show = [r for r in all_rows if r[0][:7] == month] if month in months else all_rows[-31:]
    title = f"{MONTHS[int(month[5:]) - 1]} {month[:4]}" if month in months else "последние"
    lines = ["День  Баланс   Прибыль"]
    for r in reversed(show):
        k, bal, pnl, pct, marks = *r[:4], r[6]
        lines.append(f"{k[8:]}.{k[5:7]} {_n(bal) + '$' if bal is not None else '—':>7} {f'{pnl:+.2f}$' if pnl is not None else '—':>9}"
                     + (f" {pct:+.1f}%" if pct is not None else "") + ("…" if "день идёт" in marks else "~" if marks else "*" if big_gap(r) else ""))
    got = [r[2] for r in show if r[2] is not None]
    out = [f"📅 <b>По дням: {title}</b>", "<pre>" + html.escape("\n".join(lines)) + "</pre>",
           f"Прибыль за эти дни: <b>{sum(got):+.2f}$</b>" + (f", в среднем {sum(got) / len(got):+.2f}$ в день" if got else "")]
    odd = [r for r in reversed(show) if big_gap(r)][:6]
    if odd:
        out.append("\n<b>Баланс изменился не так, как прибыль</b> (ввод, вывод или цена монет):")
        out += [f"* {k[8:]}.{k[5:7]}: баланс {ch:+.0f}$, прибыль {pnl:+.0f}$" for k, _, pnl, _, ch, _, _ in odd]
    notes = [s for c, s in (("…", "… день ещё идёт"), ("~", "~ мало точных замеров")) if any(x.endswith(c) for x in lines)]
    if notes:
        out.append("\n<i>" + ", ".join(notes) + "</i>")
    return "\n".join(out), months


def xlsx(now=None):
    """Вся таблица файлом Excel (без сторонних библиотек)."""
    head = ["Дата", "Баланс, $", "Прибыль, $", "Прибыль, %", "Изменение баланса, $", "Не объяснено прибылью, $", "Отметка"]
    zero = datetime.date(1899, 12, 30)

    def cell(col, n, v, style=0):
        ref = f"{'ABCDEFG'[col]}{n}"
        if v is None or v == "":
            return ""
        if isinstance(v, str):
            return f'<c r="{ref}" s="{style}" t="inlineStr"><is><t>{html.escape(v)}</t></is></c>'
        return f'<c r="{ref}" s="{style}"><v>{v}</v></c>'
    body = ['<row r="1">' + "".join(cell(i, 1, h, 3) for i, h in enumerate(head)) + "</row>"]
    for n, (k, bal, pnl, pct, ch, gap, marks) in enumerate(reversed(rows(now)), 2):
        vals = [(datetime.date.fromisoformat(k) - zero).days, bal, pnl, round(pct, 2) if pct is not None else None, ch, gap, ", ".join(marks)]
        body.append(f'<row r="{n}">' + "".join(cell(i, n, v, 1 if i == 0 else 2 if i < 6 else 0) for i, v in enumerate(vals)) + "</row>")
    top, ns = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>', "http://schemas.openxmlformats.org/"
    rel = ns + "officeDocument/2006/relationships"
    files = {
        "[Content_Types].xml": f'<Types xmlns="{ns}package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                               '<Default Extension="xml" ContentType="application/xml"/>'
                               + "".join(f'<Override PartName="/xl/{p}" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.{t}+xml"/>'
                                         for p, t in (("workbook.xml", "sheet.main"), ("worksheets/sheet1.xml", "worksheet"), ("styles.xml", "styles"))) + "</Types>",
        "_rels/.rels": f'<Relationships xmlns="{ns}package/2006/relationships"><Relationship Id="r1" Type="{rel}/officeDocument" Target="xl/workbook.xml"/></Relationships>',
        "xl/workbook.xml": f'<workbook xmlns="{ns}spreadsheetml/2006/main" xmlns:r="{rel}"><sheets><sheet name="По дням" sheetId="1" r:id="r1"/></sheets></workbook>',
        "xl/_rels/workbook.xml.rels": f'<Relationships xmlns="{ns}package/2006/relationships"><Relationship Id="r1" Type="{rel}/worksheet" Target="worksheets/sheet1.xml"/>'
                                      f'<Relationship Id="r2" Type="{rel}/styles" Target="styles.xml"/></Relationships>',
        "xl/styles.xml": f'<styleSheet xmlns="{ns}spreadsheetml/2006/main"><numFmts count="1"><numFmt numFmtId="164" formatCode="dd.mm.yyyy"/></numFmts>'
                         '<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font><font><b/><sz val="11"/><name val="Calibri"/></font></fonts>'
                         '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
                         '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
                         '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs><cellXfs count="4">'
                         + "".join(f'<xf numFmtId="{f}" fontId="{b}" fillId="0" borderId="0" xfId="0" applyNumberFormat="1" applyFont="1"/>' for f, b in ((0, 0), (164, 0), (4, 0), (0, 1)))
                         + '</cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>',
        "xl/worksheets/sheet1.xml": f'<worksheet xmlns="{ns}spreadsheetml/2006/main"><sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>'
                                    '<cols><col min="1" max="4" width="13" customWidth="1"/><col min="5" max="7" width="26" customWidth="1"/></cols><sheetData>' + "".join(body) + "</sheetData></worksheet>",
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, x in files.items():
            z.writestr(name, top + x)
    return buf.getvalue()
