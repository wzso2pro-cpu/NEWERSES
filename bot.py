"""
NEWERSES — Telegram-бот для обучения трейдингу (всё в одном файле).

Стек: aiogram 3 + aiohttp (вебхук) + asyncpg (Neon Postgres).
Хостинг: Render (Web Service). Локально без WEBHOOK/RENDER URL работает через polling.

Переменные окружения:
    BOT_TOKEN        — токен от @BotFather                         (обязательно)
    DATABASE_URL     — строка подключения Neon                      (обязательно для БД)
    BASE_URL         — публичный https-адрес сервиса. На Render подставится
                       автоматически из RENDER_EXTERNAL_URL
    WEBAPP_URL       — адрес мини-аппа. По умолчанию BASE_URL + /app
    WELCOME_PHOTO    — URL картинки ИЛИ file_id (необязательно).
                       Либо положи рядом с bot.py файл welcome.jpg
    WEBHOOK_SECRET   — секрет для вебхука (необязательно, иначе считается от токена)
    PORT             — порт (Render задаёт сам)

Render:
    Build Command: pip install aiogram asyncpg aiohttp
    Start Command: python bot.py
    Env: PYTHON_VERSION=3.12.7
"""

import asyncio
import hashlib
import random
import re
import secrets
from io import BytesIO
import hmac
import json
import time
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from urllib.parse import parse_qsl
import logging
import os
from pathlib import Path

import aiohttp
import asyncpg
from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont
from aiogram import Bot, Dispatcher, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (
    BufferedInputFile,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    MenuButtonWebApp,
    Message,
    User,
    WebAppInfo,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web

# ───────────────────────── Конфиг ─────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("newerses")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
BASE_URL = (os.getenv("BASE_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
WEBAPP_URL = os.getenv("WEBAPP_URL") or (f"{BASE_URL}/app" if BASE_URL else "")
WELCOME_PHOTO = os.getenv("WELCOME_PHOTO", "")
PORT = int(os.getenv("PORT", "8080"))

WEBHOOK_PATH = "/webhook"
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET") or hashlib.sha256(
    BOT_TOKEN.encode()
).hexdigest()[:32]

WELCOME_TEXT = (
    "<b>Привет! Добро пожаловать в NEWERSES</b> 👋\n\n"
    "Хочешь разобраться в трейдинге, но не знаешь, с чего начать? "
    "Здесь ты освоишь базу с полного нуля и без каких-либо финансовых вложений.\n\n"
    'Подписывайся на наш канал, чтобы не пропускать полезные материалы: '
    '<a href="https://t.me/NEWERSES">t.me/NEWERSES</a>\n\n'
    "Готов стартовать? Жми кнопку «Запустить» снизу! 👇"
)

# ───────────────────────── База данных (Neon) ─────────────────────────

pool: asyncpg.Pool | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id       BIGINT PRIMARY KEY,
    username      TEXT,
    first_name    TEXT,
    last_name     TEXT,
    language_code TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS accounts (
    user_id    BIGINT PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    balance    NUMERIC(18,2) NOT NULL DEFAULT 10000,
    theme      TEXT NOT NULL DEFAULT 'dark',
    cur        TEXT NOT NULL DEFAULT 'USD',
    sym        TEXT NOT NULL DEFAULT 'TON',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS trades (
    id         BIGSERIAL PRIMARY KEY,
    user_id    BIGINT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    sym        TEXT NOT NULL,
    dir        TEXT NOT NULL,
    amount     NUMERIC(18,2) NOT NULL,
    entry      NUMERIC(24,10) NOT NULL,
    exit_price NUMERIC(24,10),
    payout     NUMERIC(18,2) NOT NULL DEFAULT 0,
    status     TEXT NOT NULL DEFAULT 'open',
    opened_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ends_at    TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS trades_user_status ON trades (user_id, status);
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS lang TEXT;
CREATE TABLE IF NOT EXISTS referrals (
    invitee    BIGINT PRIMARY KEY,
    inviter    BIGINT NOT NULL,
    reward     NUMERIC(18,2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS referrals_inviter ON referrals (inviter);
CREATE TABLE IF NOT EXISTS transactions (
    id         BIGSERIAL PRIMARY KEY,
    user_id    BIGINT NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    kind       TEXT NOT NULL,
    amount     NUMERIC(18,2) NOT NULL,
    note       TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS transactions_user ON transactions (user_id, created_at DESC);
CREATE TABLE IF NOT EXISTS promos (
    code       TEXT PRIMARY KEY,
    amount     NUMERIC(18,2) NOT NULL,
    max_uses   INT NOT NULL,
    used       INT NOT NULL DEFAULT 0,
    created_by BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS promo_uses (
    code    TEXT NOT NULL,
    user_id BIGINT NOT NULL,
    used_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (code, user_id)
);
"""


async def init_db() -> None:
    global pool
    if not DATABASE_URL:
        log.warning("DATABASE_URL не задан — работаем без базы данных")
        return
    pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=1,
        max_size=5,
        statement_cache_size=0,  # совместимость с pooled-подключением Neon (pgbouncer)
        max_inactive_connection_lifetime=60,  # Neon засыпает — не держим мёртвые коннекты
    )
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    log.info("База данных подключена")


async def save_user(u: User) -> None:
    if pool is None:
        return
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO users (user_id, username, first_name, last_name, language_code)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (user_id) DO UPDATE SET
                    username      = EXCLUDED.username,
                    first_name    = EXCLUDED.first_name,
                    last_name     = EXCLUDED.last_name,
                    language_code = EXCLUDED.language_code,
                    last_seen     = NOW()
                """,
                u.id,
                u.username,
                u.first_name,
                u.last_name,
                u.language_code,
            )
    except Exception:
        log.exception("Не удалось сохранить пользователя %s", u.id)


# ───────────────────────── Хендлеры бота ─────────────────────────

router = Router()


def welcome_photo():
    """Картинка приветствия: env (URL/file_id) → локальный welcome.jpg → None."""
    if WELCOME_PHOTO:
        return WELCOME_PHOTO
    for name in ("welcome.jpg", "welcome.jpeg", "welcome.png"):
        p = Path(__file__).with_name(name)
        if p.exists():
            return FSInputFile(p)
    return None


def start_keyboard() -> InlineKeyboardMarkup | None:
    if not WEBAPP_URL.startswith("https://"):
        log.warning("WEBAPP_URL не https — кнопка мини-аппа не будет показана")
        return None
    rows = [[InlineKeyboardButton(text="🚀 Запустить", web_app=WebAppInfo(url=WEBAPP_URL))]]
    if BASE_URL.startswith("https://"):
        rows.append([InlineKeyboardButton(text="🌐 Версия в браузере", url=BASE_URL)])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject, bot: Bot) -> None:
    existed = await user_exists(message.from_user.id)
    await save_user(message.from_user)
    arg = command.args or ""
    if arg.startswith("promo_"):
        await handle_promo(message, arg[6:])
        return
    if not existed and arg.startswith("ref_") and arg[4:].isdigit():
        await apply_referral(bot, int(arg[4:]), message.from_user)
    kb = start_keyboard()
    photo = welcome_photo()

    if photo:
        await message.answer_photo(photo=photo, caption=WELCOME_TEXT, reply_markup=kb)
    else:
        await message.answer(
            WELCOME_TEXT,
            reply_markup=kb,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )


# ───────────────────────── Мини-апп (заглушка) ─────────────────────────

INDEX_FILE = Path(__file__).with_name("index.html")

STATIC = {
    "/manifest.webmanifest": ("manifest.webmanifest", "application/manifest+json"),
    "/sw.js": ("sw.js", "application/javascript"),
    "/icon-192.png": ("icon-192.png", "image/png"),
    "/icon-512.png": ("icon-512.png", "image/png"),
    "/icon-maskable.png": ("icon-maskable.png", "image/png"),
    "/apple-touch-icon.png": ("apple-touch-icon.png", "image/png"),
    "/favicon.svg": ("favicon.svg", "image/svg+xml"),
}


def static_handler(name: str, ctype: str):
    path = Path(__file__).with_name(name)

    async def handler(_: web.Request) -> web.Response:
        return web.FileResponse(path, headers={"Content-Type": ctype, "Cache-Control": "no-cache"})

    return handler


async def miniapp_page(_: web.Request) -> web.Response:
    return web.FileResponse(INDEX_FILE, headers={"Cache-Control": "no-cache"})


async def health(_: web.Request) -> web.Response:
    return web.Response(text="ok")


# ───────────────────────── Игровой счёт: API для мини-аппа ─────────────────────────

ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "8698662234").replace(" ", "").split(",") if x}
PAIRS = {"TON", "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "TRX"}
START_BAL, MAX_BAL, BONUS, PAYOUT = Decimal(10000), Decimal(1_000_000), Decimal(100), Decimal("0.85")
REF_REWARD = Decimal(3000)
BINANCE = "https://data-api.binance.vision/api/v3/"


def q(x) -> Decimal:
    return Decimal(x).quantize(Decimal("0.01"), ROUND_HALF_UP)


def check_init_data(raw: str):
    """Проверка подписи Telegram initData. Возвращает dict пользователя или None."""
    try:
        data = dict(parse_qsl(raw, strict_parsing=True))
        got = data.pop("hash")
        check = "\n".join(f"{k}={v}" for k, v in sorted(data.items()))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        calc = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, got):
            return None
        if time.time() - int(data.get("auth_date", 0)) > 3 * 86400:
            return None
        return json.loads(data["user"])
    except Exception:
        return None


WEB_SECRET = hashlib.sha256(("web:" + BOT_TOKEN).encode()).digest()


def check_login_widget(d: dict):
    """Проверка данных Telegram Login Widget (вход на сайте)."""
    try:
        got = str(d.pop("hash"))
        check = "\n".join(f"{k}={d[k]}" for k in sorted(d))
        calc = hmac.new(hashlib.sha256(BOT_TOKEN.encode()).digest(), check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, got) or time.time() - int(d["auth_date"]) > 86400:
            return None
        return d
    except Exception:
        return None


def make_token(uid: int) -> str:
    p = f"{uid}.{int(time.time()) + 30 * 86400}"
    return p + "." + hmac.new(WEB_SECRET, p.encode(), hashlib.sha256).hexdigest()[:32]


def read_token(tok: str):
    try:
        uid, exp, sig = tok.split(".")
        calc = hmac.new(WEB_SECRET, f"{uid}.{exp}".encode(), hashlib.sha256).hexdigest()[:32]
        if hmac.compare_digest(calc, sig) and int(exp) > time.time():
            return int(uid)
    except Exception:
        pass
    return None


def err(msg: str, status: int = 400, code: str | None = None) -> web.Response:
    return web.json_response({"error": msg, "code": code}, status=status)


async def auth(request: web.Request):
    """Возвращает user_id или None. Заодно создаёт пользователя и счёт."""
    wid = read_token(request.headers.get("X-Web-Token", ""))
    if wid and pool is not None:  # вход с сайта: профиль уже в базе
        async with pool.acquire() as conn:
            if await conn.fetchval("SELECT 1 FROM users WHERE user_id=$1", wid):
                await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", wid, START_BAL)
                return wid
        return None
    u = check_init_data(request.headers.get("X-Init-Data", ""))
    if not u or pool is None:
        return None
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO users (user_id, username, first_name, last_name, language_code)
               VALUES ($1,$2,$3,$4,$5)
               ON CONFLICT (user_id) DO UPDATE SET username=EXCLUDED.username,
                 first_name=EXCLUDED.first_name, last_seen=NOW()""",
            u["id"], u.get("username"), u.get("first_name"), u.get("last_name"), u.get("language_code"),
        )
        await conn.execute(
            "INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", u["id"], START_BAL
        )
    return u["id"]


async def get_price(app, sym: str, ts: float | None = None):
    """Цена с Binance (на момент ts, если задан), запасной вариант — OKX."""
    s = app["http"]
    try:
        if ts:
            async with s.get(BINANCE + "klines", params={
                "symbol": sym + "USDT", "interval": "1s", "startTime": int(ts * 1000), "limit": 1}) as r:
                k = await r.json()
                if isinstance(k, list) and k:
                    return Decimal(k[0][4])
        async with s.get(BINANCE + "ticker/price", params={"symbol": sym + "USDT"}) as r:
            return Decimal((await r.json())["price"])
    except Exception:
        log.warning("Binance недоступен для %s, пробуем OKX", sym)
    try:
        async with s.get("https://www.okx.com/api/v5/market/ticker", params={"instId": f"{sym}-USDT"}) as r:
            return Decimal((await r.json())["data"][0]["last"])
    except Exception:
        log.exception("Не удалось получить цену %s", sym)
        return None


async def settle_user(app, uid: int) -> list:
    """Закрывает истёкшие сделки, начисляет выплаты, бонус при нуле. Возвращает результаты."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT id, sym, dir, amount, entry, ends_at FROM trades
               WHERE user_id=$1 AND status='open' AND ends_at <= NOW() - INTERVAL '2 seconds'""", uid)
    prices = {r["id"]: await get_price(app, r["sym"], r["ends_at"].timestamp()) for r in rows}
    results = []
    async with pool.acquire() as conn, conn.transaction():
        bal = await conn.fetchval("SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE", uid)
        for r in rows:
            px = prices[r["id"]]
            if px is None:
                continue
            if px == r["entry"]:
                res, pay = "tie", r["amount"]
            elif (px > r["entry"]) == (r["dir"] == "up"):
                res, pay = "win", q(r["amount"] * (1 + PAYOUT))
            else:
                res, pay = "lose", Decimal(0)
            done = await conn.fetchval(
                "UPDATE trades SET status=$2, exit_price=$3, payout=$4 WHERE id=$1 AND status='open' RETURNING id",
                r["id"], res, px, pay)
            if done:
                bal += pay
                results.append({"result": res, "amount": float(r["amount"]), "profit": float(pay - r["amount"])})
        bal = min(bal, MAX_BAL)
        has_open = await conn.fetchval("SELECT 1 FROM trades WHERE user_id=$1 AND status='open' LIMIT 1", uid)
        if bal < Decimal("0.01") and not has_open:
            bal = BONUS
            await conn.execute("INSERT INTO transactions (user_id, kind, amount) VALUES ($1,'bonus',$2)", uid, BONUS)
            results.append({"result": "bonus", "amount": 0, "profit": float(BONUS)})
        await conn.execute("UPDATE accounts SET balance=$2, updated_at=NOW() WHERE user_id=$1", uid, bal)
    return results


async def api_state(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    results = await settle_user(request.app, uid)
    async with pool.acquire() as conn:
        a = await conn.fetchrow("SELECT balance, theme, cur, sym, lang FROM accounts WHERE user_id=$1", uid)
        t = await conn.fetch(
            "SELECT sym, dir, amount, entry, ends_at FROM trades WHERE user_id=$1 AND status='open' ORDER BY id", uid)
    async with pool.acquire() as conn:
        rf = await conn.fetchrow("SELECT COUNT(*) AS n, COALESCE(SUM(reward),0) AS s FROM referrals WHERE inviter=$1", uid)
        nm = await conn.fetchval("SELECT first_name FROM users WHERE user_id=$1", uid)
    uname = request.app.get("bot_username")
    return web.json_response({
        "balance": float(a["balance"]), "theme": a["theme"], "cur": a["cur"], "sym": a["sym"], "lang": a["lang"], "name": nm, "uid": uid,
        "ref": {"link": f"https://t.me/{uname}?start=ref_{uid}" if uname else "",
                "count": rf["n"], "earned": float(rf["s"])},
        "trades": [{"sym": x["sym"], "dir": x["dir"], "amount": float(x["amount"]),
                    "entry": float(x["entry"]), "ends": x["ends_at"].timestamp()} for x in t],
        "results": results,
    })


async def api_trade(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    try:
        d = await request.json()
        sym, direction = str(d["sym"]).upper(), d["dir"]
        amount, minutes = q(Decimal(str(d["amount"]))), float(d["minutes"])
    except Exception:
        return err("Неверные данные")
    if sym not in PAIRS or direction not in ("up", "down") or not (0.1 <= minutes <= 60) or amount <= 0:
        return err("Неверные параметры сделки")
    entry = await get_price(request.app, sym)
    if entry is None:
        return err("Курс сейчас недоступен, попробуй ещё раз", 503)
    async with pool.acquire() as conn, conn.transaction():
        bal = await conn.fetchval("SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE", uid)
        if amount > bal:
            return err("Недостаточно средств")
        await conn.execute("UPDATE accounts SET balance=balance-$2, updated_at=NOW() WHERE user_id=$1", uid, amount)
        ends = await conn.fetchval(
            """INSERT INTO trades (user_id, sym, dir, amount, entry, ends_at)
               VALUES ($1,$2,$3,$4,$5, NOW() + make_interval(secs => $6)) RETURNING ends_at""",
            uid, sym, direction, amount, entry, minutes * 60)
    return web.json_response({"balance": float(bal - amount), "trade": {
        "sym": sym, "dir": direction, "amount": float(amount), "entry": float(entry), "ends": ends.timestamp()}})


async def api_settings(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    try:
        d = await request.json()
    except Exception:
        return err("Неверные данные")
    theme = d.get("theme") if d.get("theme") in ("light", "dark") else None
    cur = d.get("cur") if d.get("cur") in ("USD", "RUB", "UAH") else None
    sym = d.get("sym") if d.get("sym") in PAIRS else None
    lang = d.get("lang") if d.get("lang") in ("ru", "uk", "en") else None
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE accounts SET theme=COALESCE($2,theme), cur=COALESCE($3,cur), sym=COALESCE($4,sym), lang=COALESCE($5,lang) WHERE user_id=$1",
            uid, theme, cur, sym, lang)
    return web.json_response({"ok": True})


async def api_reset(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("UPDATE trades SET status='cancel' WHERE user_id=$1 AND status='open'", uid)
        await conn.execute("UPDATE accounts SET balance=$2, updated_at=NOW() WHERE user_id=$1", uid, START_BAL)
    return web.json_response({"balance": float(START_BAL)})


async def api_config(request: web.Request) -> web.Response:
    return web.json_response({"bot": request.app.get("bot_username", "")})


async def api_web_login(request: web.Request) -> web.Response:
    try:
        d = await request.json()
    except Exception:
        return err("Неверные данные")
    u = check_login_widget(dict(d)) if isinstance(d, dict) else None
    if not u or pool is None:
        return err("Не удалось проверить вход через Telegram", 401)
    uid = int(u["id"])
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO users (user_id, username, first_name, last_name)
               VALUES ($1,$2,$3,$4)
               ON CONFLICT (user_id) DO UPDATE SET username=EXCLUDED.username,
                 first_name=EXCLUDED.first_name, last_seen=NOW()""",
            uid, u.get("username"), u.get("first_name"), u.get("last_name"))
        await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", uid, START_BAL)
    return web.json_response({"token": make_token(uid)})


async def api_history(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT * FROM (
                 SELECT 'trade' AS type, sym, dir, amount, payout - amount AS profit, NULL::text AS kind, NULL::text AS note, ends_at AS t
                 FROM trades WHERE user_id=$1 AND status IN ('win','lose','tie')
                 UNION ALL
                 SELECT 'tx', NULL, NULL, ABS(amount), amount, kind, note, created_at
                 FROM transactions WHERE user_id=$1
               ) h ORDER BY t DESC LIMIT 100""", uid)
    items = []
    for r in rows:
        t = int(r["t"].timestamp() * 1000)
        if r["type"] == "trade":
            items.append({"type": "trade", "sym": r["sym"], "dir": r["dir"], "amount": float(r["amount"]),
                          "profit": float(r["profit"]), "t": t})
        else:
            items.append({"type": "tx", "kind": r["kind"], "note": r["note"] or "", "amount": float(r["profit"]), "t": t})
    return web.json_response({"items": items})


async def api_transfer(request: web.Request) -> web.Response:
    uid = await auth(request)
    if uid is None:
        return err("Нет авторизации", 401)
    try:
        d = await request.json()
        to, amount = int(d["to"]), q(Decimal(str(d["amount"])))
    except Exception:
        return err("Неверные данные")
    if to == uid:
        return err("Нельзя перевести самому себе", 400, "self")
    if amount < 1:
        return err("Минимальная сумма перевода — 1$", 400, "min")
    async with pool.acquire() as conn, conn.transaction():
        rcp = await conn.fetchval("SELECT COALESCE(first_name, '') FROM users WHERE user_id=$1", to)
        if rcp is None:
            return err("Получатель не найден — он должен хотя бы раз запустить бота", 404, "nouser")
        await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", to, START_BAL)
        rows = await conn.fetch("SELECT user_id, balance FROM accounts WHERE user_id IN ($1,$2) ORDER BY user_id FOR UPDATE", uid, to)
        bal = {r["user_id"]: r["balance"] for r in rows}
        if amount > bal[uid]:
            return err("Недостаточно средств", 400, "nofunds")
        if bal[to] + amount > MAX_BAL:
            return err("Баланс получателя не может превышать 1.000.000$", 400, "maxrecv")
        me = await conn.fetchval("SELECT COALESCE(first_name, '') FROM users WHERE user_id=$1", uid)
        await conn.execute("UPDATE accounts SET balance=balance-$2, updated_at=NOW() WHERE user_id=$1", uid, amount)
        await conn.execute("UPDATE accounts SET balance=balance+$2, updated_at=NOW() WHERE user_id=$1", to, amount)
        await conn.execute(
            "INSERT INTO transactions (user_id, kind, amount, note) VALUES ($1,'transfer_out',$2,$3), ($4,'transfer_in',$5,$6)",
            uid, -amount, f"{to}|{rcp}", to, amount, f"{uid}|{me}")
    try:
        await request.app["bot"].send_message(to, f"💸 Вам перевели {fmt_money(amount)}$ от {me or 'игрока'} (ID {uid})")
    except Exception:
        pass
    return web.json_response({"balance": float(bal[uid] - amount), "name": rcp or str(to)})


async def user_exists(uid: int) -> bool:
    if pool is None:
        return True
    async with pool.acquire() as conn:
        return bool(await conn.fetchval("SELECT 1 FROM users WHERE user_id=$1", uid))


async def apply_referral(bot: Bot, inviter: int, u: User) -> None:
    """Новый пользователь пришёл по ссылке: пригласившему +3000$ (один раз за каждого)."""
    if pool is None or inviter == u.id:
        return
    async with pool.acquire() as conn, conn.transaction():
        if not await conn.fetchval("SELECT 1 FROM users WHERE user_id=$1", inviter):
            return
        ok = await conn.fetchval(
            "INSERT INTO referrals (invitee, inviter, reward) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING invitee",
            u.id, inviter, REF_REWARD)
        if not ok:
            return
        await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", inviter, START_BAL)
        await conn.execute("UPDATE accounts SET balance=LEAST(balance+$2,$3), updated_at=NOW() WHERE user_id=$1",
                           inviter, REF_REWARD, MAX_BAL)
        await conn.execute("INSERT INTO transactions (user_id, kind, amount, note) VALUES ($1,'ref',$2,$3)",
                           inviter, REF_REWARD, str(u.id))
    try:
        await bot.send_message(inviter, f"🎉 По твоей ссылке пришёл новый участник! +{REF_REWARD}$ на баланс")
    except Exception:
        pass


# ───────────────────────── Промокоды и картинка активации ─────────────────────────

FONT_PATH = Path(__file__).with_name("font.ttf")
PROMO_TXT = {
    "ru": ("ПРОМОКОД АКТИВИРОВАН", "начислено на баланс", "для", "КОД"),
    "uk": ("ПРОМОКОД АКТИВОВАНО", "нараховано на баланс", "для", "КОД"),
    "en": ("PROMO CODE ACTIVATED", "credited to your balance", "for", "CODE"),
}
TODAY = "(date_trunc('day', NOW() AT TIME ZONE 'Europe/Kiev') AT TIME ZONE 'Europe/Kiev')"


def fmt_money(x) -> str:
    i, fr = f"{Decimal(x):.2f}".split(".")
    i = f"{int(i):,}".replace(",", ".")
    return i if fr == "00" else f"{i},{fr}"


def _font(size: int):
    try:
        return ImageFont.truetype(str(FONT_PATH), size)
    except Exception:
        return ImageFont.load_default(size)


def _diag(w: int, h: int, c1, c2) -> Image.Image:
    gv = Image.linear_gradient("L").resize((w, h))
    gh = Image.linear_gradient("L").transpose(Image.Transpose.ROTATE_90).resize((w, h))
    m = ImageChops.add(gh, gv, scale=2)
    return Image.composite(Image.new("RGB", (w, h), c2), Image.new("RGB", (w, h), c1), m)


def _logo(size: int) -> Image.Image:
    im = _diag(size, size, (139, 108, 255), (53, 212, 255)).convert("RGBA")
    mask = Image.new("L", (size, size), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, size - 1, size - 1), radius=int(size * 120 / 512), fill=255)
    im.putalpha(mask)
    d, k = ImageDraw.Draw(im), size / 512
    for x, y0, y1, a in [(148, 240, 364, .7), (256, 172, 348, .7), (364, 112, 312, .7)]:
        d.line((x * k, y0 * k, x * k, y1 * k), fill=(255, 255, 255, int(255 * a)), width=max(2, int(12 * k)))
    for x, y0, y1, a in [(120, 268, 338, .6), (228, 204, 320, .85), (336, 140, 280, 1)]:
        d.rounded_rectangle((x * k, y0 * k, (x + 56) * k, y1 * k), radius=int(16 * k), fill=(255, 255, 255, int(255 * a)))
    return im


def promo_image(amount: Decimal, code: str, name: str, lang: str) -> bytes:
    W, H = 1080, 1350
    title, sub, for_, code_lbl = PROMO_TXT.get(lang, PROMO_TXT["en"])
    img = _diag(W, H, (12, 10, 32), (32, 14, 70)).convert("RGBA")
    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    gd = ImageDraw.Draw(glow)
    gd.ellipse((-250, -250, 650, 550), fill=(139, 108, 255, 130))
    gd.ellipse((520, 150, 1320, 950), fill=(53, 212, 255, 80))
    gd.ellipse((150, 950, 950, 1650), fill=(255, 91, 138, 70))
    img.alpha_composite(glow.filter(ImageFilter.GaussianBlur(110)))
    d = ImageDraw.Draw(img)
    rnd = random.Random(code)
    for _ in range(80):
        x, y, r = rnd.randint(0, W), rnd.randint(0, H), rnd.randint(4, 11)
        col = rnd.choice([(139, 108, 255), (53, 212, 255), (50, 240, 176), (255, 91, 138), (255, 214, 102)]) + (rnd.randint(120, 230),)
        d.ellipse((x - r, y - r, x + r, y + r), fill=col)
    card = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    ImageDraw.Draw(card).rounded_rectangle((70, 170, W - 70, H - 110), radius=64, fill=(14, 12, 34, 210), outline=(255, 255, 255, 45), width=2)
    img.alpha_composite(card)
    logo = _logo(190)
    halo = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    ImageDraw.Draw(halo).ellipse((W // 2 - 150, 170 - 150, W // 2 + 150, 170 + 150), fill=(139, 108, 255, 150))
    img.alpha_composite(halo.filter(ImageFilter.GaussianBlur(50)))
    img.alpha_composite(logo, (W // 2 - 95, 170 - 95))
    d = ImageDraw.Draw(img)

    def ctext(y, text, size, fill, spacing=0):
        f = _font(size)
        if spacing:
            ws = [d.textlength(c, font=f) for c in text]
            x = (W - (sum(ws) + spacing * (len(text) - 1))) / 2
            for c, w in zip(text, ws):
                d.text((x, y), c, font=f, fill=fill, anchor="lm")
                x += w + spacing
        else:
            d.text((W / 2, y), text, font=f, fill=fill, anchor="mm")

    ctext(330, "NEWERSES", 34, (150, 146, 190), spacing=14)
    cy = 450
    d.ellipse((W // 2 - 64, cy - 64, W // 2 + 64, cy + 64), fill=(50, 240, 176))
    d.line([(W // 2 - 30, cy + 2), (W // 2 - 8, cy + 26), (W // 2 + 32, cy - 22)], fill=(6, 30, 22), width=18, joint="curve")
    ctext(575, title, 44, (255, 255, 255), spacing=5)
    txt, size = f"+{fmt_money(amount)}$", 250
    while size > 80 and d.textlength(txt, font=_font(size)) > W - 260:
        size -= 10
    mask = Image.new("L", (W, H), 0)
    ImageDraw.Draw(mask).text((W / 2, 770), txt, font=_font(size), fill=255, anchor="mm")
    gl = Image.new("RGBA", (W, H), (139, 108, 255, 255))
    gl.putalpha(mask.filter(ImageFilter.GaussianBlur(30)).point(lambda v: int(v * 0.75)))
    img.alpha_composite(gl)
    img.paste(_diag(W, H, (160, 130, 255), (53, 230, 255)), (0, 0), mask)
    d = ImageDraw.Draw(img)
    ctext(935, sub, 44, (176, 172, 206))
    chip = f"{code_lbl} · {code}"
    cw = d.textlength(chip, font=_font(40)) + 90
    ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    od = ImageDraw.Draw(ov)
    od.line((260, 1015, W - 260, 1015), fill=(255, 255, 255, 45), width=2)
    od.rounded_rectangle((W / 2 - cw / 2, 1060, W / 2 + cw / 2, 1144), radius=42, fill=(255, 255, 255, 22), outline=(139, 108, 255, 200), width=3)
    img.alpha_composite(ov)
    d = ImageDraw.Draw(img)
    ctext(1102, chip, 40, (236, 235, 248))
    clean = "".join(c for c in name if ord(c) < 0x2600).strip()[:24]
    if clean:
        ctext(1190, f"{for_} {clean}", 34, (150, 146, 190))
    buf = BytesIO()
    img.convert("RGB").save(buf, "JPEG", quality=92)
    return buf.getvalue()


async def activate_promo(uid: int, code: str):
    if pool is None:
        return "none", None
    async with pool.acquire() as conn, conn.transaction():
        p = await conn.fetchrow("SELECT amount, max_uses, used FROM promos WHERE code=$1 FOR UPDATE", code)
        if not p:
            return "none", None
        if await conn.fetchval("SELECT 1 FROM promo_uses WHERE code=$1 AND user_id=$2", code, uid):
            return "dup", None
        if p["used"] >= p["max_uses"]:
            return "over", None
        ok = await conn.fetchval("INSERT INTO promo_uses (code, user_id) VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING user_id", code, uid)
        if not ok:
            return "dup", None
        await conn.execute("UPDATE promos SET used=used+1 WHERE code=$1", code)
        await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", uid, START_BAL)
        bal = await conn.fetchval("SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE", uid)
        new = min(bal + p["amount"], MAX_BAL)
        await conn.execute("UPDATE accounts SET balance=$2, updated_at=NOW() WHERE user_id=$1", uid, new)
        await conn.execute("INSERT INTO transactions (user_id, kind, amount, note) VALUES ($1,'promo',$2,$3)", uid, new - bal, code)
        return "ok", new - bal


async def handle_promo(message: Message, code: str) -> None:
    u, code = message.from_user, code.upper()
    st, got = await activate_promo(u.id, code)
    if st != "ok":
        msg = {"none": "❌ Такого промокода не существует",
               "over": "😔 Этот промокод уже использован максимальное число раз",
               "dup": "ℹ️ Ты уже активировал этот промокод"}[st]
        await message.answer(msg, reply_markup=start_keyboard())
        return
    async with pool.acquire() as conn:
        lang = await conn.fetchval("SELECT lang FROM accounts WHERE user_id=$1", u.id)
    lang = lang or {"uk": "uk", "ru": "ru"}.get((u.language_code or "en")[:2], "en")
    png = await asyncio.to_thread(promo_image, got, code, u.first_name or "", lang)
    title, sub = PROMO_TXT[lang][0], PROMO_TXT[lang][1]
    await message.answer_photo(BufferedInputFile(png, "promo.jpg"),
                               caption=f"🎁 {title}\n+{fmt_money(got)}$ — {sub}", reply_markup=start_keyboard())


def _is_admin(m: Message) -> bool:
    return bool(m.from_user and m.from_user.id in ADMIN_IDS)


@router.message(Command("promo"))
async def cmd_promo(message: Message, command: CommandObject, bot: Bot) -> None:
    if not _is_admin(message):
        return
    args = (command.args or "").split()
    usage = "Формат: /promo сумма активаций [код]\nПример: /promo 500 10\nИли со своим кодом: /promo 500 10 NEWYEAR"
    try:
        amount, uses = q(Decimal(args[0].replace(",", "."))), int(args[1])
        code = args[2].upper() if len(args) > 2 else secrets.token_hex(4).upper()
        assert 0 < amount <= MAX_BAL and 1 <= uses <= 1_000_000 and re.fullmatch(r"[A-Z0-9_-]{3,24}", code) and len(args) <= 3
    except Exception:
        await message.answer(usage)
        return
    if pool is None:
        await message.answer("База данных не подключена")
        return
    async with pool.acquire() as conn:
        ok = await conn.fetchval("INSERT INTO promos (code, amount, max_uses, created_by) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING code",
                                 code, amount, uses, message.from_user.id)
    if not ok:
        await message.answer("Такой код уже существует, выбери другой")
        return
    link = f"https://t.me/{(await bot.get_me()).username}?start=promo_{code}"
    await message.answer(f"✅ Промокод создан\n\nКод: {code}\nСумма: {fmt_money(amount)}$\nАктиваций: {uses}\n\nСсылка:\n{link}",
                         link_preview_options=LinkPreviewOptions(is_disabled=True))


@router.message(Command("promos"))
async def cmd_promos(message: Message) -> None:
    if not _is_admin(message) or pool is None:
        return
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT code, amount, max_uses, used FROM promos ORDER BY created_at DESC LIMIT 20")
    await message.answer("🎟 Последние промокоды:\n" + "\n".join(f"{r['code']} · {fmt_money(r['amount'])}$ · {r['used']}/{r['max_uses']}" for r in rows) if rows else "Промокодов пока нет")


@router.message(Command("stats"))
async def cmd_stats(message: Message) -> None:
    if not _is_admin(message) or pool is None:
        return
    async with pool.acquire() as conn:
        r = await conn.fetchrow(f"""SELECT COUNT(*) AS total,
            COUNT(*) FILTER (WHERE created_at >= {TODAY}) AS new_today,
            COUNT(*) FILTER (WHERE last_seen >= {TODAY}) AS active_today FROM users""")
        tr = await conn.fetchval(f"SELECT COUNT(*) FROM trades WHERE opened_at >= {TODAY}")
    await message.answer(f"📊 Статистика бота\n\n👥 Всего пользователей: {r['total']}\n🆕 Новых сегодня: {r['new_today']}\n"
                         f"🔥 Активных сегодня: {r['active_today']}\n🎮 Сделок сегодня: {tr}")


# ───────────────────────── Команды администратора ─────────────────────────


@router.message(Command("give"))
async def cmd_give(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user or message.from_user.id not in ADMIN_IDS:
        return
    args = (command.args or "").split()
    if len(args) != 2:
        await message.answer("Формат: /give @username сумма\nПример: /give @ivan 5000\nОтрицательное число списывает баланс.")
        return
    uname = args[0].lstrip("@")
    try:
        amount = q(Decimal(args[1].replace(",", ".")))
    except InvalidOperation:
        await message.answer("Сумма указана неверно. Пример: /give @ivan 5000")
        return
    if pool is None:
        await message.answer("База данных не подключена")
        return
    async with pool.acquire() as conn, conn.transaction():
        uid = await conn.fetchval("SELECT user_id FROM users WHERE lower(username)=lower($1)", uname)
        if not uid:
            await message.answer(f"Пользователь @{uname} не найден. Он должен хотя бы раз нажать /start в боте.")
            return
        await conn.execute("INSERT INTO accounts (user_id, balance) VALUES ($1,$2) ON CONFLICT DO NOTHING", uid, START_BAL)
        old = await conn.fetchval("SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE", uid)
        new = min(max(old + amount, Decimal(0)), MAX_BAL)
        await conn.execute("UPDATE accounts SET balance=$2, updated_at=NOW() WHERE user_id=$1", uid, new)
        await conn.execute("INSERT INTO transactions (user_id, kind, amount) VALUES ($1,'admin',$2)", uid, new - old)
    await message.answer(f"✅ @{uname}: {old}$ → {new}$")
    try:
        await bot.send_message(uid, f"💰 Администратор изменил твой баланс. Теперь у тебя {new}$")
    except Exception:
        pass


# ───────────────────────── Запуск ─────────────────────────


def build_bot() -> Bot:
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN")
    return Bot(
        token=BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )


async def on_startup(app: web.Application) -> None:
    bot: Bot = app["bot"]
    app["http"] = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8))
    app["bot_username"] = (await bot.get_me()).username
    await init_db()
    await bot.set_webhook(
        url=f"{BASE_URL}{WEBHOOK_PATH}",
        secret_token=WEBHOOK_SECRET,
        drop_pending_updates=True,
        allowed_updates=["message", "callback_query"],
    )
    if WEBAPP_URL.startswith("https://"):
        await bot.set_chat_menu_button(
            menu_button=MenuButtonWebApp(text="Запустить", web_app=WebAppInfo(url=WEBAPP_URL))
        )
    log.info("Webhook: %s%s | WebApp: %s", BASE_URL, WEBHOOK_PATH, WEBAPP_URL)


async def on_cleanup(app: web.Application) -> None:
    if pool:
        await pool.close()
    await app["http"].close()
    await app["bot"].session.close()


def run_webhook() -> None:
    bot = build_bot()
    dp = Dispatcher()
    dp.include_router(router)

    app = web.Application()
    app["bot"] = bot
    app.router.add_get("/", miniapp_page)  # сайт (версия в браузере); отвечает 200 и для UptimeRobot
    app.router.add_get("/health", health)
    for url, (fname, ctype) in STATIC.items():
        app.router.add_get(url, static_handler(fname, ctype))
    app.router.add_get("/app", miniapp_page)
    app.router.add_get("/api/config", api_config)
    app.router.add_post("/api/web-login", api_web_login)
    app.router.add_get("/api/state", api_state)
    app.router.add_post("/api/trade", api_trade)
    app.router.add_post("/api/settings", api_settings)
    app.router.add_post("/api/reset", api_reset)
    app.router.add_get("/api/history", api_history)
    app.router.add_post("/api/transfer", api_transfer)

    SimpleRequestHandler(
        dispatcher=dp, bot=bot, secret_token=WEBHOOK_SECRET
    ).register(app, path=WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    web.run_app(app, host="0.0.0.0", port=PORT)


async def run_polling() -> None:
    """Локальная разработка: BASE_URL нет → polling. Кнопка заработает, если задать WEBAPP_URL (https)."""
    bot = build_bot()
    dp = Dispatcher()
    dp.include_router(router)
    await init_db()
    await bot.delete_webhook(drop_pending_updates=True)
    try:
        await dp.start_polling(bot)
    finally:
        if pool:
            await pool.close()
        await bot.session.close()


if __name__ == "__main__":
    if BASE_URL:
        run_webhook()
    else:
        asyncio.run(run_polling())
