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
import logging
import os
from pathlib import Path

import asyncpg
from aiogram import Bot, Dispatcher, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart
from aiogram.types import (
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
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🚀 Запустить", web_app=WebAppInfo(url=WEBAPP_URL))]
        ]
    )


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    await save_user(message.from_user)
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


async def miniapp_page(_: web.Request) -> web.Response:
    return web.FileResponse(INDEX_FILE, headers={"Cache-Control": "no-cache"})


async def health(_: web.Request) -> web.Response:
    return web.Response(text="ok")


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
    await app["bot"].session.close()


def run_webhook() -> None:
    bot = build_bot()
    dp = Dispatcher()
    dp.include_router(router)

    app = web.Application()
    app["bot"] = bot
    app.router.add_get("/", health)  # для проверки и пингов (UptimeRobot и т.п.)
    app.router.add_get("/app", miniapp_page)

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
