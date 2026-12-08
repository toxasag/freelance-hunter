import os
import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from config import settings
from database.connection import init_db, get_db_session
from database.models import TelegramAccount, encrypt_session
from services.approval_notifier import notifier
from web.api import api_router

from services.subscription_scheduler import subscription_scheduler

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")


async def continuous_harvest_loop():
    """
    Фоновый непрерывный сбор свежих постов из всех активных аккаунтов Telegram.
    Проверяет новые входящие сообщения в отслеживаемых диалогах.
    """
    logger.info("🌾 continuous_harvest_loop запущен")
    await asyncio.sleep(15)
    while True:
        try:
            from services.channel_manager import channel_manager
            async with get_db_session() as session:
                res = await session.execute(
                    select(TelegramAccount).where(
                        TelegramAccount.status == "ACTIVE",
                        TelegramAccount.role.in_(["HARVESTER", "SCOUT"])
                    )
                )
                active_accounts = res.scalars().all()
                acc_ids = [a.id for a in active_accounts]

            for acc_id in acc_ids:
                try:
                    res_h = await asyncio.wait_for(
                        channel_manager.harvest_account_messages(acc_id),
                        timeout=600.0
                    )
                    if res_h.get("total_harvested", 0) > 0:
                        logger.info(f"🌾 Собрано {res_h.get('total_harvested')} сообщений из аккаунта #{acc_id}")
                except asyncio.TimeoutError:
                    logger.warning(f"⏱ Таймаут сбора (600с) для аккаунта #{acc_id} — переход к следующему")
                except Exception as e:
                    logger.warning(f"Ошибка сбора для аккаунта #{acc_id}: {e}")
                await asyncio.sleep(5)

            # Повторная ИИ-проверка заказов, у которых ранее произошел сбой ИИ
            try:
                from services.order_pipeline import retry_failed_ai_verifications
                retried = await asyncio.wait_for(retry_failed_ai_verifications(batch_limit=10), timeout=90.0)
                if retried > 0:
                    logger.info(f"🧠 Повторно перепроверено ИИ заказов после сбоя: {retried}")
            except asyncio.TimeoutError:
                logger.warning("⏱ Таймаут повторной ИИ-проверки (90с)")
            except Exception as e_retry:
                logger.debug(f"Повторная ИИ-проверка: {e_retry}")

            # Проверка входящих ответов и детекция бот-спама на OUTREACH аккаунтах
            try:
                from services.outreach_pool import outreach_manager
                await asyncio.wait_for(outreach_manager.check_outreach_replies(), timeout=90.0)
            except asyncio.TimeoutError:
                logger.warning("⏱ Таймаут проверки ответов аутрича (90с)")
            except Exception as e_rep:
                logger.warning(f"Ошибка проверки ответов аутрича: {e_rep}")

            # Автоматическая плавная отписка от неэффективных каналов (0 лидов за 3+ суток)
            try:
                pruned_count = await asyncio.wait_for(
                    channel_manager.auto_prune_low_yield_step(days_threshold=3.0, max_per_step=2),
                    timeout=90.0
                )
                if pruned_count > 0:
                    logger.info(f"🗑 Авто-отписка: освобождено {pruned_count} слотов от неэффективных каналов")
            except asyncio.TimeoutError:
                logger.warning("⏱ Таймаут авто-отписки (90с)")
            except Exception as e_prune:
                logger.debug(f"Фоновая авто-отписка: {e_prune}")
        except asyncio.CancelledError:
            logger.info("🌾 continuous_harvest_loop остановлен")
            break
        except Exception as e:
            logger.error(f"Ошибка в общем цикле continuous_harvest_loop: {e}")

        # Интервал между циклами проверки (45 секунд)
        await asyncio.sleep(45)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Инициализация таблиц БД
    await init_db()

    # 2. Запуск фонового мониторинга SLA 5 минут
    sla_task = asyncio.create_task(notifier.start_sla_monitor())

    # 3. Запуск фонового планировщика постепенных авто-подписок
    scheduler_task = subscription_scheduler.start()

    # 4. Запуск непрерывного фонового сборщика вакансий по всем активным аккаунтам
    harvest_task = asyncio.create_task(continuous_harvest_loop())

    yield

    # Остановка фоновых задач
    sla_task.cancel()
    subscription_scheduler.stop()
    harvest_task.cancel()
    try:
        await sla_task
    except asyncio.CancelledError:
        pass
    try:
        await harvest_task
    except asyncio.CancelledError:
        pass
    try:
        if scheduler_task and not scheduler_task.done():
            await scheduler_task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Freelance Hunter Core", lifespan=lifespan)

# Эндпоинты проверки жизнеспособности сервиса (Healthcheck)
@app.get("/health")
@app.get("/api/health")
async def health_check():
    return {
        "status": "ok",
        "service": "freelance-hunter",
        "port": settings.port,
        "database": "connected"
    }

# Монтирование статических файлов для аватарок диалогов
from fastapi.staticfiles import StaticFiles
STATIC_DIR = os.path.join(BASE_DIR, "static")
os.makedirs(os.path.join(STATIC_DIR, "avatars"), exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

app.include_router(api_router)


@app.api_route('/favicon.ico', methods=['GET', 'HEAD'], include_in_schema=False)
async def favicon():
    favicon_path = os.path.join(STATIC_DIR, "favicon.ico")
    if not os.path.exists(favicon_path):
        favicon_path = os.path.join(STATIC_DIR, "favicon.svg")
        return FileResponse(favicon_path, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})
    return FileResponse(favicon_path, media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})


@app.api_route('/favicon.svg', methods=['GET', 'HEAD'], include_in_schema=False)
async def favicon_svg():
    favicon_path = os.path.join(STATIC_DIR, "favicon.svg")
    return FileResponse(favicon_path, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.api_route('/apple-touch-icon.png', methods=['GET', 'HEAD'], include_in_schema=False)
@app.api_route('/apple-touch-icon-precomposed.png', methods=['GET', 'HEAD'], include_in_schema=False)
async def apple_touch_icon():
    icon_path = os.path.join(STATIC_DIR, "apple-touch-icon.png")
    return FileResponse(icon_path, media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    index_path = os.path.join(TEMPLATES_DIR, "index.html")
    with open(index_path, "r", encoding="utf-8") as f:
        return f.read()


@app.get("/ws")
async def ws_http_fallback():
    return {"status": "ok", "message": "WebSocket endpoint available via wss://"}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    notifier.register_ws(websocket)
    try:
        while True:
            # Держим соединение живым
            data = await websocket.receive_text()
    except WebSocketDisconnect:
        notifier.unregister_ws(websocket)
    except Exception:
        notifier.unregister_ws(websocket)
