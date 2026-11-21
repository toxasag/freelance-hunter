import os
import asyncio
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

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")


async def continuous_harvest_loop():
    """
    Фоновый непрерывный сбор свежих постов из всех активных аккаунтов Telegram.
    Каждые 60 секунд проверяет новые входящие сообщения в отслеживаемых диалогах.
    """
    await asyncio.sleep(10)
    while True:
        try:
            from services.channel_manager import channel_manager
            async with get_db_session() as session:
                res = await session.execute(
                    select(TelegramAccount).where(TelegramAccount.status == "ACTIVE")
                )
                active_accounts = res.scalars().all()
                acc_ids = [a.id for a in active_accounts]

            for acc_id in acc_ids:
                try:
                    await channel_manager.harvest_account_messages(acc_id)
                except Exception:
                    pass
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            break
        except Exception:
            pass

        # Интервал между итерациями проверки свежих сообщений (30 секунд)
        await asyncio.sleep(30)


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
