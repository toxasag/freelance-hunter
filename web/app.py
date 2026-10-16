import os
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select
from config import settings
from database.connection import init_db, get_db_session
from database.models import TelegramAccount, encrypt_session
from services.approval_notifier import notifier
from web.api import api_router

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Инициализация таблиц БД
    await init_db()

    # 2. Запуск фонового мониторинга SLA 5 минут
    sla_task = asyncio.create_task(notifier.start_sla_monitor())

    yield

    # Остановка фоновых задач
    sla_task.cancel()
    try:
        await sla_task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Freelance Hunter Core", lifespan=lifespan)

# Монтирование статических файлов для аватарок диалогов
from fastapi.staticfiles import StaticFiles
STATIC_DIR = os.path.join(BASE_DIR, "static")
os.makedirs(os.path.join(STATIC_DIR, "avatars"), exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

app.include_router(api_router)


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    index_path = os.path.join(TEMPLATES_DIR, "index.html")
    with open(index_path, "r", encoding="utf-8") as f:
        return f.read()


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
