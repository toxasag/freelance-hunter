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

    # 2. Инициализация пула аккаунтов (демо-сессии при первом старте)
    async with get_db_session() as session:
        res = await session.execute(select(TelegramAccount))
        if not res.scalars().first():
            # Заводим Аккаунт 1 (Harvester/Сбор) и пул Outreach аккаунтов
            accounts_data = [
                ("+79991112233", "harvester_primary", "HARVESTER", "socks5://proxy1.mobile.lan:1080"),
                ("+79992223344", "outreach_alpha", "OUTREACH", "socks5://proxy2.mobile.lan:1080"),
                ("+79993334455", "outreach_beta", "OUTREACH", "socks5://proxy3.mobile.lan:1080"),
                ("+79994445566", "outreach_gamma", "OUTREACH", "socks5://proxy4.mobile.lan:1080"),
                ("+79995556677", "outreach_delta", "OUTREACH", "socks5://proxy5.mobile.lan:1080"),
            ]
            for phone, uname, role, proxy in accounts_data:
                dummy_session = encrypt_session(f"1BJW_{uname}_dummy_string_session")
                acc = TelegramAccount(
                    phone=phone,
                    username=uname,
                    role=role,
                    proxy=proxy,
                    encrypted_session=dummy_session,
                    messages_sent_today=0,
                    status="ACTIVE"
                )
                session.add(acc)
            await session.commit()

    # 3. Запуск фонового мониторинга SLA 5 минут
    sla_task = asyncio.create_task(notifier.start_sla_monitor())

    yield

    # Остановка фоновых задач
    sla_task.cancel()
    try:
        await sla_task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Freelance Hunter Core", lifespan=lifespan)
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
