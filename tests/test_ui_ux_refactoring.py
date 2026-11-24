import pytest
import pytest_asyncio
import httpx
from datetime import datetime, timezone
from sqlalchemy import select, delete

from database.connection import init_db, get_db_session
from database.models import Order
from web.app import app


@pytest_asyncio.fixture(autouse=True)
async def setup_database():
    """Инициализация базы данных и очистка тестовых данных перед каждым тестом."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(
            delete(Order).where(
                (Order.author_username.like("test_%")) |
                (Order.source_channel.like("%test%"))
            )
        )
        await session.commit()
    yield
    async with get_db_session() as session:
        await session.execute(
            delete(Order).where(
                (Order.author_username.like("test_%")) |
                (Order.source_channel.like("%test%"))
            )
        )
        await session.commit()


@pytest.mark.asyncio
async def test_html_template_ux_principles():
    """Проверяет соблюдение принципов чистого UX и отсутствие слопа в шаблоне."""
    with open("web/templates/index.html", "r", encoding="utf-8") as f:
        html = f.read()

    # 1. Фокус на главном: по умолчанию активна стадия «Отобраны» (qualified)
    assert "let currentPipelineStage = 'qualified';" in html
    assert "switchPipelineStage('qualified');" in html

    # 2. Порядок этапов воронки ориентирован на результат (Отобраны на 1-м месте)
    pos_qual = html.find('id="stageBtn_qualified"')
    pos_sent = html.find('id="stageBtn_sent"')
    pos_replied = html.find('id="stageBtn_replied"')
    pos_review = html.find('id="stageBtn_review"')
    pos_new = html.find('id="stageBtn_new"')
    pos_spam = html.find('id="stageBtn_spam"')

    assert pos_qual != -1 and pos_sent != -1 and pos_replied != -1
    assert pos_qual < pos_sent < pos_replied < pos_review < pos_new < pos_spam

    # 3. Наличие системы Undo для отмены случайных действий
    assert "function showUndoToast(" in html

    # 4. Живое автосохранение текста отклика при вводе
    assert "function onPitchInput(" in html

    # 5. Тактильный отклик при копировании
    assert "function copyPitchText(" in html
    assert "function copyContact(" in html

    # 6. Вторичные настройки ниш свернуты (Progressive disclosure)
    assert "function toggleTargetNichesDrawer()" in html
    assert 'id="targetNichesDrawer" class="hidden' in html

    # 7. Дублирующая вкладка allOrders скрыта из активной навигации
    assert 'id="tabBtnAllOrders" class="vc-tab-btn hidden"' in html

    # 8. Опасная кнопка сброса базы убрана из быстрого тулбара воронки
    assert 'id="btnResetAndCollect"' not in html


@pytest.mark.asyncio
async def test_api_orders_qualified_and_sent_flow():
    """Тестирует полный цикл: появление отобранного заказа, сохранение питча и перемещение в sent."""
    async with get_db_session() as session:
        order = Order(
            source_channel="t.me/test_freelance_leads",
            source_message_id=9901,
            author_username="test_client_ux_1",
            raw_text="Ищу senior python разработчика для интеграции API и FastAPI. Бюджет 120 000 руб.",
            clean_text="Ищу senior python разработчика для интеграции API и FastAPI. Бюджет 120 000 руб.",
            budget_raw="120 000 ₽",
            budget_rub=120000.0,
            score=90,
            score_reason="Высокий скоринг, целевой стек",
            status="APPROVED",
            market_niche="Разработка ботов",
            lead_contact="@test_client_ux_1",
            proposed_pitch="Здравствуйте! Готов реализовать проект на FastAPI быстро и надежно.",
            detected_at=datetime.now(timezone.utc)
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Заказ должен сразу отображаться в стадии qualified
        res_q = await client.get("/api/orders?stage=qualified")
        assert res_q.status_code == 200
        orders_q = res_q.json()
        assert any(o["id"] == order_id for o in orders_q)

        # В стадии sent его пока нет
        res_s1 = await client.get("/api/orders?stage=sent")
        assert not any(o["id"] == order_id for o in res_s1.json())

        # 2. Проверяем автосохранение текста отклика через эндпоинт save-pitch
        res_save = await client.post(f"/api/orders/{order_id}/save-pitch", json={
            "pitch": "Здравствуйте! Ознакомился с ТЗ по FastAPI. Имею 5+ лет опыта."
        })
        assert res_save.status_code == 200
        assert res_save.json()["success"] is True

        # 3. Отмечаем заказ как отправленный (markOrderSent)
        res_move = await client.post(f"/api/orders/{order_id}/stage", json={
            "target_stage": "sent",
            "pitch": "Здравствуйте! Ознакомился с ТЗ по FastAPI. Имею 5+ лет опыта."
        })
        assert res_move.status_code == 200
        assert res_move.json()["success"] is True

        # 4. Заказ обязан переместиться из qualified в sent
        res_q2 = await client.get("/api/orders?stage=qualified")
        assert not any(o["id"] == order_id for o in res_q2.json())

        res_s2 = await client.get("/api/orders?stage=sent")
        orders_s = res_s2.json()
        target_in_sent = next((o for o in orders_s if o["id"] == order_id), None)
        assert target_in_sent is not None
        assert target_in_sent["status"] == "SENT"
        assert target_in_sent["lead_status"] == "CONTACTED"
        assert "Имею 5+ лет опыта" in target_in_sent["sent_pitch"]

        # 5. Проверяем расчет pipeline-stats
        res_stats = await client.get("/api/orders/pipeline-stats")
        stats = res_stats.json()
        assert stats["sent"] >= 1
