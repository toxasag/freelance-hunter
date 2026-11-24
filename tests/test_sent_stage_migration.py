import pytest
import pytest_asyncio
import httpx
from datetime import datetime, timezone
from sqlalchemy import select, delete
from database.connection import init_db, get_db_session
from database.models import Order, TelegramAccount, encrypt_session
from web.app import app


@pytest_asyncio.fixture(autouse=True)
async def setup_database():
    """Инициализация базы данных и очистка тестовых данных перед каждым тестом."""
    await init_db()
    async with get_db_session() as session:
        # Удаляем тестовые заказы с префиксом test_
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
async def test_manual_move_from_qualified_to_sent():
    """
    Проверка ручного переноса заказа из вкладки «Отобраны» во вкладку «Откликнулись»
    через POST /api/orders/{id}/stage с target_stage='sent'.
    """
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        order = Order(
            source_channel="@test_orders_chan",
            author_username="test_author_manual",
            lead_contact="@test_author_manual",
            raw_text="Нужен бот на Python Telethon для парсинга каналов",
            clean_text="Нужен бот на Python Telethon для парсинга каналов",
            score=85,
            status="APPROVED",
            market_niche="Разработка ботов",
            proposed_pitch="Здравствуйте! Готов разработать парсер на Telethon.",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Проверяем, что заказ изначально в «Отобраны» (qualified)
        res_qual = await client.get("/api/orders?stage=qualified")
        assert res_qual.status_code == 200
        qual_orders = res_qual.json()
        assert any(o["id"] == order_id for o in qual_orders), "Заказ должен быть в Отобраны"

        # Проверяем счетчик
        res_stats_before = await client.get("/api/orders/pipeline-stats")
        stats_before = res_stats_before.json()
        assert stats_before["qualified"] >= 1

        # 2. Перемещаем заказ в «Откликнулись» (sent) с передачей текста питча
        res_move = await client.post(
            f"/api/orders/{order_id}/stage",
            json={
                "target_stage": "sent",
                "pitch": "Отправленный отклик: готов сделать парсер."
            }
        )
        assert res_move.status_code == 200
        move_data = res_move.json()
        assert move_data["success"] is True
        assert move_data["order"]["status"] == "SENT"
        assert move_data["order"]["lead_status"] == "CONTACTED"
        assert move_data["order"]["sent_pitch"] == "Отправленный отклик: готов сделать парсер."
        assert move_data["order"]["sent_at"] is not None

        # 3. Проверяем, что заказ УШЕЛ из вкладки «Отобраны»
        res_qual_after = await client.get("/api/orders?stage=qualified")
        qual_orders_after = res_qual_after.json()
        assert not any(o["id"] == order_id for o in qual_orders_after), "Заказ должен покинуть вкладку Отобраны"

        # 4. Проверяем, что заказ ПОЯВИЛСЯ во вкладке «Откликнулись» (sent)
        res_sent = await client.get("/api/orders?stage=sent")
        assert res_sent.status_code == 200
        sent_orders = res_sent.json()
        assert any(o["id"] == order_id for o in sent_orders), "Заказ должен появиться во вкладке Откликнулись"

        # 5. Проверяем актуальность счетчиков
        res_stats_after = await client.get("/api/orders/pipeline-stats")
        stats_after = res_stats_after.json()
        assert stats_after["sent"] >= 1


@pytest.mark.asyncio
async def test_all_author_posts_move_to_sent_when_one_is_contacted():
    """
    Проверка: если у одного и того же заказчика есть несколько постов в «Отобраны»,
    при отправке отклика по одному посту ВСЕ посты этого заказчика должны переместиться в «Откликнулись».
    """
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        # Два поста от одного заказчика
        order1 = Order(
            source_channel="@test_chan_1",
            author_username="test_repeat_client",
            lead_contact="@test_repeat_client",
            raw_text="Пост 1: Ищу разработчика сайтов на Python FastAPI",
            clean_text="Пост 1: Ищу разработчика сайтов на Python FastAPI",
            score=90,
            status="APPROVED",
            market_niche="Разработка сайтов & Web-дизайн",
            proposed_pitch="Питч 1",
            detected_at=now
        )
        order2 = Order(
            source_channel="@test_chan_2",
            author_username="test_repeat_client",
            lead_contact="@test_repeat_client",
            raw_text="Пост 2: Ищу специалиста по ботам Telegram срочно",
            clean_text="Пост 2: Ищу специалиста по ботам Telegram срочно",
            score=88,
            status="APPROVED",
            market_niche="Разработка ботов",
            proposed_pitch="Питч 2",
            detected_at=now
        )
        session.add_all([order1, order2])
        await session.commit()
        id1 = order1.id
        id2 = order2.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Перемещаем первый пост в sent
        res = await client.post(
            f"/api/orders/{id1}/stage",
            json={"target_stage": "sent", "pitch": "Отклик отправлен заказчику"}
        )
        assert res.status_code == 200

        # Проверяем оба заказа в базе
        async with get_db_session() as session:
            stmt = select(Order).where(Order.id.in_([id1, id2]))
            orders_in_db = (await session.execute(stmt)).scalars().all()
            for o in orders_in_db:
                assert o.status == "SENT", f"Заказ #{o.id} должен быть в статусе SENT"
                assert o.lead_status == "CONTACTED", f"Заказ #{o.id} должен иметь lead_status=CONTACTED"
                assert o.sent_at is not None

        # Проверяем, что во вкладке «Отобраны» нет ни одного поста этого автора
        res_qual = await client.get("/api/orders?stage=qualified")
        qual_ids = [o["id"] for o in res_qual.json()]
        assert id1 not in qual_ids
        assert id2 not in qual_ids

        # Проверяем, что в «Откликнулись» присутствуют оба
        res_sent = await client.get("/api/orders?stage=sent")
        sent_ids = [o["id"] for o in res_sent.json()]
        assert id1 in sent_ids or id2 in sent_ids


@pytest.mark.asyncio
async def test_legacy_approved_with_pitch_shown_in_sent_not_qualified():
    """
    Проверка: если заказ имеет заполненный sent_pitch или дату отправки,
    но его статус остался APPROVED (например из-за ошибки аутрича или ручного сохранения),
    он гарантированно исключается из вкладки «Отобраны» и отображается во вкладке «Откликнулись».
    """
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        order = Order(
            source_channel="@test_legacy_chan",
            author_username="test_legacy_author",
            lead_contact="@test_legacy_author",
            raw_text="Разработка Telegram-бота под ключ",
            clean_text="Разработка Telegram-бота под ключ",
            score=80,
            status="APPROVED",  # Статус остался APPROVED
            sent_pitch="Здравствуйте! Уже написал вам в ЛС предложение.",  # Но питч отправлен!
            market_niche="Разработка ботов",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # В «Отобраны» не должно быть
        res_qual = await client.get("/api/orders?stage=qualified")
        qual_ids = [o["id"] for o in res_qual.json()]
        assert order_id not in qual_ids, "Пост с отправленным питчем не должен быть в Отобраны"

        # В «Откликнулись» должен быть
        res_sent = await client.get("/api/orders?stage=sent")
        sent_ids = [o["id"] for o in res_sent.json()]
        assert order_id in sent_ids, "Пост с отправленным питчем обязан отображаться в Откликнулись"


@pytest.mark.asyncio
async def test_db_init_migrates_approved_with_pitch_to_sent():
    """
    Проверка миграции init_db: существующие в базе посты с sent_pitch и статусом APPROVED
    автоматически обновляются до status=SENT и lead_status=CONTACTED.
    """
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        order = Order(
            source_channel="@test_migr_chan",
            author_username="test_migration_user",
            lead_contact="@test_migration_user",
            raw_text="Тестовый заказ для проверки миграции базы",
            clean_text="Тестовый заказ для проверки миграции базы",
            score=75,
            status="APPROVED",
            sent_pitch="Текст отклика сохраненного ранее",
            market_niche="Разработка ботов",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    # Запускаем init_db() для выполнения миграции
    await init_db()

    async with get_db_session() as session:
        stmt = select(Order).where(Order.id == order_id)
        updated_order = (await session.execute(stmt)).scalars().first()
        assert updated_order.status == "SENT", "Миграция должна перевести статус в SENT"
        assert updated_order.lead_status == "CONTACTED", "Миграция должна выставить lead_status=CONTACTED"
        assert updated_order.sent_at is not None, "Миграция должна зафиксировать sent_at"


@pytest.mark.asyncio
async def test_approve_order_endpoint_syncs_all_author_posts_to_sent(monkeypatch):
    """
    Проверка отправки отклика через POST /api/orders/{id}/approve:
    после успешной отправки заказ переходит в SENT/CONTACTED,
    а другие посты того же автора также автоматически перемещаются в Откликнулись (SENT).
    """
    from unittest.mock import AsyncMock
    from services.outreach_pool import outreach_manager

    # Мокаем реальный вызов Telegram send_pitch, возвращая успех
    mock_send = AsyncMock(return_value=(True, "Успешно отправлено через @test_acc", 1, "test_outreach_acc"))
    monkeypatch.setattr(outreach_manager, "send_pitch", mock_send)

    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        order1 = Order(
            source_channel="@test_chan_appr",
            author_username="test_approved_client",
            lead_contact="@test_approved_client",
            raw_text="Заказ 1: Разработка бота",
            clean_text="Заказ 1: Разработка бота",
            score=82,
            status="APPROVED",
            market_niche="Разработка ботов",
            proposed_pitch="Привет! Сделаю бота.",
            detected_at=now
        )
        order2 = Order(
            source_channel="@test_chan_appr_2",
            author_username="test_approved_client",
            lead_contact="@test_approved_client",
            raw_text="Заказ 2: Доработка сайта",
            clean_text="Заказ 2: Доработка сайта",
            score=79,
            status="APPROVED",
            market_niche="Разработка ботов",
            proposed_pitch="Привет! Доработаю сайт.",
            detected_at=now
        )
        session.add_all([order1, order2])
        await session.commit()
        id1 = order1.id
        id2 = order2.id

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            f"/api/orders/{id1}/approve",
            json={"pitch": "Персональный отклик для заказчика"}
        )
        assert res.status_code == 200
        data = res.json()
        assert data["success"] is True
        assert data["order"]["status"] == "SENT"
        assert data["order"]["lead_status"] == "CONTACTED"

        # Проверяем базу: оба заказа теперь должны быть SENT и CONTACTED
        async with get_db_session() as session:
            stmt = select(Order).where(Order.id.in_([id1, id2]))
            db_orders = (await session.execute(stmt)).scalars().all()
            for o in db_orders:
                assert o.status == "SENT", f"Заказ #{o.id} должен быть в статусе SENT"
                assert o.lead_status == "CONTACTED", f"Заказ #{o.id} должен быть CONTACTED"

        # Во вкладке «Отобраны» не должно быть ни одного из них
        res_qual = await client.get("/api/orders?stage=qualified")
        qual_ids = [o["id"] for o in res_qual.json()]
        assert id1 not in qual_ids
        assert id2 not in qual_ids

        # Во вкладке «Откликнулись» должны быть
        res_sent = await client.get("/api/orders?stage=sent")
        sent_ids = [o["id"] for o in res_sent.json()]
        assert id1 in sent_ids or id2 in sent_ids

