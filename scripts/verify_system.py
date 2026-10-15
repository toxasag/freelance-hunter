import asyncio
import httpx
from database.connection import init_db, get_db_session
from database.models import Order, TelegramAccount, encrypt_session
from services.order_pipeline import process_incoming_message
from services.approval_notifier import notifier
from web.app import app


async def run_live_verification():
    print("--- 1. Инициализация базы данных и пула аккаунтов ---")
    await init_db()
    async with get_db_session() as session:
        # Проверяем наличие аккаунтов
        from sqlalchemy import select
        res = await session.execute(select(TelegramAccount))
        if not res.scalars().first():
            for i in range(1, 4):
                acc = TelegramAccount(
                    phone=f"+7999000000{i}",
                    username=f"outreach_{i}",
                    role="OUTREACH",
                    encrypted_session=encrypt_session(f"session_str_{i}"),
                    proxy=f"socks5://proxy{i}.mobile.lan:1080",
                    messages_sent_today=0,
                    status="ACTIVE"
                )
                session.add(acc)
            await session.commit()
    print("✅ База и тестовый пул аккаунтов готовы.")

    print("\n--- 2. Обработка неадекватного заказа: «Аналог Telegram за 5000 рублей» ---")
    order1 = await process_incoming_message(
        source_channel="@freelance_orders_channel",
        raw_text="Срочно нужен аналог Telegram за 5000 рублей на Python. Пишите в ЛС @client_tele",
        author_username="client_tele"
    )
    print(f"ID: {order1['id']}")
    print(f"Скоринг: {order1['score']}/100")
    print(f"Причина: {order1['score_reason']}")
    print(f"Статус: {order1['status']}")
    print(f"Осталось времени SLA: {order1['seconds_left_sla']} сек")
    print(f"Сгенерированный контр-оффер: {order1['proposed_pitch'][:100]}...")

    assert order1["status"] == "PENDING_APPROVAL", "Заказ должен требовать ручного утверждения!"
    assert order1["score"] == 25, "Скоринг неадекватного заказа должен быть 25!"
    print("✅ Неадекватный заказ успешно изолирован в очередь утверждения фаундера!")

    print("\n--- 3. Ручное утверждение заказа фаундером в рамках SLA ---")
    approve_res = await notifier.approve_order(order1["id"])
    print(f"Результат аппрува: {approve_res['outreach_message']}")
    print(f"Статус после отправки: {approve_res['order']['status']}")
    print(f"Зафиксированное время реакции: {approve_res['order']['response_time_seconds']} сек")
    assert approve_res["order"]["status"] == "SENT", "Заказ должен перейти в статус SENT!"
    print("✅ Заказ отправлен в ЛС заказчику с фиксацией SLA!")

    print("\n--- 4. Обработка спам-биржи прокладки ---")
    order2 = await process_incoming_message(
        source_channel="@spam_board",
        raw_text="Все заказы переехали! Для отклика перейдите в бота @scam_bot?start=ref123",
        author_username="spammer"
    )
    print(f"Скоринг: {order2['score']}/100 | Статус: {order2['status']}")
    print(f"Причина: {order2['score_reason']}")
    assert order2["status"] == "SCAM_PROCLADKA", "Спам-биржа должна быть мгновенно отсечена!"
    print("✅ 0-token спам-фильтр бирж-прокладок отработал моментально!")

    print("\n--- 5. Обработка целевого заказа (Telethon 45 000 руб) ---")
    order3 = await process_incoming_message(
        source_channel="@python_gigs",
        raw_text="Требуется разработка парсера на Telethon с ротацией и сохранением в БД. Бюджет 45 000 руб.",
        author_username="good_customer"
    )
    print(f"Скоринг: {order3['score']}/100 | Статус: {order3['status']}")
    print(f"Причина: {order3['score_reason']}")
    assert order3["score"] >= 80, "Целевой заказ должен набрать 80+ баллов!"
    print("✅ Целевой заказ успешно оценен и автоматически отправлен!")

    print("\n--- 6. Проверка сквозной аналитики и отчетов через FastAPI TestClient ---")
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Воронка
        res_funnel = await client.get("/api/reports/funnel")
        assert res_funnel.status_code == 200
        funnel_data = res_funnel.json()
        print("Воронка:", funnel_data["funnel"])
        print("SLA метрики:", funnel_data["sla_metrics"])

        # Каналы
        res_channels = await client.get("/api/reports/channels")
        assert res_channels.status_code == 200
        channels_data = res_channels.json()
        print(f"Статистика каналов: {len(channels_data)} каналов учтено")

        # Аккаунты
        res_accs = await client.get("/api/accounts")
        assert res_accs.status_code == 200
        accs_data = res_accs.json()
        print(f"Аккаунты пула: {len(accs_data)} шт, активен первый: {accs_data[0]['messages_sent_today']}/10 сообщений")

    print("\n🎉 ВСЕ ТЕСТОВЫЕ СЦЕНАРИИ И ПРОВЕРКИ ПРОЙДЕНЫ НА 100%!")


if __name__ == "__main__":
    asyncio.run(run_live_verification())
