import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from httpx import AsyncClient, ASGITransport
from database.connection import init_db, get_db_session
from database.models import TelegramAccount, AccountDialog, Order
from services.ai_service import ai_service, GeminiKeyPool
from services.channel_manager import channel_manager
from web.app import app


async def test_ai_service():
    print("\n--- 1. Тестирование AI Сервиса и 0-Token Fallback ---")
    
    # Проверка статуса
    status = ai_service.get_status()
    print("Статус AI:", status)
    assert "active_provider" in status
    assert "heuristic_fallback_ready" in status
    assert status["heuristic_fallback_ready"] is True
    print("✅ ai_service.get_status() успешен")

    # Тестирование пула ключей Gemini
    raw_keys = "key_one\nkey_two,key_three"
    pool = GeminiKeyPool(raw_keys)
    assert len(pool.keys) == 3
    k1 = pool.get_active_key()
    assert k1 == "key_one"
    pool.mark_key_exhausted("key_one", cooldown_seconds=60)
    k2 = pool.get_active_key()
    assert k2 == "key_two"
    print("✅ GeminiKeyPool ротация и кулдаун работают корректно")

    # Тест эвристического автономного режима
    res_heuristic = await ai_service.test_connection("heuristic")
    assert res_heuristic["success"] is True
    assert res_heuristic["latency_ms"] <= 1.0
    print(f"✅ Тест эвристики: {res_heuristic['message']} (Задержка: {res_heuristic['latency_ms']} мс)")

    # Тест analyze_and_pitch на жирном заказе (Python + Telegram бот)
    order_text = "Нужен опытный разработчик Python для создания сложного Telegram бота на Telethon и FastAPI. Бюджет 80 000 руб, срок 1 неделя."
    analyzed = await ai_service.analyze_and_pitch(order_text, source_channel="@python_jobs")
    print(f"Результат анализа заказа: скор={analyzed.get('score')}, статус={analyzed.get('status')}")
    assert analyzed["score"] >= 70
    assert analyzed["proposed_pitch"] is not None
    assert len(analyzed["proposed_pitch"]) > 20
    print("✅ analyze_and_pitch сформировал качественный скоринг и питч")

    # Тест отсечения спам-прокладок без расхода токенов ИИ
    spam_text = "Отличная вакансия! Переходите на kwork.ru/projects/12345 чтобы откликнуться."
    analyzed_spam = await ai_service.analyze_and_pitch(spam_text, source_channel="@feed")
    assert analyzed_spam["status"] == "SCAM_PROCLADKA"
    assert analyzed_spam.get("ai_used") is False
    print("✅ Спам-биржа мгновенно отсечена без расхода токенов ИИ (0 tokens)")


async def test_safe_harvest():
    print("\n--- 2. Тестирование Безопасного Сбора Сообщений (< 1ч + read acknowledge) ---")
    await init_db()

    # Запускаем harvest_account_messages для аккаунта 1
    res = await channel_manager.harvest_account_messages(account_id=1)
    print("Результат harvest_account_messages:", res)
    assert res["status"] == "ok"
    assert res["dialogs_checked"] > 0
    assert "total_harvested" in res
    print(f"✅ Безопасный сбор выполнен: диалогов {res['dialogs_checked']}, собрано {res['total_harvested']}")

    # Проверяем, что в БД обновились last_harvested_at и last_read_message_id
    from sqlalchemy import select
    async with get_db_session() as session:
        stmt = select(AccountDialog).where(AccountDialog.account_id == 1, AccountDialog.is_monitored == True)
        res_d = await session.execute(stmt)
        monitored_dialogs = res_d.scalars().all()
        for d in monitored_dialogs:
            assert d.last_harvested_at is not None
            print(f"   Диалог '{d.title}': last_read_id={d.last_read_message_id}, last_harvested_at={d.last_harvested_at}")
    print("✅ Метки последнего сбора и прочитанных сообщений успешно сохранены в БД")


async def test_api_endpoints():
    print("\n--- 3. Тестирование API Эндпоинтов через HTTP ---")
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # GET /api/settings/ai
        r = await client.get("/api/settings/ai")
        assert r.status_code == 200
        ai_stat = r.json()
        assert "gemini" in ai_stat
        assert "openai_compatible" in ai_stat
        print("✅ GET /api/settings/ai вернул статус:", ai_stat.get("active_provider"))

        # POST /api/settings/ai/test (heuristic)
        r = await client.post("/api/settings/ai/test", json={"provider": "heuristic"})
        assert r.status_code == 200
        assert r.json()["success"] is True
        print("✅ POST /api/settings/ai/test (heuristic) успешен")

        # POST /api/accounts/1/harvest
        r = await client.post("/api/accounts/1/harvest")
        assert r.status_code == 200
        harvest_res = r.json()
        assert harvest_res["status"] == "ok"
        print("✅ POST /api/accounts/1/harvest успешен:", harvest_res)

        # GET /api/accounts/1/dialogs
        r = await client.get("/api/accounts/1/dialogs")
        assert r.status_code == 200
        dialogs = r.json()
        assert len(dialogs) > 0
        assert "last_read_message_id" in dialogs[0]
        assert "last_harvested_at" in dialogs[0]
        print(f"✅ GET /api/accounts/1/dialogs вернул {len(dialogs)} диалогов с новыми полями аудита")


async def main():
    print("==================================================")
    print("   ЗАПУСК ПРОВЕРКИ AI-ПРОВАЙДЕРОВ И БЕЗОПАСНОГО СБОРА   ")
    print("==================================================")
    await test_ai_service()
    await test_safe_harvest()
    await test_api_endpoints()
    print("\n🎉 ВСЕ ПРОВЕРКИ УСПЕШНО ПРОЙДЕНЫ!")


if __name__ == "__main__":
    asyncio.run(main())
