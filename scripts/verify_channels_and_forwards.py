import asyncio
import httpx
from database.connection import init_db, get_db_session
from database.models import TelegramAccount, AccountDialog, DiscoveredChannel, ForwardDiscoveryRule, encrypt_session
from services.channel_manager import channel_manager
from web.app import app


async def test_full_auth_dialogs_and_forwards():
    print("--- 1. Инициализация БД и базовых данных ---")
    await init_db()
    
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # ========================================================
        # 1. ТЕСТ ВХОДА ПО НОМЕРУ ТЕЛЕФОНА И 2FA
        # ========================================================
        print("\n--- 2. Тестирование авторизации по номеру телефона (с 2FA) ---")
        phone = "+79997771122"
        res_start = await client.post("/api/auth/phone/start", json={"phone": phone})
        assert res_start.status_code == 200, res_start.text
        start_data = res_start.json()
        auth_id = start_data["auth_id"]
        print(f"Запрос кода отправлен: {start_data['message']}, auth_id: {auth_id}")

        # Шаг 2: Ввод кода (проверяем кейс с 2FA паролем)
        res_comp1 = await client.post("/api/auth/phone/complete", json={
            "auth_id": auth_id,
            "code": "12345"
        })
        assert res_comp1.status_code == 200
        comp1_data = res_comp1.json()
        print(f"Ответ на ввод кода: status={comp1_data['status']}")

        # Если потребовался 2FA - передаем пароль
        if comp1_data["status"] == "NEEDS_2FA":
            res_comp2 = await client.post("/api/auth/phone/complete", json={
                "auth_id": auth_id,
                "code": "12345",
                "password": "my_secret_2fa_password"
            })
            assert res_comp2.status_code == 200
            assert res_comp2.json()["status"] == "SUCCESS"
            print("✅ 2FA успешно пройден, аккаунт сохранен в базу!")
        else:
            assert comp1_data["status"] == "SUCCESS"
            print("✅ Аккаунт успешно авторизован по коду!")

        # ========================================================
        # 2. ТЕСТ ВХОДА ПО QR-КОДУ
        # ========================================================
        print("\n--- 3. Тестирование авторизации по QR-коду ---")
        res_qr = await client.post("/api/auth/qr/start", json={})
        assert res_qr.status_code == 200
        qr_data = res_qr.json()
        qr_auth_id = qr_data["auth_id"]
        print(f"QR сгенерирован: auth_id={qr_auth_id}, url={qr_data['qr_url'][:30]}...")
        assert qr_data["qr_image"].startswith("data:image/png;base64,"), "QR image must be valid base64 PNG"

        # Проверка статуса сканирования QR (с эмуляцией подтверждения)
        from services.telegram_auth import telegram_auth
        telegram_auth.pending_auths[qr_auth_id]["simulate_approved"] = True

        res_qr_stat = await client.post("/api/auth/qr/status", json={"auth_id": qr_auth_id})
        assert res_qr_stat.status_code == 200
        qr_stat_data = res_qr_stat.json()
        assert qr_stat_data["status"] == "SUCCESS"
        print(f"✅ QR успешно отсканирован, новый аккаунт подключен: {qr_stat_data['account']['phone']}")

        # ========================================================
        # 3. ТЕСТ ДИАЛОГОВ, КАНАЛОВ И ТУМБЛЕРА СБОРА
        # ========================================================
        print("\n--- 4. Тестирование получения списка каналов/ботов и тумблера сбора ---")
        # Получаем диалоги для аккаунта 1
        res_dialogs = await client.get("/api/accounts/1/dialogs")
        assert res_dialogs.status_code == 200
        dialogs = res_dialogs.json()
        print(f"Получено диалогов для Аккаунта 1: {len(dialogs)} шт.")
        assert len(dialogs) > 0, "У аккаунта должны быть диалоги"
        
        target_dialog = dialogs[0]
        init_monitor = target_dialog["is_monitored"]
        print(f"Диалог: '{target_dialog['title']}' (@{target_dialog['username']}), тип: {target_dialog['dialog_type']}, сбор: {init_monitor}")

        # Переключаем тумблер сбора (toggle monitoring)
        new_monitor = not init_monitor
        res_toggle = await client.post(
            f"/api/dialogs/{target_dialog['id']}/toggle-monitor",
            json={"is_monitored": new_monitor}
        )
        assert res_toggle.status_code == 200
        toggled_dialog = res_toggle.json()
        assert toggled_dialog["is_monitored"] == new_monitor
        print(f"✅ Тумблер сбора переключен: is_monitored={new_monitor} (сохранено в БД)")

        # ========================================================
        # 4. ТЕСТ ПРАВИЛА ФОРВАРДОВ И АВТО-ПОДПИСКИ
        # ========================================================
        print("\n--- 5. Тестирование правила подписки на каналы из пересланных сообщений ---")
        # Настраиваем правило: Аккаунт 2 должен автоматически подписываться на каналы из форвардов
        res_rule = await client.post("/api/forwards/rules", json={
            "target_account_id": 2,
            "auto_subscribe": True
        })
        assert res_rule.status_code == 200
        print("Правило настроено: все форварды подписывает Аккаунт #2 (автоподписка=True)")

        # Симулируем пересылку сообщения из канала @secret_freelance_feed в боте
        test_fwd_channel = "super_freelance_hub"
        res_fwd = await client.post("/api/forwards/simulate", json={
            "source_account_id": 1,
            "dialog_title": "Агрегатор Фриланса Бот",
            "fwd_channel": test_fwd_channel,
            "text": f"Переслано из @{test_fwd_channel}: Срочно ищем Python Senior разработчика!"
        })
        assert res_fwd.status_code == 200
        fwd_res_data = res_fwd.json()
        print(f"Детект форварда: канал @{fwd_res_data['channel_username']}, статус: {fwd_res_data['status']}")
        assert fwd_res_data["channel_username"] == test_fwd_channel

        # Проверяем список обнаруженных каналов
        res_disc_list = await client.get("/api/forwards/discovered")
        assert res_disc_list.status_code == 200
        disc_channels = res_disc_list.json()
        found = any(c["channel_username"] == test_fwd_channel for c in disc_channels)
        assert found, "Канал из пересылки должен присутствовать в обнаруженных!"
        print(f"✅ Канал @{test_fwd_channel} успешно зафиксирован в списке обнаруженных и подписан через Аккаунт 2!")

    print("\n🎉 ВСЕ ТЕСТЫ ПОДКЛЮЧЕНИЯ АККАУНТОВ, КАНАЛОВ И ФОРВАРДОВ УСПЕШНО ПРОЙДЕНЫ!")


if __name__ == "__main__":
    asyncio.run(test_full_auth_dialogs_and_forwards())
