import asyncio
import os
import sys
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.users import GetFullUserRequest
from sqlalchemy import select, delete

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from database.connection import init_db, get_db_session
from database.models import (
    TelegramAccount,
    AccountDialog,
    Order,
    ChannelStat,
    DiscoveredChannel,
    decrypt_session
)
from config import settings


async def main():
    print("==================================================")
    print("   ОЧИСТКА ФЕЙКОВЫХ ДАННЫХ И ОБОГАЩЕНИЕ ДИАЛОГОВ   ")
    print("==================================================")

    await init_db()

    target_acc_id = None

    async with get_db_session() as session:
        # 1. Находим реальный аккаунт пользователя (тот, у которого сессия реальная и не mock)
        accs = (await session.execute(select(TelegramAccount))).scalars().all()
        real_acc = None
        for a in accs:
            try:
                dec = decrypt_session(a.encrypted_session)
                if dec and "mock" not in dec and "dummy" not in dec and not a.phone.startswith("+7999111") and not a.phone.startswith("+7999000"):
                    real_acc = a
                    break
            except Exception:
                continue

        if not real_acc:
            print("❌ Реальный аккаунт не найден!")
            return

        target_acc_id = real_acc.id
        print(f"✅ Найден реальный аккаунт пользователя: ID={real_acc.id}, телефон={real_acc.phone}, username=@{real_acc.username}")

        # 2. Удаляем все фейковые аккаунты
        del_acc = await session.execute(
            delete(TelegramAccount).where(TelegramAccount.id != target_acc_id)
        )
        print(f"🗑 Удалено фейковых аккаунтов: {del_acc.rowcount}")

        # 3. Удаляем фейковые диалоги
        del_dialogs = await session.execute(
            delete(AccountDialog).where(AccountDialog.account_id != target_acc_id)
        )
        print(f"🗑 Удалено фейковых диалогов: {del_dialogs.rowcount}")

        # 4. Очищаем тестовые заказы
        del_orders = await session.execute(delete(Order))
        print(f"🗑 Удалено тестовых заказов: {del_orders.rowcount}")

        # 5. Очищаем тестовые статистики и обнаруженные каналы
        del_stats = await session.execute(delete(ChannelStat))
        del_disc = await session.execute(delete(DiscoveredChannel))
        print(f"🗑 Очищены тестовые ChannelStat ({del_stats.rowcount}) и DiscoveredChannel ({del_disc.rowcount})")

        await session.commit()

    # 6. Обогащаем диалоги реального аккаунта: скачиваем аватарки и получаем описания
    print(f"\n--- Обогащение диалогов для аккаунта ID={target_acc_id} через Telethon ---")
    os.makedirs("web/static/avatars", exist_ok=True)

    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(TelegramAccount.id == target_acc_id)
        account = (await session.execute(stmt)).scalars().first()
        raw_session = decrypt_session(account.encrypted_session)
        api_id = account.api_id or settings.telegram_api_id
        api_hash = account.api_hash or settings.telegram_api_hash

        client = TelegramClient(StringSession(raw_session), api_id, api_hash)
        await client.connect()

        try:
            # Получаем все диалоги из БД
            stmt_d = select(AccountDialog).where(AccountDialog.account_id == target_acc_id)
            db_dialogs = (await session.execute(stmt_d)).scalars().all()
            print(f"Всего диалогов в БД для обогащения: {len(db_dialogs)}")

            # Получаем диалоги из Telethon для доступа к entities
            tg_dialogs = await client.get_dialogs(limit=150)
            entity_map = {d.id: d for d in tg_dialogs}

            updated_count = 0
            for i, d in enumerate(db_dialogs, start=1):
                tg_d = entity_map.get(d.peer_id)
                if not tg_d:
                    continue

                abs_id = abs(d.peer_id)
                avatar_file = f"web/static/avatars/{abs_id}.jpg"
                avatar_url = f"/static/avatars/{abs_id}.jpg"

                # 1. Скачивание аватарки
                if not os.path.exists(avatar_file):
                    try:
                        downloaded = await client.download_profile_photo(tg_d.entity, file=avatar_file)
                        if downloaded:
                            d.photo_path = avatar_url
                    except Exception as e:
                        pass
                else:
                    d.photo_path = avatar_url

                # 2. Получение описания канала/чата/бота
                if not d.description:
                    desc = None
                    try:
                        if tg_d.is_channel:
                            full = await client(GetFullChannelRequest(channel=tg_d.entity))
                            desc = full.full_chat.about
                        elif getattr(tg_d.entity, "bot", False) or not tg_d.is_group:
                            full = await client(GetFullUserRequest(id=tg_d.entity))
                            desc = full.full_user.about
                    except Exception:
                        pass

                    if desc:
                        d.description = desc.strip()
                    elif tg_d.message and tg_d.message.text:
                        # Если отдельного описания нет, в качестве превью используем последнее сообщение
                        d.description = tg_d.message.text[:120].strip()

                updated_count += 1
                if i % 10 == 0:
                    print(f"Обработано {i}/{len(db_dialogs)} диалогов...")
                    await session.commit()
                    await asyncio.sleep(0.1)

            await session.commit()
            print(f"🎉 Успешно обогащено диалогов: {updated_count}")

        finally:
            await client.disconnect()

    print("\n✅ Очистка и обогащение полностью завершены!")


if __name__ == "__main__":
    asyncio.run(main())
