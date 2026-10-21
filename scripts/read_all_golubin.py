import asyncio
import re
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
from sqlalchemy import select, update
from telethon import TelegramClient
from telethon.sessions import StringSession

from config import settings
from database.connection import get_db_session
from database.models import (
    TelegramAccount, AccountDialog, Order, DiscoveredChannel, decrypt_session
)
from services.golubin_parser import golubin_parser
from services.scoring import evaluate_order
from services.telegram_auth import CLIENT_DEVICE_PARAMS


async def read_and_process_all_golubin_messages():
    """
    Полное считывание ВСЕХ сообщений из ботов/каналов Голубина (Группа А):
    1. Подключается через активную сессию Remont_toua (ID: 2).
    2. Вычитывает абсолютно всю историю сообщений без ограничений (limit=None).
    3. Отправляет Telegram Read Acknowledge (помечает прочитанными в Telegram).
    4. Обновляет unread_count=0 в базе данных.
    5. Извлекает первоисточники (каналы-доноры) и сохраняет в discovered_channels.
    6. Сохраняет заказы в orders со скорингом.
    """
    print("=" * 60)
    print("🚀 СТАРТ ПОЛНОГО ЧТЕНИЯ СООБЩЕНИЙ ГОЛУБИНА (ГРУППА А)")
    print("=" * 60)

    async with get_db_session() as session:
        acc_stmt = select(TelegramAccount).where(TelegramAccount.id == 2)
        res_acc = await session.execute(acc_stmt)
        account = res_acc.scalars().first()
        if not account:
            print("❌ Ошибка: Аккаунт Remont_toua (ID: 2) не найден!")
            return

        raw_session = decrypt_session(account.encrypted_session)
        if not raw_session:
            print("❌ Ошибка: Сессия Remont_toua пуста!")
            return

        # Находим все диалоги Голубина (включая golubin_bot)
        pattern = re.compile(r'(\|\s*golubin|golubin)', re.IGNORECASE)
        stmt_d = select(AccountDialog).where(AccountDialog.account_id == 2)
        all_dialogs = (await session.execute(stmt_d)).scalars().all()

        golubin_dialogs = [
            d for d in all_dialogs
            if pattern.search(d.title) or (d.username and 'golubin' in d.username.lower())
        ]

        print(f"📋 Найдено диалогов Голубина: {len(golubin_dialogs)}")
        for d in golubin_dialogs:
            print(f"  - [{d.id}] {d.title} (@{d.username}, peer={d.peer_id}), unread={d.unread_count}")

    chosen_api_id = account.api_id or settings.telegram_api_id
    chosen_api_hash = account.api_hash or settings.telegram_api_hash
    client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)

    await client.connect()
    print("✅ Успешное подключение Telethon к аккаунту Remont_toua")

    total_read_all = 0
    total_orders_saved = 0
    total_new_donors = 0
    report_by_bot = []

    try:
        for d in golubin_dialogs:
            peer = d.username or d.peer_id
            print(f"\n📥 Обработка: {d.title} (@{d.username})...")

            # Считываем ВСЕ сообщения диалога до самого начала
            messages = []
            async for msg in client.iter_messages(peer):
                if msg and msg.text:
                    messages.append(msg)

            dialog_total = len(messages)
            total_read_all += dialog_total
            print(f"   Считано сообщений: {dialog_total}")

            # 1. Помечаем прочитанными в Telegram
            if messages:
                max_msg_id = max(m.id for m in messages)
                try:
                    await client.send_read_acknowledge(peer, max_id=max_msg_id)
                    print(f"   ✅ Отметка в Telegram: прочитано до msg_id={max_msg_id}")
                except Exception as e:
                    print(f"   ⚠️ Ошибка send_read_acknowledge: {e}")
            else:
                max_msg_id = 0

            # 2. Обновляем диалог в базе данных
            async with get_db_session() as session:
                stmt_u = select(AccountDialog).where(AccountDialog.id == d.id)
                db_d = (await session.execute(stmt_u)).scalars().first()
                if db_d:
                    db_d.unread_count = 0
                    if max_msg_id:
                        db_d.last_read_message_id = max_msg_id
                    db_d.updated_at = datetime.now(timezone.utc)
                    await session.commit()

            # 3. Извлекаем каналы-доноры и заказы
            bot_orders_saved = 0
            bot_donors_found = 0

            for msg in messages:
                meta = golubin_parser.extract_forward_and_author(msg.text, msg_obj=msg)
                d_title = meta["donor_title"]
                d_username = meta["donor_username"]
                d_url = meta["donor_url"]
                author = meta["author_username"]

                # Сохраняем канал-донор в discovered_channels
                if d_username or meta["invite_link"] or d_title:
                    async with get_db_session() as session:
                        stmt_c = select(DiscoveredChannel)
                        if d_username:
                            stmt_c = stmt_c.where(DiscoveredChannel.channel_username == d_username)
                        elif meta["invite_link"]:
                            stmt_c = stmt_c.where(DiscoveredChannel.invite_link == meta["invite_link"])
                        else:
                            stmt_c = stmt_c.where(DiscoveredChannel.channel_title == d_title)

                        existing_c = (await session.execute(stmt_c)).scalars().first()
                        if not existing_c:
                            new_c = DiscoveredChannel(
                                channel_title=d_title or (f"@{d_username}" if d_username else "Канал-донор"),
                                channel_username=d_username,
                                channel_peer_id=meta["donor_peer_id"],
                                invite_link=meta["invite_link"],
                                found_in_account_id=2,
                                found_in_dialog_title=d.title,
                                assigned_subscriber_account_id=1,  # Genadich24037
                                status="DISCOVERED"
                            )
                            session.add(new_c)
                            await session.commit()
                            total_new_donors += 1
                            bot_donors_found += 1

                # Сохраняем заказ в orders
                async with get_db_session() as session:
                    source_tag = f"@{d_username}" if d_username else (d_title or f"@{d.username}")
                    dup_stmt = select(Order).where(
                        Order.source_channel == source_tag,
                        Order.source_message_id == msg.id
                    )
                    existing_order = (await session.execute(dup_stmt)).scalars().first()

                    if not existing_order:
                        clean = meta["clean_text"] or msg.text
                        eval_res = evaluate_order(clean, source_channel=source_tag)
                        new_order = Order(
                            source_channel=source_tag,
                            source_message_id=msg.id,
                            author_username=author,
                            raw_text=msg.text,
                            clean_text=clean,
                            budget_raw=eval_res["budget_raw"],
                            budget_rub=eval_res["budget_rub"],
                            score=eval_res["score"],
                            score_reason=eval_res["score_reason"],
                            status=eval_res["status"],
                            proposed_pitch=eval_res["proposed_pitch"],
                            assigned_account_id=1,  # Genadich24037
                            lead_status="NEW",
                            lead_contact=f"@{author}" if author else None,
                            donor_channel_title=d_title,
                            donor_channel_username=d_username,
                            donor_post_url=d_url,
                            detected_at=msg.date.replace(tzinfo=timezone.utc) if msg.date else datetime.now(timezone.utc)
                        )
                        session.add(new_order)
                        await session.commit()
                        total_orders_saved += 1
                        bot_orders_saved += 1

            report_by_bot.append({
                "bot": d.title,
                "username": f"@{d.username}",
                "total_messages": dialog_total,
                "new_orders": bot_orders_saved,
                "new_donors": bot_donors_found
            })
            print(f"   -> Сохранено новых заказов: {bot_orders_saved}, новых каналов-доноров: {bot_donors_found}")

    finally:
        await client.disconnect()
        print("\n🔒 Telethon отключен")

    print("\n" + "=" * 60)
    print("📊 ИТОГОВЫЙ ОТЧЕТ ПОЛНОГО ПАРСИНГА GOLUBIN (ГРУППА А):")
    print(f"Всего прочитано сообщений: {total_read_all}")
    print(f"Новых заказов сохранено: {total_orders_saved}")
    print(f"Новых каналов-доноров обнаружено: {total_new_donors}")
    for item in report_by_bot:
        print(f"  • {item['bot']} ({item['username']}): {item['total_messages']} соо | +{item['new_orders']} заказов | +{item['new_donors']} доноров")
    print("=" * 60)

    return {
        "success": True,
        "total_read_all": total_read_all,
        "total_orders_saved": total_orders_saved,
        "total_new_donors": total_new_donors,
        "reports": report_by_bot
    }


if __name__ == "__main__":
    asyncio.run(read_and_process_all_golubin_messages())
