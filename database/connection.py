import os
from contextlib import asynccontextmanager
from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import declarative_base
from config import settings

Base = declarative_base()

engine = create_async_engine(
    settings.database_url,
    echo=False,
    connect_args={"check_same_thread": False} if "sqlite" in settings.database_url else {}
)

async_session = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False
)


async def init_db():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

        def migrate_columns(sync_conn):
            from sqlalchemy import inspect, text
            inspector = inspect(sync_conn)
            if 'telegram_accounts' in inspector.get_table_names():
                columns = [col['name'] for col in inspector.get_columns('telegram_accounts')]
                if 'api_id' not in columns:
                    sync_conn.execute(text("ALTER TABLE telegram_accounts ADD COLUMN api_id INTEGER"))
                if 'api_hash' not in columns:
                    sync_conn.execute(text("ALTER TABLE telegram_accounts ADD COLUMN api_hash VARCHAR(64)"))

            if 'account_dialogs' in inspector.get_table_names():
                d_columns = [col['name'] for col in inspector.get_columns('account_dialogs')]
                if 'last_read_message_id' not in d_columns:
                    sync_conn.execute(text("ALTER TABLE account_dialogs ADD COLUMN last_read_message_id BIGINT DEFAULT 0"))
                if 'last_harvested_at' not in d_columns:
                    sync_conn.execute(text("ALTER TABLE account_dialogs ADD COLUMN last_harvested_at DATETIME"))
                if 'description' not in d_columns:
                    sync_conn.execute(text("ALTER TABLE account_dialogs ADD COLUMN description TEXT"))
                if 'photo_path' not in d_columns:
                    sync_conn.execute(text("ALTER TABLE account_dialogs ADD COLUMN photo_path VARCHAR(500)"))

            if 'orders' in inspector.get_table_names():
                o_columns = [col['name'] for col in inspector.get_columns('orders')]
                if 'outreach_error' not in o_columns:
                    sync_conn.execute(text("ALTER TABLE orders ADD COLUMN outreach_error VARCHAR(500)"))

                # 1. Очистка накопившихся дубликатов с сохранением приоритетных записей (SENT / REPLIED или max id)
                sync_conn.execute(text("""
                    DELETE FROM orders
                    WHERE id NOT IN (
                        SELECT id FROM (
                            SELECT id,
                                   ROW_NUMBER() OVER (
                                       PARTITION BY content_hash
                                       ORDER BY 
                                           CASE WHEN status IN ('SENT', 'REPLIED') OR client_replied = 1 THEN 1 ELSE 2 END ASC,
                                           id DESC
                                   ) as rn
                            FROM orders
                            WHERE content_hash IS NOT NULL AND content_hash != ''
                        )
                        WHERE rn = 1
                    )
                    AND content_hash IS NOT NULL AND content_hash != ''
                """))

                # 2. Создание уникального индекса по content_hash для защиты от дублей на уровне БД
                sync_conn.execute(text("""
                    CREATE UNIQUE INDEX IF NOT EXISTS uq_orders_content_hash 
                    ON orders (content_hash) 
                    WHERE content_hash IS NOT NULL AND content_hash != ''
                """))

                # 3. Индекс для мгновенной проверки пары канал + id сообщения
                sync_conn.execute(text("""
                    CREATE INDEX IF NOT EXISTS ix_orders_source_channel_msg 
                    ON orders (source_channel, source_message_id)
                """))

                # 4. Очищаем ложный sent_pitch у заказов, где отправка не состоялась (sent_at IS NULL)
                sync_conn.execute(text("""
                    UPDATE orders
                    SET sent_pitch = NULL
                    WHERE sent_at IS NULL
                      AND status != 'SENT'
                      AND sent_pitch IS NOT NULL
                """))

                # 5. Сброс суточных счетчиков отправки за прошлые дни при старте сервиса (по МСК = UTC+3)
                from datetime import datetime, timezone, timedelta
                now_utc = datetime.now(timezone.utc)
                now_msk = now_utc + timedelta(hours=3)
                today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
                today_start_utc = (today_start_msk - timedelta(hours=3)).replace(tzinfo=None)
                sync_conn.execute(text("""
                    UPDATE telegram_accounts
                    SET messages_sent_today = 0
                    WHERE messages_sent_today > 0
                      AND (last_sent_at IS NULL OR last_sent_at < :today_start_utc)
                """), {"today_start_utc": today_start_utc.strftime("%Y-%m-%d %H:%M:%S")})

                # 6. Автоматически включаем сбор (is_monitored = 1) для всех живых каналов и групп HARVESTER/SCOUT
                if 'account_dialogs' in inspector.get_table_names() and 'telegram_accounts' in inspector.get_table_names():
                    sync_conn.execute(text("""
                        UPDATE account_dialogs
                        SET is_monitored = 1
                        WHERE dialog_type IN ('CHANNEL', 'GROUP', 'SUPERGROUP')
                          AND is_monitored = 0
                          AND account_id IN (
                              SELECT id FROM telegram_accounts WHERE role IN ('HARVESTER', 'SCOUT')
                          )
                          AND (description IS NULL OR (description NOT LIKE 'Отписан%' AND description NOT LIKE 'Заблокирован%'))
                          AND (
                              username IS NULL
                              OR LOWER(LTRIM(username, '@')) NOT IN (
                                  SELECT LOWER(LTRIM(channel_name, '@'))
                                  FROM channel_stats
                                  WHERE is_blacklisted = 1
                              )
                          )
                    """))
        await conn.run_sync(migrate_columns)


@asynccontextmanager
async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    async with async_session() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
