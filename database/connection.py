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

                # 4. Перенос заказов, кому уже написали (есть sent_pitch / sent_at / lead_status=CONTACTED), в Откликнулись (SENT)
                sync_conn.execute(text("""
                    UPDATE orders
                    SET status = 'SENT',
                        lead_status = 'CONTACTED',
                        sent_at = COALESCE(sent_at, decision_at, detected_at, CURRENT_TIMESTAMP)
                    WHERE (
                        (sent_pitch IS NOT NULL AND TRIM(sent_pitch) != '')
                        OR sent_at IS NOT NULL
                        OR lead_status = 'CONTACTED'
                    )
                    AND status IN ('APPROVED', 'QUALIFIED', 'PENDING_APPROVAL', 'NEW')
                    AND (client_replied IS NULL OR client_replied = 0)
                """))

                # 5. Синхронизация всех других постов тех заказчиков, кому уже написали (status='SENT')
                sync_conn.execute(text("""
                    UPDATE orders
                    SET status = 'SENT',
                        lead_status = 'CONTACTED',
                        sent_at = COALESCE(sent_at, decision_at, CURRENT_TIMESTAMP)
                    WHERE author_username IN (
                        SELECT DISTINCT author_username FROM orders 
                        WHERE status = 'SENT' AND author_username IS NOT NULL AND author_username != ''
                    )
                    AND status IN ('APPROVED', 'QUALIFIED', 'PENDING_APPROVAL')
                    AND (client_replied IS NULL OR client_replied = 0)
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
