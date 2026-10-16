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
