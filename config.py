import os
from typing import Optional
from dotenv import load_dotenv
from pydantic_settings import BaseSettings, SettingsConfigDict
from cryptography.fernet import Fernet

load_dotenv(override=True)


class Settings(BaseSettings):
    # Порт приложения Freelance Hunter (дефолт 5601)
    port: int = int(os.getenv("PORT", os.getenv("VIBEFORGE_SESSION_PORT", "5601")))
    host: str = "0.0.0.0"
    
    # База данных: по умолчанию локальный асинхронный SQLite
    database_url: str = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./freelance_hunter.db")
    
    # Ключ шифрования Telethon StringSession (Fernet)
    fernet_key: str = os.getenv("FERNET_KEY", "u-7A8_k-9mJ1QdZ9_5mY6_w8x2_F7v4_K9p1_M2n3_Q=")
    
    # Telegram API учетные данные (по умолчанию официальный Telegram Desktop клиент)
    telegram_api_id: int = int(os.getenv("TELEGRAM_API_ID", "2040"))
    telegram_api_hash: str = os.getenv("TELEGRAM_API_HASH", "b1844dd132f7369e50e71619da21a9c4")
    
    # Бот утверждения для фаундера (Admin Bot)
    admin_bot_token: Optional[str] = os.getenv("ADMIN_BOT_TOKEN", "") or None
    admin_telegram_id: Optional[int] = int(os.getenv("ADMIN_TELEGRAM_ID", "0")) or None
    
    # AI провайдер (Gemini / OpenAI / DeepSeek)
    ai_api_key: Optional[str] = os.getenv("AI_API_KEY", os.getenv("GEMINI_API_KEY", "")) or None
    gemini_api_keys: Optional[str] = os.getenv("GEMINI_API_KEYS", "") or None
    gemini_model: str = os.getenv("GEMINI_MODEL", os.getenv("AI_MODEL", "gemini-3-flash-preview"))
    ai_model: str = os.getenv("AI_MODEL", os.getenv("GEMINI_MODEL", "gemini-3-flash-preview"))
    
    # Правила скоринга и тайминги SLA
    score_auto_threshold: int = 80       # Выше 80 - идеальный заказ
    score_approval_threshold: int = 20   # От 20 до 79 - неадекватный/спорный бюджет, СТРОГО на утверждение фаундеру
    sla_seconds: int = 300               # Жесткий SLA: 5 минут (300 секунд)
    
    # Генерация откликов (по умолчанию выключена — режим валидации и проверки всей системы)
    generate_pitches: bool = os.getenv("GENERATE_PITCHES", "false").lower() in ("true", "1", "yes")
    
    # Безопасность пула аккаунтов
    outreach_daily_limit: int = 10       # Лимит исходящих не-контактам на 1 аккаунт в сутки

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


settings = Settings()
