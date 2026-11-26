import re
import json
from datetime import datetime, timezone
from typing import Optional, Dict, Any
from sqlalchemy import (
    Column, Integer, String, Text, Float, Boolean, DateTime, BigInteger
)
from cryptography.fernet import Fernet
from config import settings
from database.connection import Base

# Инициализируем Fernet шифровальщик для защиты StringSession Telethon
_fernet = Fernet(settings.fernet_key.encode() if isinstance(settings.fernet_key, str) else settings.fernet_key)


def encrypt_session(raw_session_str: str) -> str:
    """Шифрует сессию Telethon перед сохранением в базу."""
    if not raw_session_str:
        return ""
    return _fernet.encrypt(raw_session_str.encode()).decode()


def decrypt_session(encrypted_session_str: str) -> str:
    """Расшифровывает сессию Telethon при загрузке в память."""
    if not encrypted_session_str:
        return ""
    try:
        return _fernet.decrypt(encrypted_session_str.encode()).decode()
    except Exception:
        return encrypted_session_str


class Order(Base):
    __tablename__ = "orders"

    id = Column(Integer, primary_key=True, autoincrement=True)
    
    # Источник и автор
    source_channel = Column(String(255), nullable=False, index=True)
    source_message_id = Column(BigInteger, nullable=True)
    author_username = Column(String(255), nullable=True, index=True)
    author_id = Column(BigInteger, nullable=True)
    
    # Текст заказа
    raw_text = Column(Text, nullable=False)
    clean_text = Column(Text, nullable=False)
    translated_text = Column(Text, nullable=True)
    
    # Бюджет
    budget_raw = Column(String(100), nullable=True)
    budget_rub = Column(Float, nullable=True)
    
    # Скоринг (0-100) и аудит решения
    score = Column(Integer, nullable=False, default=0, index=True)
    score_reason = Column(String(255), nullable=True)
    score_breakdown_json = Column(Text, nullable=True)
    
    # Статус воронки:
    # PENDING_APPROVAL, APPROVED, REJECTED, SENT, EXPIRED, SCAM_PROCLADKA
    status = Column(String(50), nullable=False, default="PENDING_APPROVAL", index=True)
    
    # Питч
    proposed_pitch = Column(Text, nullable=True)
    sent_pitch = Column(Text, nullable=True)
    
    # SLA и тайминги
    detected_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)
    decision_at = Column(DateTime, nullable=True)
    sent_at = Column(DateTime, nullable=True)
    response_time_seconds = Column(Float, nullable=True)
    
    # Ротация и воронка лидов (10-20 аккаунтов, 10 сообщений/день)
    assigned_account_id = Column(Integer, nullable=True, index=True)
    assigned_account_name = Column(String(100), nullable=True)
    outreach_error = Column(String(500), nullable=True)
    lead_status = Column(String(50), default="NEW", index=True)  # NEW, CONTACTED, ANSWERED, MEETING_BOOKED
    lead_contact = Column(String(255), nullable=True)
    market_niche = Column(String(100), nullable=True, index=True)
    replied_message_text = Column(Text, nullable=True)
    
    # Первоисточник (канал-донор из пересылки)
    donor_channel_title = Column(String(255), nullable=True)
    donor_channel_username = Column(String(255), nullable=True, index=True)
    donor_post_url = Column(String(500), nullable=True)

    # Хэш содержимого для кросс-канальной дедупликации (уникальный ключ оффера)
    content_hash = Column(String(64), nullable=True, unique=True, index=True)

    # Конверсия
    client_replied = Column(Boolean, default=False)
    replied_at = Column(DateTime, nullable=True)

    @property
    def post_url(self) -> Optional[str]:
        """Возвращает прямую ссылку на пост в Telegram для ручной проверки объявления."""
        if self.donor_post_url and self.donor_post_url.startswith("http"):
            return self.donor_post_url

        ch = (self.source_channel or "").strip()
        msg_id = self.source_message_id
        if ch and msg_id:
            if ch.startswith("@"):
                return f"https://t.me/{ch[1:]}/{msg_id}"
            elif ch.startswith("-100"):
                return f"https://t.me/c/{ch[4:]}/{msg_id}"
            elif ch.isdigit():
                return f"https://t.me/c/{ch}/{msg_id}"
            elif re.match(r"^[a-zA-Z0-9_]+$", ch):
                return f"https://t.me/{ch}/{msg_id}"

        if self.donor_channel_username and msg_id:
            d_u = self.donor_channel_username.strip().lstrip("@")
            return f"https://t.me/{d_u}/{msg_id}"

        if ch and ch.startswith("@"):
            return f"https://t.me/{ch[1:]}"

        return None

    @property
    def is_sla_expired(self) -> bool:
        """Проверяет, вышло ли 5-минутное окно SLA (300 секунд)."""
        if self.status in ["SENT", "APPROVED", "REJECTED"]:
            return False
        if not self.detected_at:
            return False
        delta = (datetime.now(timezone.utc) - self.detected_at.replace(tzinfo=timezone.utc)).total_seconds()
        return delta > settings.sla_seconds

    @property
    def seconds_left_sla(self) -> int:
        """Сколько секунд осталось до сгорания SLA (из 300)."""
        if not self.detected_at:
            return 0
        delta = (datetime.now(timezone.utc) - self.detected_at.replace(tzinfo=timezone.utc)).total_seconds()
        remaining = int(settings.sla_seconds - delta)
        return max(0, remaining)

    def to_dict(self) -> Dict[str, Any]:
        from services.scoring import classify_market_niche, extract_order_contact, compute_order_stage, extract_budget

        niche = self.market_niche or classify_market_niche(self.clean_text)
        contact = extract_order_contact(
            self.author_username,
            self.clean_text,
            self.lead_contact,
            source_channel=self.source_channel,
            author_id=self.author_id
        )
        
        # Исправляем отображение бюджета, если ранее ошибочно сохранилось '0 ₽'
        b_raw, b_rub = self.budget_raw, self.budget_rub
        if b_raw == "0 ₽" or b_rub == 0 or (not b_raw and not b_rub):
            dyn_raw, dyn_rub = extract_budget(self.clean_text)
            if dyn_raw:
                b_raw, b_rub = dyn_raw, dyn_rub

        stage = compute_order_stage({
            "status": self.status,
            "score": self.score,
            "market_niche": niche,
            "lead_contact": contact,
            "client_replied": self.client_replied,
            "lead_status": self.lead_status
        })

        pitch = self.proposed_pitch
        if not pitch and self.raw_text:
            try:
                from services.pitch_generator import build_outreach_pitch
                pitch = build_outreach_pitch(self.raw_text, self.source_channel)
            except Exception:
                pitch = None

        return {
            "id": self.id,
            "source_channel": self.source_channel,
            "source_message_id": self.source_message_id,
            "author_username": self.author_username,
            "author_id": self.author_id,
            "raw_text": self.raw_text,
            "clean_text": self.clean_text,
            "translated_text": self.translated_text,
            "budget_raw": b_raw,
            "budget_rub": b_rub,
            "score": self.score,
            "score_reason": self.score_reason,
            "score_breakdown": json.loads(self.score_breakdown_json) if self.score_breakdown_json else {},
            "status": self.status,
            "stage": stage,
            "market_niche": niche,
            "lead_contact": contact,
            "post_url": self.post_url,
            "content_hash": self.content_hash,
            "proposed_pitch": pitch,
            "sent_pitch": self.sent_pitch,
            "assigned_account_id": self.assigned_account_id,
            "assigned_account_name": self.assigned_account_name,
            "lead_status": self.lead_status,
            "donor_channel_title": self.donor_channel_title,
            "donor_channel_username": self.donor_channel_username,
            "donor_post_url": self.donor_post_url,
            "detected_at": self.detected_at.isoformat() if self.detected_at else None,
            "decision_at": self.decision_at.isoformat() if self.decision_at else None,
            "sent_at": self.sent_at.isoformat() if self.sent_at else None,
            "outreach_error": self.outreach_error,
            "response_time_seconds": self.response_time_seconds,
            "seconds_left_sla": self.seconds_left_sla,
            "client_replied": self.client_replied,
            "replied_at": self.replied_at.isoformat() if self.replied_at else None,
            "replied_message_text": self.replied_message_text
        }


class TelegramAccount(Base):
    __tablename__ = "telegram_accounts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    phone = Column(String(50), unique=True, nullable=False)
    username = Column(String(100), nullable=True)
    
    # Роль: HARVESTER (сбор/мониторинг) или OUTREACH (отправка откликов)
    role = Column(String(50), nullable=False, default="OUTREACH")
    
    # Шифрованная сессия StringSession
    encrypted_session = Column(Text, nullable=False)
    
    # Индивидуальные API ключи (если отличаются от системных)
    api_id = Column(Integer, nullable=True)
    api_hash = Column(String(64), nullable=True)
    
    # Приватный мобильный/резидентский прокси (socks5://user:pass@host:port)
    proxy = Column(String(255), nullable=True)
    
    # Учет лимитов (строго <= 10 неконтактам в день)
    messages_sent_today = Column(Integer, default=0)
    last_sent_at = Column(DateTime, nullable=True)
    last_used_at = Column(DateTime, nullable=True)
    
    # Cooldown / FloodWait штрафы
    cools_down_at = Column(DateTime, nullable=True)
    status = Column(String(50), default="ACTIVE")  # ACTIVE, COOLDOWN, BANNED

    def can_send(self) -> bool:
        """
        Проверяет, разрешено ли аккаунту отправлять исходящие сообщения.
        Сборщики заказов (HARVESTER) и разведчики (SCOUT) защищены:
        им СТРОГО запрещена отправка сообщений неконтактам во избежание банов.
        """
        if self.role in ["HARVESTER", "SCOUT"]:
            return False
        if self.status != "ACTIVE":
            return False
        if self.cools_down_at and self.cools_down_at.replace(tzinfo=timezone.utc) > datetime.now(timezone.utc):
            return False
        # Если последняя отправка была до начала текущих суток по МСК, лимит вчерашнего дня не блокирует
        if self.last_sent_at:
            from datetime import timedelta
            now_utc = datetime.now(timezone.utc)
            now_msk = now_utc + timedelta(hours=3)
            today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
            today_start_utc = (today_start_msk - timedelta(hours=3)).replace(tzinfo=None)
            last_sent = self.last_sent_at.replace(tzinfo=None)
            if last_sent < today_start_utc:
                return True
        if self.messages_sent_today >= settings.outreach_daily_limit:
            return False
        return True

    def to_dict(self) -> Dict[str, Any]:
        sent_today = self.messages_sent_today or 0
        if self.last_sent_at:
            from datetime import timedelta
            now_utc = datetime.now(timezone.utc)
            now_msk = now_utc + timedelta(hours=3)
            today_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
            today_start_utc = (today_start_msk - timedelta(hours=3)).replace(tzinfo=None)
            if self.last_sent_at.replace(tzinfo=None) < today_start_utc:
                sent_today = 0

        return {
            "id": self.id,
            "phone": self.phone,
            "username": self.username,
            "role": self.role,
            "proxy": self.proxy,
            "messages_sent_today": sent_today,
            "daily_limit": settings.outreach_daily_limit,
            "status": self.status,
            "can_send": self.can_send(),
            "is_harvester": self.role in ["HARVESTER", "SCOUT"]
        }


class ChannelStat(Base):
    __tablename__ = "channel_stats"

    id = Column(Integer, primary_key=True, autoincrement=True)
    channel_name = Column(String(255), unique=True, nullable=False)
    total_posts = Column(Integer, default=0)
    high_score_orders = Column(Integer, default=0)
    spam_detected = Column(Integer, default=0)
    replies_converted = Column(Integer, default=0)
    last_post_at = Column(DateTime, nullable=True)
    is_blacklisted = Column(Boolean, default=False, index=True)
    blacklist_reason = Column(String(255), nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        conversion_rate = (self.replies_converted / max(1, self.high_score_orders)) * 100
        return {
            "id": self.id,
            "channel_name": self.channel_name,
            "total_posts": self.total_posts,
            "high_score_orders": self.high_score_orders,
            "spam_detected": self.spam_detected,
            "replies_converted": self.replies_converted,
            "conversion_rate": round(conversion_rate, 1),
            "is_blacklisted": self.is_blacklisted,
            "blacklist_reason": self.blacklist_reason,
            "last_post_at": self.last_post_at.isoformat() if self.last_post_at else None
        }


class AccountDialog(Base):
    """
    Диалоги, каналы, чаты и боты, доступные конкретному аккаунту.
    Позволяет фаундеру выбирать галочками, откуда собирать вакансии.
    """
    __tablename__ = "account_dialogs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    account_id = Column(Integer, nullable=False, index=True)
    peer_id = Column(BigInteger, nullable=False, index=True)
    title = Column(String(255), nullable=False)
    username = Column(String(255), nullable=True, index=True)
    dialog_type = Column(String(50), nullable=False, default="CHANNEL")  # CHANNEL, GROUP, BOT, USER
    is_monitored = Column(Boolean, default=False, index=True)  # Собираем ли заказы отсюда
    unread_count = Column(Integer, default=0)
    last_message_text = Column(Text, nullable=True)
    last_read_message_id = Column(BigInteger, default=0)
    last_harvested_at = Column(DateTime, nullable=True)
    description = Column(Text, nullable=True)
    photo_path = Column(String(500), nullable=True)
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "account_id": self.account_id,
            "peer_id": self.peer_id,
            "title": self.title,
            "username": self.username,
            "dialog_type": self.dialog_type,
            "is_monitored": self.is_monitored,
            "unread_count": self.unread_count,
            "last_message_text": self.last_message_text,
            "last_read_message_id": self.last_read_message_id or 0,
            "last_harvested_at": self.last_harvested_at.isoformat() if self.last_harvested_at else None,
            "description": self.description,
            "photo_path": self.photo_path,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None
        }


class ForwardDiscoveryRule(Base):
    """
    Правило: пересылаемые сообщения из источника X подписываются через аккаунт Y.
    """
    __tablename__ = "forward_discovery_rules"

    id = Column(Integer, primary_key=True, autoincrement=True)
    source_dialog_id = Column(Integer, nullable=True)  # Конкретный диалог или None (для всех мониторимых)
    target_account_id = Column(Integer, nullable=False)  # Какой аккаунт подписывается
    auto_subscribe = Column(Boolean, default=True)
    is_active = Column(Boolean, default=True)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "source_dialog_id": self.source_dialog_id,
            "target_account_id": self.target_account_id,
            "auto_subscribe": self.auto_subscribe,
            "is_active": self.is_active
        }


class DiscoveredChannel(Base):
    """
    Каналы, обнаруженные через пересланные сообщения (форварды).
    """
    __tablename__ = "discovered_channels"

    id = Column(Integer, primary_key=True, autoincrement=True)
    channel_title = Column(String(255), nullable=True)
    channel_username = Column(String(255), nullable=True, index=True)
    channel_peer_id = Column(BigInteger, nullable=True)
    invite_link = Column(String(255), nullable=True)
    
    found_in_account_id = Column(Integer, nullable=False)
    found_in_dialog_title = Column(String(255), nullable=False)
    assigned_subscriber_account_id = Column(Integer, nullable=True)
    
    status = Column(String(50), default="DISCOVERED")  # DISCOVERED, SUBSCRIBED, FAILED, SKIPPED, APPROVED, REJECTED
    discovered_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    subscribed_at = Column(DateTime, nullable=True)
    error_message = Column(Text, nullable=True)
    
    # Расширенные метаданные (тип сущности, описание, аватар)
    entity_type = Column(String(50), default="CHANNEL")  # CHANNEL, USER, BOT, GROUP
    description = Column(Text, nullable=True)
    avatar_url = Column(String(500), nullable=True)
    is_blacklisted = Column(Boolean, default=False, index=True)
    origin = Column(String(50), default="FORWARD")  # FORWARD, RECOMMENDED_TELEGRAM, MANUAL

    def to_dict(self) -> Dict[str, Any]:
        default_avatar = f"https://t.me/i/userpic/320/{self.channel_username}.jpg" if self.channel_username else None
        inferred_type = self.entity_type
        if not inferred_type or inferred_type == "CHANNEL":
            if self.error_message and ("личным контактом" in self.error_message.lower() or "контактом пользователя" in self.error_message.lower()):
                inferred_type = "USER"
            elif self.channel_username and self.channel_username.lower().endswith("bot"):
                inferred_type = "BOT"
            else:
                inferred_type = "CHANNEL"

        return {
            "id": self.id,
            "channel_title": self.channel_title,
            "channel_username": self.channel_username,
            "channel_peer_id": self.channel_peer_id,
            "invite_link": self.invite_link,
            "found_in_account_id": self.found_in_account_id,
            "found_in_dialog_title": self.found_in_dialog_title,
            "assigned_subscriber_account_id": self.assigned_subscriber_account_id,
            "status": self.status,
            "discovered_at": self.discovered_at.isoformat() if self.discovered_at else None,
            "subscribed_at": self.subscribed_at.isoformat() if self.subscribed_at else None,
            "error_message": self.error_message,
            "entity_type": inferred_type,
            "description": self.description,
            "avatar_url": self.avatar_url or default_avatar,
            "is_blacklisted": self.is_blacklisted,
            "origin": self.origin
        }


class SystemSetting(Base):
    """
    Системные настройки проекта (целевые ниши, параметры воронки и т.д.).
    """
    __tablename__ = "system_settings"

    key = Column(String(100), primary_key=True)
    value = Column(Text, nullable=False)
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "value": self.value,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None
        }


class OutreachLog(Base):
    """
    Журнал попыток отправки откликов (Outreach Audit & History):
    - Полная фиксация отправленного питча, аккаунта и контакта заказчика.
    - Статусы: SUCCESS, PRIVACY_RESTRICTED, PEER_FLOOD, FLOOD_WAIT, ERROR.
    - Фиксация точного текста ошибки от Telegram MTProto.
    """
    __tablename__ = "outreach_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(Integer, nullable=False, index=True)
    account_id = Column(Integer, nullable=True, index=True)
    account_name = Column(String(100), nullable=True)
    target_contact = Column(String(255), nullable=True)
    market_niche = Column(String(100), nullable=True, index=True)
    pitch_text = Column(Text, nullable=True)
    status = Column(String(50), nullable=False, index=True)  # SUCCESS, PRIVACY_RESTRICTED, PEER_FLOOD, FLOOD_WAIT, ERROR
    error_message = Column(Text, nullable=True)
    sent_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "order_id": self.order_id,
            "account_id": self.account_id,
            "account_name": self.account_name,
            "target_contact": self.target_contact,
            "market_niche": self.market_niche,
            "pitch_text": self.pitch_text,
            "status": self.status,
            "error_message": self.error_message,
            "sent_at": self.sent_at.isoformat() if self.sent_at else None
        }


