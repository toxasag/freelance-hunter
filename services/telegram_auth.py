import io
import base64
import uuid
import asyncio
from datetime import datetime, timezone
from typing import Dict, Any, Optional
import qrcode
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError, PasswordHashInvalidError
from config import settings
from database.connection import get_db_session
from database.models import TelegramAccount, encrypt_session


class TelegramAuthManager:
    """
    Менеджер аутентификации Telegram-аккаунтов:
    - Авторизация по номеру телефона (SMS / Telegram код + 2FA облачный пароль)
    - Авторизация по QR-коду (сканирование в мобильном клиенте + 2FA)
    - Шифрование StringSession и сохранение в базу данных
    """

    def __init__(self):
        # Хранилище активных процессов авторизации {auth_id: context}
        self.pending_auths: Dict[str, Dict[str, Any]] = {}

    def _generate_qr_base64(self, text: str) -> str:
        """Генерирует base64 PNG изображение QR-кода."""
        qr = qrcode.QRCode(
            version=1,
            error_correction=qrcode.constants.ERROR_CORRECT_L,
            box_size=8,
            border=2,
        )
        qr.add_data(text)
        qr.make(fit=True)
        img = qr.make_image(fill_color="#00D2FF", back_color="#0B0F17")
        buffer = io.BytesIO()
        img.save(buffer, format="PNG")
        return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode()

    async def start_phone_login(self, phone: str, proxy: Optional[str] = None) -> Dict[str, Any]:
        """
        Шаг 1: Запрос кода авторизации на телефон.
        """
        auth_id = str(uuid.uuid4())
        phone = phone.strip().replace(" ", "").replace("-", "")

        # Проверяем, заданы ли реальные учетные данные Telegram API
        if not settings.telegram_api_id or not settings.telegram_api_hash:
            # Режим симуляции для стенда
            self.pending_auths[auth_id] = {
                "type": "phone",
                "phone": phone,
                "proxy": proxy,
                "client": None,
                "is_mock": True,
                "step": "WAIT_CODE"
            }
            return {
                "auth_id": auth_id,
                "status": "CODE_SENT",
                "message": f"Код подтверждения отправлен на номер {phone} (демо-код: 12345)"
            }

        client = TelegramClient(StringSession(), settings.telegram_api_id, settings.telegram_api_hash)
        await client.connect()
        try:
            sent = await client.send_code_request(phone)
            self.pending_auths[auth_id] = {
                "type": "phone",
                "phone": phone,
                "proxy": proxy,
                "client": client,
                "phone_code_hash": sent.phone_code_hash,
                "is_mock": False,
                "step": "WAIT_CODE"
            }
            return {
                "auth_id": auth_id,
                "status": "CODE_SENT",
                "message": f"Код подтверждения отправлен на номер {phone}"
            }
        except Exception as e:
            await client.disconnect()
            return {"auth_id": auth_id, "status": "ERROR", "error": str(e)}

    async def complete_phone_login(
        self,
        auth_id: str,
        code: str,
        password: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Шаг 2: Ввод кода подтверждения и/или пароля 2FA.
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx:
            return {"status": "ERROR", "error": "Сессия авторизации устарела или не найдена"}

        # Обработка симуляции
        if ctx.get("is_mock"):
            if code == "12345" or code:
                # Если передан флаг необходимости 2FA
                if not password and ctx.get("phone").endswith("2"):
                    ctx["step"] = "WAIT_2FA"
                    return {"status": "NEEDS_2FA", "message": "Требуется ввод 2FA облачного пароля"}

                account = await self._save_new_account(
                    phone=ctx["phone"],
                    username=f"user_{ctx['phone'][-4:]}",
                    raw_session=f"mock_session_str_{ctx['phone']}",
                    role="HARVESTER",
                    proxy=ctx.get("proxy")
                )
                del self.pending_auths[auth_id]
                return {"status": "SUCCESS", "account": account.to_dict()}

        client: TelegramClient = ctx.get("client")
        if not client:
            return {"status": "ERROR", "error": "Клиент Telethon не инициализирован"}

        try:
            if ctx.get("step") == "WAIT_2FA":
                if not password:
                    return {"status": "NEEDS_2FA", "message": "Введите облачный пароль (2FA)"}
                await client.sign_in(password=password)
            else:
                try:
                    await client.sign_in(
                        phone=ctx["phone"],
                        code=code,
                        phone_code_hash=ctx["phone_code_hash"]
                    )
                except SessionPasswordNeededError:
                    ctx["step"] = "WAIT_2FA"
                    return {"status": "NEEDS_2FA", "message": "На аккаунте включен 2FA. Введите облачный пароль"}

            me = await client.get_me()
            session_str = client.session.save()
            account = await self._save_new_account(
                phone=ctx["phone"],
                username=me.username,
                raw_session=session_str,
                role="HARVESTER",
                proxy=ctx.get("proxy")
            )
            del self.pending_auths[auth_id]
            return {"status": "SUCCESS", "account": account.to_dict()}
        except Exception as e:
            return {"status": "ERROR", "error": str(e)}

    async def start_qr_login(self, proxy: Optional[str] = None) -> Dict[str, Any]:
        """
        Инициация входа по QR-коду через telethon.qr_login().
        """
        auth_id = str(uuid.uuid4())

        if not settings.telegram_api_id or not settings.telegram_api_hash:
            # Режим симуляции для стенда
            mock_url = f"tg://login?token=mock_qr_token_{auth_id[:8]}"
            qr_base64 = self._generate_qr_base64(mock_url)
            self.pending_auths[auth_id] = {
                "type": "qr",
                "proxy": proxy,
                "is_mock": True,
                "qr_url": mock_url,
                "created_at": datetime.now(timezone.utc),
                "step": "WAIT_SCAN"
            }
            return {
                "auth_id": auth_id,
                "status": "QR_READY",
                "qr_url": mock_url,
                "qr_image": qr_base64,
                "expires_in": 60
            }

        client = TelegramClient(StringSession(), settings.telegram_api_id, settings.telegram_api_hash)
        await client.connect()
        try:
            qr = await client.qr_login()
            qr_base64 = self._generate_qr_base64(qr.url)
            self.pending_auths[auth_id] = {
                "type": "qr",
                "client": client,
                "qr": qr,
                "proxy": proxy,
                "is_mock": False,
                "created_at": datetime.now(timezone.utc),
                "step": "WAIT_SCAN"
            }
            return {
                "auth_id": auth_id,
                "status": "QR_READY",
                "qr_url": qr.url,
                "qr_image": qr_base64,
                "expires_in": 60
            }
        except Exception as e:
            await client.disconnect()
            return {"status": "ERROR", "error": str(e)}

    async def check_qr_status(self, auth_id: str, password: Optional[str] = None) -> Dict[str, Any]:
        """
        Проверка статуса сканирования QR-кода.
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx:
            return {"status": "EXPIRED", "error": "Срок действия QR-кода истек"}

        if ctx.get("is_mock"):
            # В демо-режиме: если передан пароль или подтвержден скан
            if password or ctx.get("simulate_approved"):
                account = await self._save_new_account(
                    phone=f"+7999888{auth_id[:4]}",
                    username=f"qr_user_{auth_id[:4]}",
                    raw_session=f"mock_qr_session_{auth_id}",
                    role="HARVESTER",
                    proxy=ctx.get("proxy")
                )
                del self.pending_auths[auth_id]
                return {"status": "SUCCESS", "account": account.to_dict()}
            return {"status": "WAIT_SCAN"}

        qr = ctx.get("qr")
        client: TelegramClient = ctx.get("client")
        try:
            if password:
                await client.sign_in(password=password)
                me = await client.get_me()
                session_str = client.session.save()
                account = await self._save_new_account(
                    phone=me.phone or f"+user_{me.id}",
                    username=me.username,
                    raw_session=session_str,
                    role="HARVESTER",
                    proxy=ctx.get("proxy")
                )
                del self.pending_auths[auth_id]
                return {"status": "SUCCESS", "account": account.to_dict()}

            # Ожидаем короткий тайм-аут
            user = await qr.wait(timeout=2)
            if user:
                session_str = client.session.save()
                account = await self._save_new_account(
                    phone=user.phone or f"+user_{user.id}",
                    username=user.username,
                    raw_session=session_str,
                    role="HARVESTER",
                    proxy=ctx.get("proxy")
                )
                del self.pending_auths[auth_id]
                return {"status": "SUCCESS", "account": account.to_dict()}
            return {"status": "WAIT_SCAN"}
        except SessionPasswordNeededError:
            ctx["step"] = "WAIT_2FA"
            return {"status": "NEEDS_2FA", "message": "QR отсканирован! Введите облачный пароль (2FA)"}
        except asyncio.TimeoutError:
            return {"status": "WAIT_SCAN"}
        except Exception as e:
            return {"status": "ERROR", "error": str(e)}

    async def _save_new_account(
        self,
        phone: str,
        username: Optional[str],
        raw_session: str,
        role: str = "HARVESTER",
        proxy: Optional[str] = None
    ) -> TelegramAccount:
        """Сохраняет новый аккаунт с шифрованием сессии Fernet."""
        async with get_db_session() as session:
            # Проверяем, существует ли уже
            from sqlalchemy import select
            stmt = select(TelegramAccount).where(TelegramAccount.phone == phone)
            res = await session.execute(stmt)
            acc = res.scalars().first()
            if not acc:
                acc = TelegramAccount(
                    phone=phone,
                    username=username,
                    role=role,
                    proxy=proxy,
                    encrypted_session=encrypt_session(raw_session),
                    status="ACTIVE",
                    messages_sent_today=0
                )
                session.add(acc)
            else:
                acc.username = username
                acc.encrypted_session = encrypt_session(raw_session)
                acc.status = "ACTIVE"
            await session.commit()
            return acc


telegram_auth = TelegramAuthManager()
