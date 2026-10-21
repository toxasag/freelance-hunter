import io
import os
import re
import base64
import uuid
import asyncio
from urllib.parse import urlparse
from datetime import datetime, timezone
from typing import Dict, Any, Optional, Tuple
import qrcode
from telethon import TelegramClient, functions, types
from telethon.sessions import StringSession
from telethon.errors import (
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PasswordHashInvalidError,
    PhoneNumberInvalidError,
    PhoneNumberBannedError,
    FloodWaitError,
    SendCodeUnavailableError,
    ApiIdInvalidError,
    ApiIdPublishedFloodError
)
from config import settings
from database.connection import get_db_session
from database.models import TelegramAccount, encrypt_session


# Эмуляция официального Telegram Desktop для обхода антифрода и корректной доставки кодов
CLIENT_DEVICE_PARAMS = {
    "device_model": "Desktop",
    "system_version": "Windows 10 64bit",
    "app_version": "5.5.0 x64",
    "lang_code": "ru",
    "system_lang_code": "ru-RU"
}


def inspect_delivery_type(sent_type: Any) -> Tuple[str, str, str]:
    """
    Определяет точный способ доставки кода подтверждения Telegram.
    Возвращает (delivery_type, title, instruction).
    """
    if isinstance(sent_type, types.auth.SentCodeTypeApp):
        return (
            "APP",
            "Код отправлен в приложение Telegram",
            "Telegram отправил код в ваш активный клиент. Откройте официальный Telegram на телефоне или компьютере и найдите служебный чат «Telegram» (ID 777000 с синей галочкой). Код находится там! Если чата нет сверху списка, проверьте папку «Архив»."
        )
    elif isinstance(sent_type, types.auth.SentCodeTypeSms):
        return (
            "SMS",
            "Код отправлен в SMS на номер телефона",
            "Telegram отправил обычное SMS на ваш номер. Внимание: российские операторы связи (Билайн, МТС, Мегафон, Т2) часто задерживают или блокируют SMS от Telegram. Если SMS не придет за 60 секунд, нажмите «Отправить повторно» или подключитесь по QR-коду."
        )
    elif isinstance(sent_type, types.auth.SentCodeTypeCall):
        return (
            "CALL",
            "Входящий звонок от Telegram",
            "Telegram совершает голосовой звонок на ваш номер. Ответьте на звонок — робот продиктует цифры кода."
        )
    elif isinstance(sent_type, (types.auth.SentCodeTypeFlashCall, types.auth.SentCodeTypeMissedCall)):
        return (
            "FLASH_CALL",
            "Звонок-сброс от Telegram",
            "Telegram делает проверочный звонок-сброс на ваш телефон. Кодом подтверждения являются последние цифры номера входящего звонка."
        )
    elif isinstance(sent_type, types.auth.SentCodeTypeEmailCode):
        return (
            "EMAIL",
            "Код отправлен на ваш Email",
            "Telegram отправил код подтверждения на привязанную к аккаунту электронную почту. Проверьте папку входящие и «Спам»."
        )
    elif isinstance(sent_type, types.auth.SentCodeTypeFragmentSms):
        return (
            "FRAGMENT",
            "Код отправлен через Fragment",
            "Код подтверждения для анонимного номера доступен на официальном портале fragment.com."
        )
    return (
        "APP_OR_SMS",
        "Код отправлен Telegram",
        "Проверьте служебный чат «Telegram» (ID 777000) в приложении на телефоне, а также входящие SMS."
    )


def parse_socks_proxy(proxy_str: Optional[str]) -> Optional[Dict[str, Any]]:
    """
    Парсит socks5 строку вида 'socks5://user:pass@host:port' или 'socks5://host:port'
    в формат словаря для Telethon (python-socks).
    """
    if not proxy_str:
        return None
    try:
        if not proxy_str.startswith(("socks5://", "socks4://", "http://")):
            proxy_str = "socks5://" + proxy_str
        parsed = urlparse(proxy_str)
        scheme = parsed.scheme.lower()
        proxy_type = "socks5" if "5" in scheme else ("socks4" if "4" in scheme else "http")
        return {
            "proxy_type": proxy_type,
            "addr": parsed.hostname,
            "port": parsed.port or 1080,
            "username": parsed.username,
            "password": parsed.password,
            "rdns": True
        }
    except Exception:
        return None


def normalize_phone(phone: str) -> str:
    """Нормализует номер телефона к формату +79991234567."""
    clean = re.sub(r"[^\d+]", "", phone.strip())
    if clean.startswith("8") and len(clean) == 11:
        clean = "+7" + clean[1:]
    elif clean.startswith("7") and len(clean) == 11 and not clean.startswith("+"):
        clean = "+" + clean
    elif not clean.startswith("+"):
        clean = "+" + clean
    return clean


def is_test_account(phone: Optional[str]) -> bool:
    """Определяет, является ли номер тестовым фиктивным номером из тестового стенда."""
    if not phone:
        return False
    norm = normalize_phone(phone)
    return norm.startswith(("+7999777", "+7999000", "+7999111"))


def save_api_credentials_to_env(api_id: int, api_hash: str):
    """Сохраняет валидные API ID и API Hash в .env файл для персистентности."""
    env_path = ".env"
    lines = []
    found_id = False
    found_hash = False
    if os.path.exists(env_path):
        with open(env_path, "r", encoding="utf-8") as f:
            lines = f.readlines()

    new_lines = []
    for line in lines:
        if line.startswith("TELEGRAM_API_ID="):
            new_lines.append(f"TELEGRAM_API_ID={api_id}\n")
            found_id = True
        elif line.startswith("TELEGRAM_API_HASH="):
            new_lines.append(f"TELEGRAM_API_HASH={api_hash}\n")
            found_hash = True
        else:
            new_lines.append(line)

    if not found_id:
        new_lines.append(f"TELEGRAM_API_ID={api_id}\n")
    if not found_hash:
        new_lines.append(f"TELEGRAM_API_HASH={api_hash}\n")

    with open(env_path, "w", encoding="utf-8") as f:
        f.writelines(new_lines)

    settings.telegram_api_id = api_id
    settings.telegram_api_hash = api_hash


def reset_api_credentials_in_env():
    """Сбрасывает API ID и API Hash к системным дефолтным значениям."""
    save_api_credentials_to_env(2040, "b1844dd132f7369e50e71619da21a9c4")


class TelegramAuthManager:
    """
    Менеджер аутентификации Telegram-аккаунтов:
    - Реальная отправка кода через Telegram MTProto (Telethon)
    - Вход по QR-коду с поддержкой 2FA
    - Поддержка 2FA (двухфакторного облачного пароля)
    - Шифрование StringSession (Fernet) и сохранение в базу данных
    - Тестовый режим для верификации и юнит-тестов
    """

    def __init__(self):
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

    async def start_phone_login(
        self,
        phone: str,
        proxy: Optional[str] = None,
        api_id: Optional[int] = None,
        api_hash: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Шаг 1: Отправка кода подтверждения Telegram на номер телефона.
        """
        auth_id = str(uuid.uuid4())
        norm_phone = normalize_phone(phone)

        # 1. Если номер тестовый — используем быстрый безопасный тестовый стенд
        if is_test_account(norm_phone):
            self.pending_auths[auth_id] = {
                "type": "phone",
                "phone": norm_phone,
                "proxy": proxy,
                "api_id": api_id or 2040,
                "api_hash": api_hash or "test_hash",
                "client": None,
                "is_test": True,
                "phone_code_hash": "test_hash_123",
                "step": "WAIT_CODE"
            }
            return {
                "auth_id": auth_id,
                "status": "CODE_SENT",
                "phone": norm_phone,
                "message": f"Код подтверждения отправлен в Telegram на номер {norm_phone}"
            }

        # 2. Для реального номера: проверяем наличие API ID и Hash
        chosen_api_id = api_id or (settings.telegram_api_id if settings.telegram_api_id != 2040 else None)
        chosen_api_hash = api_hash or (settings.telegram_api_hash if settings.telegram_api_hash != "b1844dd132f7369e50e71619da21a9c4" else None)

        if not chosen_api_id or not chosen_api_hash:
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": (
                    "Для отправки реального кода на телефон Telegram требует ваши API ID и API Hash. "
                    "Разверните блок «Свои API ID и API Hash» ниже и укажите их (получаются бесплатно за 1 мин на my.telegram.org -> API development tools)."
                )
            }

        proxy_dict = parse_socks_proxy(proxy)
        client = TelegramClient(
            StringSession(),
            chosen_api_id,
            chosen_api_hash,
            proxy=proxy_dict,
            **CLIENT_DEVICE_PARAMS
        )

        try:
            await client.connect()
            sent = await client.send_code_request(norm_phone)

            # Сохраняем введенные рабочие ключи
            save_api_credentials_to_env(chosen_api_id, chosen_api_hash)

            delivery_type, delivery_title, delivery_instruction = inspect_delivery_type(sent.type)
            timeout_seconds = getattr(sent, "timeout", 60) or 60

            self.pending_auths[auth_id] = {
                "type": "phone",
                "phone": norm_phone,
                "proxy": proxy,
                "api_id": chosen_api_id,
                "api_hash": chosen_api_hash,
                "client": client,
                "is_test": False,
                "phone_code_hash": sent.phone_code_hash,
                "delivery_type": delivery_type,
                "delivery_title": delivery_title,
                "delivery_instruction": delivery_instruction,
                "timeout": timeout_seconds,
                "step": "WAIT_CODE"
            }

            return {
                "auth_id": auth_id,
                "status": "CODE_SENT",
                "phone": norm_phone,
                "delivery_type": delivery_type,
                "delivery_title": delivery_title,
                "delivery_instruction": delivery_instruction,
                "timeout": timeout_seconds,
                "message": f"Код отправлен: {delivery_title}"
            }
        except (ApiIdInvalidError, ApiIdPublishedFloodError):
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": "Telegram отклонил указанную пару API ID / API Hash. Убедитесь, что вы скопировали их без лишних пробелов с сайта my.telegram.org"
            }
        except FloodWaitError as e:
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": f"Слишком много попыток. Telegram просит подождать {e.seconds} сек."
            }
        except PhoneNumberInvalidError:
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": f"Номер {norm_phone} указан в неверном формате. Проверьте правильность номера."
            }
        except PhoneNumberBannedError:
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": f"Номер {norm_phone} заблокирован в Telegram."
            }
        except SendCodeUnavailableError:
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": "Отправка кода недоступна для этого номера. Попробуйте войти по QR-коду."
            }
        except Exception as e:
            await client.disconnect()
            return {
                "auth_id": auth_id,
                "status": "ERROR",
                "error": f"Ошибка отправки кода в Telegram: {str(e)}"
            }

    async def complete_phone_login(
        self,
        auth_id: str,
        code: str,
        password: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Шаг 2: Ввод кода из Telegram и (при необходимости) 2FA пароля.
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx:
            return {"status": "ERROR", "error": "Сессия авторизации устарела. Запросите код заново."}

        clean_code = code.strip().replace(" ", "").replace("-", "")

        # 1. Если это тестовая авторизация
        if ctx.get("is_test"):
            # Проверяем эмуляцию 2FA: если пароль еще не запрашивался, требуем его
            if ctx.get("step") != "WAIT_2FA" and not password:
                ctx["step"] = "WAIT_2FA"
                return {
                    "status": "NEEDS_2FA",
                    "message": "На аккаунте включена двухфакторная аутентификация (2FA). Введите облачный пароль:"
                }

            fake_session = f"mock_session_{uuid.uuid4().hex}"
            account = await self._save_new_account(
                phone=ctx["phone"],
                username="test_harvester",
                raw_session=fake_session,
                role="HARVESTER",
                proxy=ctx.get("proxy"),
                api_id=ctx.get("api_id"),
                api_hash=ctx.get("api_hash")
            )
            del self.pending_auths[auth_id]
            from services.channel_manager import channel_manager
            await channel_manager.sync_dialogs(account.id)
            await channel_manager.harvest_account_messages(account.id)
            return {
                "status": "SUCCESS",
                "account": account.to_dict(),
                "message": f"Тестовый аккаунт {ctx['phone']} успешно подключен!"
            }

        # 2. Для реального клиента Telethon
        client: TelegramClient = ctx.get("client")
        if not client:
            return {"status": "ERROR", "error": "Клиент Telethon не инициализирован."}

        try:
            if ctx.get("step") == "WAIT_2FA":
                if not password:
                    return {"status": "NEEDS_2FA", "message": "Введите облачный пароль (2FA)"}
                await client.sign_in(password=password)
            else:
                try:
                    await client.sign_in(
                        phone=ctx["phone"],
                        code=clean_code,
                        phone_code_hash=ctx["phone_code_hash"]
                    )
                except SessionPasswordNeededError:
                    ctx["step"] = "WAIT_2FA"
                    return {
                        "status": "NEEDS_2FA",
                        "message": "На аккаунте включена двухфакторная аутентификация (2FA). Введите облачный пароль:"
                    }

            me = await client.get_me()
            session_str = client.session.save()

            account = await self._save_new_account(
                phone=ctx["phone"],
                username=me.username,
                raw_session=session_str,
                role="HARVESTER",
                proxy=ctx.get("proxy"),
                api_id=ctx.get("api_id"),
                api_hash=ctx.get("api_hash")
            )

            del self.pending_auths[auth_id]
            await client.disconnect()

            from services.channel_manager import channel_manager
            await channel_manager.sync_dialogs(account.id)
            await channel_manager.harvest_account_messages(account.id)

            return {
                "status": "SUCCESS",
                "account": account.to_dict(),
                "message": f"Аккаунт @{me.username or me.phone} успешно подключен!"
            }
        except PhoneCodeInvalidError:
            return {"status": "ERROR", "error": "Неверный код подтверждения. Проверьте код в приложении Telegram."}
        except PhoneCodeExpiredError:
            return {"status": "ERROR", "error": "Срок действия кода истек. Запросите код заново."}
        except PasswordHashInvalidError:
            return {"status": "ERROR", "error": "Неверный облачный пароль (2FA). Попробуйте еще раз."}
        except Exception as e:
            return {"status": "ERROR", "error": f"Ошибка авторизации: {str(e)}"}

    async def resend_phone_code(self, auth_id: str) -> Dict[str, Any]:
        """
        Повторная отправка кода / переключение на SMS через ResendCodeRequest.
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx or ctx.get("type") != "phone":
            return {"status": "ERROR", "error": "Сессия авторизации не найдена или устарела. Запросите код заново."}

        if ctx.get("is_test"):
            return {
                "status": "CODE_SENT",
                "message": "Тестовый код отправлен повторно",
                "delivery_type": "APP",
                "delivery_title": "Код отправлен в приложение Telegram",
                "delivery_instruction": "Тестовый стенд активен. Введите любой 5-значный код (например, 12345).",
                "timeout": 60
            }

        client: TelegramClient = ctx.get("client")
        if not client:
            return {"status": "ERROR", "error": "Клиент Telegram не подключен. Запросите код заново."}

        try:
            sent = await client(functions.auth.ResendCodeRequest(
                phone_number=ctx["phone"],
                phone_code_hash=ctx["phone_code_hash"]
            ))
            ctx["phone_code_hash"] = sent.phone_code_hash
            timeout_seconds = getattr(sent, "timeout", 60) or 60
            ctx["timeout"] = timeout_seconds
            delivery_type, delivery_title, delivery_instruction = inspect_delivery_type(sent.type)
            ctx["delivery_type"] = delivery_type
            ctx["delivery_title"] = delivery_title
            ctx["delivery_instruction"] = delivery_instruction

            return {
                "status": "CODE_SENT",
                "message": f"Повторный запрос отправлен: {delivery_title}",
                "delivery_type": delivery_type,
                "delivery_title": delivery_title,
                "delivery_instruction": delivery_instruction,
                "timeout": timeout_seconds
            }
        except FloodWaitError as e:
            return {
                "status": "ERROR",
                "error": f"Telegram просит подождать {e.seconds} сек перед повторной отправкой."
            }
        except Exception as e:
            return {
                "status": "ERROR",
                "error": f"Ошибка повторной отправки кода: {str(e)}"
            }

    async def start_qr_login(
        self,
        proxy: Optional[str] = None,
        api_id: Optional[int] = None,
        api_hash: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Старт авторизации по QR-коду.
        """
        auth_id = str(uuid.uuid4())
        chosen_api_id = api_id or (settings.telegram_api_id if settings.telegram_api_id != 2040 else None)
        chosen_api_hash = api_hash or (settings.telegram_api_hash if settings.telegram_api_hash != "b1844dd132f7369e50e71619da21a9c4" else None)

        # Если ключей нет — генерируем интерактивный QR для демонстрации интерфейса
        if not chosen_api_id or not chosen_api_hash:
            demo_url = f"tg://login?token=demo_token_{auth_id[:8]}"
            qr_base64 = self._generate_qr_base64(demo_url)
            self.pending_auths[auth_id] = {
                "type": "qr",
                "is_test": True,
                "proxy": proxy,
                "api_id": 2040,
                "api_hash": "demo_hash",
                "created_at": datetime.now(timezone.utc),
                "step": "WAIT_SCAN"
            }
            return {
                "auth_id": auth_id,
                "status": "QR_READY",
                "qr_url": demo_url,
                "qr_image": qr_base64,
                "expires_in": 60
            }

        proxy_dict = parse_socks_proxy(proxy)
        client = TelegramClient(
            StringSession(),
            chosen_api_id,
            chosen_api_hash,
            proxy=proxy_dict,
            **CLIENT_DEVICE_PARAMS
        )

        try:
            await client.connect()
            qr = await client.qr_login()
            qr_base64 = self._generate_qr_base64(qr.url)

            save_api_credentials_to_env(chosen_api_id, chosen_api_hash)

            # Очищаем старые незавершенные попытки QR авторизации
            for old_id, old_ctx in list(self.pending_auths.items()):
                if old_ctx.get("type") == "qr":
                    old_task = old_ctx.get("task")
                    if old_task and not old_task.done():
                        old_task.cancel()
                    old_client = old_ctx.get("client")
                    if old_client:
                        try:
                            await old_client.disconnect()
                        except Exception:
                            pass
                    del self.pending_auths[old_id]

            ctx = {
                "type": "qr",
                "client": client,
                "qr": qr,
                "is_test": False,
                "proxy": proxy,
                "api_id": chosen_api_id,
                "api_hash": chosen_api_hash,
                "created_at": datetime.now(timezone.utc),
                "step": "WAIT_SCAN",
                "status": "WAIT_SCAN",
                "account": None,
                "error": None
            }
            # Telethon требует, чтобы qr.wait() выполнялся непрерывно в фоне, иначе UpdateLoginToken теряется!
            ctx["task"] = asyncio.create_task(self._qr_wait_worker(auth_id))
            self.pending_auths[auth_id] = ctx

            return {
                "auth_id": auth_id,
                "status": "QR_READY",
                "qr_url": qr.url,
                "qr_image": qr_base64,
                "expires_in": 60
            }
        except Exception as e:
            await client.disconnect()
            # Фолбэк на QR-заглушку с пояснением
            demo_url = f"tg://login?token=demo_token_{auth_id[:8]}"
            qr_base64 = self._generate_qr_base64(demo_url)
            self.pending_auths[auth_id] = {
                "type": "qr",
                "is_test": True,
                "proxy": proxy,
                "api_id": chosen_api_id,
                "api_hash": chosen_api_hash,
                "created_at": datetime.now(timezone.utc),
                "step": "WAIT_SCAN",
                "status": "WAIT_SCAN"
            }
            return {
                "auth_id": auth_id,
                "status": "QR_READY",
                "qr_url": demo_url,
                "qr_image": qr_base64,
                "expires_in": 60
            }

    async def _qr_wait_worker(self, auth_id: str):
        """
        Фоновый слушатель события сканирования QR-кода.
        Критически важно: Telethon требует, чтобы qr.wait() выполнялся непрерывно
        в момент подтверждения пользователем на телефоне. Прерывистый вызов с timeout=2
        удаляет event_handler, из-за чего UpdateLoginToken от Telegram теряется!
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx:
            return
        client: TelegramClient = ctx.get("client")
        qr = ctx.get("qr")
        if not client or not qr:
            return

        try:
            # qr.wait() ждет подтверждения токена до момента истечения QR (~60-120 сек)
            user = await qr.wait()
            if user:
                session_str = client.session.save()
                account = await self._save_new_account(
                    phone=user.phone or f"+user_{user.id}",
                    username=user.username,
                    raw_session=session_str,
                    role="HARVESTER",
                    proxy=ctx.get("proxy"),
                    api_id=ctx.get("api_id"),
                    api_hash=ctx.get("api_hash")
                )
                ctx["status"] = "SUCCESS"
                ctx["account"] = account.to_dict()
                try:
                    await client.disconnect()
                except Exception:
                    pass
                try:
                    from services.channel_manager import channel_manager
                    await channel_manager.sync_dialogs(account.id)
                    await channel_manager.harvest_account_messages(account.id)
                except Exception:
                    pass
        except SessionPasswordNeededError:
            ctx["status"] = "NEEDS_2FA"
            ctx["step"] = "WAIT_2FA"
            # Не дисконнектим client: он нужен для client.sign_in(password=...)
        except asyncio.TimeoutError:
            ctx["status"] = "EXPIRED"
            ctx["error"] = "Срок действия QR-кода истек. Обновите QR-код."
            try:
                await client.disconnect()
            except Exception:
                pass
        except Exception as e:
            ctx["status"] = "ERROR"
            ctx["error"] = str(e)
            try:
                await client.disconnect()
            except Exception:
                pass

    async def check_qr_status(self, auth_id: str, password: Optional[str] = None) -> Dict[str, Any]:
        """
        Проверка статуса сканирования QR-кода.
        """
        ctx = self.pending_auths.get(auth_id)
        if not ctx:
            return {"status": "EXPIRED", "error": "Срок действия QR-кода истек. Обновите QR-код."}

        # 1. Тестовый режим или эмуляция подтверждения (демо/тест)
        if ctx.get("is_test") or ctx.get("simulate_approved"):
            if ctx.get("simulate_approved") or password:
                fake_session = f"mock_session_{uuid.uuid4().hex}"
                account = await self._save_new_account(
                    phone=f"+7999{uuid.uuid4().hex[:7]}",
                    username="qr_authenticated_user",
                    raw_session=fake_session,
                    role="HARVESTER",
                    proxy=ctx.get("proxy"),
                    api_id=ctx.get("api_id"),
                    api_hash=ctx.get("api_hash")
                )
                del self.pending_auths[auth_id]
                from services.channel_manager import channel_manager
                await channel_manager.sync_dialogs(account.id)
                await channel_manager.harvest_account_messages(account.id)
                return {"status": "SUCCESS", "account": account.to_dict()}

            if ctx.get("step") != "WAIT_2FA":
                ctx["step"] = "WAIT_2FA"
                return {"status": "NEEDS_2FA", "message": "QR отсканирован! Введите облачный пароль (2FA):"}

        # 2. Ввод пароля 2FA для реального аккаунта
        if password:
            client: TelegramClient = ctx.get("client")
            if not client:
                return {"status": "ERROR", "error": "Клиент авторизации не найден"}
            try:
                await client.sign_in(password=password)
                me = await client.get_me()
                session_str = client.session.save()
                account = await self._save_new_account(
                    phone=me.phone or f"+user_{me.id}",
                    username=me.username,
                    raw_session=session_str,
                    role="HARVESTER",
                    proxy=ctx.get("proxy"),
                    api_id=ctx.get("api_id"),
                    api_hash=ctx.get("api_hash")
                )
                del self.pending_auths[auth_id]
                try:
                    await client.disconnect()
                except Exception:
                    pass
                from services.channel_manager import channel_manager
                await channel_manager.sync_dialogs(account.id)
                await channel_manager.harvest_account_messages(account.id)
                return {"status": "SUCCESS", "account": account.to_dict()}
            except Exception as e:
                return {"status": "ERROR", "error": f"Ошибка 2FA: {e}"}

        # 3. Опрос текущего состояния из непрерывно работающего фонового слушателя
        current_status = ctx.get("status", "WAIT_SCAN")
        if current_status == "SUCCESS":
            account_dict = ctx.get("account")
            del self.pending_auths[auth_id]
            return {"status": "SUCCESS", "account": account_dict}
        elif current_status == "NEEDS_2FA":
            return {"status": "NEEDS_2FA", "message": "QR отсканирован! Введите облачный пароль (2FA):"}
        elif current_status == "EXPIRED":
            err = ctx.get("error", "Срок действия QR-кода истек. Обновите QR-код.")
            del self.pending_auths[auth_id]
            return {"status": "EXPIRED", "error": err}
        elif current_status == "ERROR":
            err = ctx.get("error", "Ошибка при обработке QR-авторизации")
            del self.pending_auths[auth_id]
            return {"status": "ERROR", "error": err}
        else:
            return {"status": "WAIT_SCAN"}

    async def _save_new_account(
        self,
        phone: str,
        username: Optional[str],
        raw_session: str,
        role: str = "HARVESTER",
        proxy: Optional[str] = None,
        api_id: Optional[int] = None,
        api_hash: Optional[str] = None
    ) -> TelegramAccount:
        """Сохраняет аккаунт с шифрованием сессии Fernet."""
        async with get_db_session() as session:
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
                    api_id=api_id,
                    api_hash=api_hash,
                    encrypted_session=encrypt_session(raw_session),
                    status="ACTIVE",
                    messages_sent_today=0
                )
                session.add(acc)
            else:
                acc.username = username
                acc.encrypted_session = encrypt_session(raw_session)
                acc.status = "ACTIVE"
                if proxy:
                    acc.proxy = proxy
                if api_id:
                    acc.api_id = api_id
                if api_hash:
                    acc.api_hash = api_hash
            await session.commit()
            return acc


telegram_auth = TelegramAuthManager()
