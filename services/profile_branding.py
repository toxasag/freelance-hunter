import os
import re
import json
import random
import asyncio
import logging
import subprocess
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List
from sqlalchemy import select
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.account import UpdateProfileRequest
from telethon.tl.functions.photos import UploadProfilePhotoRequest
from telethon.tl.functions.stories import CanSendStoryRequest, SendStoryRequest
from telethon.tl.types import (
    DocumentAttributeVideo,
    InputMediaUploadedDocument,
    InputMediaUploadedPhoto,
    InputPrivacyValueAllowAll
)
from telethon.errors import FloodWaitError, RpcCallFailError

from config import settings
from database.connection import get_db_session
from database.models import TelegramAccount, SystemSetting, decrypt_session
from services.telegram_auth import CLIENT_DEVICE_PARAMS

logger = logging.getLogger(__name__)

STATIC_PROFILES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web", "static", "profile_templates")
DEFAULT_AVATAR_PATH = os.path.join(STATIC_PROFILES_DIR, "outreach_avatar.jpg")
STORIES_DIR = os.path.join(STATIC_PROFILES_DIR, "stories")
os.makedirs(STORIES_DIR, exist_ok=True)

DEFAULT_BRANDING_TEMPLATE = {
    "first_name": "Артем",
    "last_name": "",
    "about": "Разработка Telegram-ботов, парсеров и веб-сервисов на Python. Пишите в ЛС",
    "has_avatar": False,
    "avatar_path": DEFAULT_AVATAR_PATH,
    "avatar_url": "/static/profile_templates/outreach_avatar.jpg",
    "story_text": "",
    "video_stories": [],
    "auto_apply_on_add": True
}


def get_video_metadata(filepath: str) -> Dict[str, Any]:
    """Извлекает длительность, ширину и высоту видео через ffprobe."""
    duration = 15.0
    w = 720
    h = 1280
    try:
        cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", filepath]
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=5)
        if res.returncode == 0:
            data = json.loads(res.stdout.decode("utf-8"))
            duration = float(data.get("format", {}).get("duration", 15.0))
            for s in data.get("streams", []):
                if s.get("codec_type") == "video":
                    w = int(s.get("width", 720))
                    h = int(s.get("height", 1280))
                    break
    except Exception as e:
        logger.debug(f"ffprobe metadata extraction fallback: {e}")
    return {"duration": round(duration, 1), "width": w, "height": h}


def generate_video_thumbnail(video_path: str, thumb_path: str) -> bool:
    """Создает превью-картинку из 1-й секунды видео через ffmpeg."""
    try:
        cmd = ["ffmpeg", "-y", "-ss", "00:00:01", "-i", video_path, "-vframes", "1", "-q:v", "2", thumb_path]
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        return res.returncode == 0 and os.path.exists(thumb_path)
    except Exception as e:
        logger.debug(f"ffmpeg thumbnail generation fallback: {e}")
        return False


def save_video_story_file(file_bytes: bytes, filename: str, caption: str = "") -> Dict[str, Any]:
    """Сохраняет загруженное видео сторис, извлекает метаданные и генерирует превью."""
    os.makedirs(STORIES_DIR, exist_ok=True)
    ts = int(datetime.now(timezone.utc).timestamp())
    clean_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", filename)
    unique_id = f"story_{ts}_{clean_name}"
    file_path = os.path.join(STORIES_DIR, unique_id)

    with open(file_path, "wb") as f:
        f.write(file_bytes)

    thumb_name = f"{unique_id}_thumb.jpg"
    thumb_path = os.path.join(STORIES_DIR, thumb_name)
    has_thumb = generate_video_thumbnail(file_path, thumb_path)

    meta = get_video_metadata(file_path)
    size_mb = round(len(file_bytes) / (1024 * 1024), 2)

    story_item = {
        "id": unique_id,
        "filename": filename,
        "url": f"/static/profile_templates/stories/{unique_id}",
        "path": file_path,
        "thumb_url": f"/static/profile_templates/stories/{thumb_name}" if has_thumb else None,
        "caption": caption.strip(),
        "duration": meta["duration"],
        "width": meta["width"],
        "height": meta["height"],
        "size_mb": size_mb,
        "created_at": datetime.now(timezone.utc).isoformat()
    }
    return story_item


def delete_video_story_file(story_id: str) -> bool:
    """Удаляет файл видео и превью сторис с диска."""
    target_file = os.path.join(STORIES_DIR, story_id)
    thumb_file = os.path.join(STORIES_DIR, f"{story_id}_thumb.jpg")
    deleted = False
    if os.path.exists(target_file):
        try:
            os.remove(target_file)
            deleted = True
        except Exception:
            pass
    if os.path.exists(thumb_file):
        try:
            os.remove(thumb_file)
        except Exception:
            pass
    return deleted


async def get_branding_template() -> Dict[str, Any]:
    """Возвращает сохраненный шаблон оформления OUTREACH аккаунтов."""
    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "outreach_profile_template")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting and setting.value:
            try:
                data = json.loads(setting.value)
                tpl = dict(DEFAULT_BRANDING_TEMPLATE)
                tpl.update(data)
                tpl["has_avatar"] = os.path.exists(DEFAULT_AVATAR_PATH)
                
                # Фильтруем сторис, оставляя только существующие на диске файлы
                valid_stories = []
                for s in tpl.get("video_stories", []):
                    s_path = s.get("path")
                    if s_path and os.path.exists(s_path):
                        valid_stories.append(s)
                tpl["video_stories"] = valid_stories
                return tpl
            except Exception:
                pass

    tpl = dict(DEFAULT_BRANDING_TEMPLATE)
    tpl["has_avatar"] = os.path.exists(DEFAULT_AVATAR_PATH)
    return tpl


async def save_branding_template(data: Dict[str, Any]) -> Dict[str, Any]:
    """Сохраняет шаблон оформления OUTREACH аккаунтов."""
    current = await get_branding_template()
    current.update({
        "first_name": data.get("first_name", current.get("first_name", "")).strip(),
        "last_name": data.get("last_name", current.get("last_name", "")).strip(),
        "about": data.get("about", current.get("about", ""))[:70].strip(),
        "story_text": data.get("story_text", current.get("story_text", "")).strip(),
        "auto_apply_on_add": bool(data.get("auto_apply_on_add", current.get("auto_apply_on_add", True)))
    })
    if "video_stories" in data and isinstance(data["video_stories"], list):
        current["video_stories"] = data["video_stories"]
    current["has_avatar"] = os.path.exists(DEFAULT_AVATAR_PATH)

    async with get_db_session() as session:
        stmt = select(SystemSetting).where(SystemSetting.key == "outreach_profile_template")
        res = await session.execute(stmt)
        setting = res.scalars().first()
        if setting:
            setting.value = json.dumps(current, ensure_ascii=False)
            setting.updated_at = datetime.now(timezone.utc)
        else:
            setting = SystemSetting(
                key="outreach_profile_template",
                value=json.dumps(current, ensure_ascii=False)
            )
            session.add(setting)
        await session.commit()

    return current


def save_avatar_image(file_bytes: bytes) -> str:
    """Сохраняет загруженное изображение аватарки в папку шаблона."""
    os.makedirs(STATIC_PROFILES_DIR, exist_ok=True)
    with open(DEFAULT_AVATAR_PATH, "wb") as f:
        f.write(file_bytes)
    return "/static/profile_templates/outreach_avatar.jpg"


async def apply_branding_to_account(account_id: int) -> Dict[str, Any]:
    """
    Применяет единый шаблон оформления к конкретному аккаунту Telegram через Telethon:
    - Смена имени (first_name, last_name)
    - Смена описания (about/bio до 70 символов)
    - Загрузка аватарки (если сохранена)
    - Публикация загруженных видео-Stories (с учетом лимитов и Telegram Premium)
    """
    template = await get_branding_template()

    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(TelegramAccount.id == account_id)
        res = await session.execute(stmt)
        account = res.scalars().first()
        if not account:
            return {"success": False, "error": f"Аккаунт #{account_id} не найден"}

        raw_session = decrypt_session(account.encrypted_session) if account.encrypted_session else ""
        if not raw_session:
            return {"success": False, "error": f"Сессия аккаунта #{account_id} пуста"}

        is_mock = not raw_session or "dummy" in raw_session or "mock" in raw_session or (account.phone and account.phone.startswith(("+7999", "+user_")))
        if is_mock:
            # Для тестовых аккаунтов симулируем успех
            account.username = account.username or f"outreach_{account.id}"
            await session.commit()
            return {
                "success": True,
                "account_id": account.id,
                "phone": account.phone,
                "message": "Оформление профиля и Stories успешно обновлено (режим эмуляции)"
            }

        chosen_api_id = account.api_id or settings.telegram_api_id
        chosen_api_hash = account.api_hash or settings.telegram_api_hash

    # Выполняем реальное обновление через Telethon под замком сессии
    from services.channel_manager import get_account_lock
    async with get_account_lock(account_id):
        client = TelegramClient(StringSession(raw_session), chosen_api_id, chosen_api_hash, **CLIENT_DEVICE_PARAMS)
        await client.connect()
        try:
            # 1. Обновляем Имя, Фамилию и Bio
            first_name = template.get("first_name") or "Артем"
            last_name = template.get("last_name") or ""
            about = (template.get("about") or "")[:70]

            await client(UpdateProfileRequest(
                first_name=first_name,
                last_name=last_name,
                about=about
            ))

            avatar_updated = False
            # 2. Обновляем аватарку, если файл загружен
            if os.path.exists(DEFAULT_AVATAR_PATH) and os.path.getsize(DEFAULT_AVATAR_PATH) > 0:
                try:
                    file_handle = await client.upload_file(DEFAULT_AVATAR_PATH)
                    await client(UploadProfilePhotoRequest(file=file_handle))
                    avatar_updated = True
                except Exception as e_photo:
                    logger.warning(f"Ошибка загрузки фото профиля на аккаунт #{account_id}: {e_photo}")

            # 3. Публикация Stories (поддержка нескольких видео сторис)
            story_notes = []
            video_stories = template.get("video_stories", [])
            if video_stories:
                try:
                    can_send = True
                    try:
                        can_check = await client(CanSendStoryRequest(peer="me"))
                        if hasattr(can_check, "count_remains"):
                            can_send = can_check.count_remains > 0
                    except Exception as e_can:
                        can_send = False
                        story_notes.append("для Stories на аккаунте требуется Telegram Premium")

                    if can_send:
                        published_count = 0
                        for s in video_stories:
                            s_path = s.get("path")
                            if not s_path or not os.path.exists(s_path):
                                continue

                            caption = (s.get("caption") or "").strip() or None
                            duration = float(s.get("duration") or 15.0)
                            w = int(s.get("width") or 720)
                            h = int(s.get("height") or 1280)

                            file_handle = await client.upload_file(s_path)
                            ext = os.path.splitext(s_path)[1].lower()
                            if ext in [".jpg", ".jpeg", ".png", ".webp"]:
                                media = InputMediaUploadedPhoto(file=file_handle)
                            else:
                                media = InputMediaUploadedDocument(
                                    file=file_handle,
                                    mime_type="video/mp4",
                                    attributes=[DocumentAttributeVideo(
                                        duration=duration,
                                        w=w,
                                        h=h,
                                        supports_streaming=True
                                    )]
                                )

                            req = SendStoryRequest(
                                peer="me",
                                media=media,
                                privacy_rules=[InputPrivacyValueAllowAll()],
                                pinned=True,
                                caption=caption,
                                random_id=random.randint(-2**63, 2**63 - 1),
                                period=86400
                            )
                            await client(req)
                            published_count += 1
                            await asyncio.sleep(1.5)  # Защитная задержка между отправками сторис

                        if published_count > 0:
                            story_notes.append(f"Опубликовано видео-сторис: {published_count}")
                        else:
                            story_notes.append("Лимит публикации сторис исчерпан")
                except Exception as e_st:
                    err_st = str(e_st)
                    if "PREMIUM" in err_st.upper() or "BOOST" in err_st.upper() or "FORBIDDEN" in err_st.upper():
                        story_notes.append("для Stories требуется Telegram Premium")
                    else:
                        story_notes.append(f"Stories: {err_st}")
                        logger.warning(f"Stories error for account #{account_id}: {err_st}")
            elif template.get("story_text"):
                # Текстовый статус
                try:
                    can_story = await client(CanSendStoryRequest(peer="me"))
                    if can_story:
                        story_notes.append("Stories доступна")
                except Exception:
                    story_notes.append("для Stories требуется Telegram Premium")

            # Получаем свежие данные пользователя (username и имя)
            me = await client.get_me()
            async with get_db_session() as session:
                stmt_acc = select(TelegramAccount).where(TelegramAccount.id == account_id)
                acc_obj = (await session.execute(stmt_acc)).scalars().first()
                if acc_obj and me:
                    if me.username:
                        acc_obj.username = me.username
                await session.commit()

            msg = f"Профиль оформлен: {first_name} {last_name} | Bio: «{about}»"
            if avatar_updated:
                msg += " | Аватарка установлена"
            if story_notes:
                msg += f" | ({', '.join(story_notes)})"

            logger.info(f"✅ Аккаунт #{account_id} ({account.phone}): {msg}")
            return {
                "success": True,
                "account_id": account_id,
                "phone": account.phone,
                "message": msg
            }

        except FloodWaitError as fe:
            return {"success": False, "error": f"FloodWait: необходимо подождать {fe.seconds}с"}
        except RpcCallFailError as re:
            return {"success": False, "error": f"Telegram RPC ошибка: {re}"}
        except Exception as e:
            logger.error(f"Ошибка оформления аккаунта #{account_id}: {e}")
            return {"success": False, "error": str(e)}
        finally:
            await client.disconnect()


async def apply_branding_to_all_outreach() -> Dict[str, Any]:
    """
    Применяет текущий шаблон оформления ко ВСЕМ аккаунтам с ролью OUTREACH.
    """
    async with get_db_session() as session:
        stmt = select(TelegramAccount).where(
            TelegramAccount.role == "OUTREACH",
            TelegramAccount.status == "ACTIVE"
        )
        res = await session.execute(stmt)
        accounts = res.scalars().all()
        acc_ids = [a.id for a in accounts]

    if not acc_ids:
        return {
            "success": False,
            "total": 0,
            "updated": 0,
            "message": "Нет активных аккаунтов с ролью OUTREACH. Подключите аккаунты или переключите роль на OUTREACH в списке аккаунтов."
        }

    results = []
    success_count = 0
    for acc_id in acc_ids:
        res = await apply_branding_to_account(acc_id)
        results.append(res)
        if res.get("success"):
            success_count += 1
        await asyncio.sleep(2)  # Безопасная пауза между аккаунтами

    return {
        "success": success_count > 0,
        "total": len(acc_ids),
        "updated": success_count,
        "results": results,
        "message": f"Шаблон успешно применен к {success_count} из {len(acc_ids)} OUTREACH аккаунтов."
    }
