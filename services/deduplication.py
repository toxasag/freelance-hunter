import re
import hashlib
from typing import Tuple, Dict, Any, Optional

# Паттерны каналов-бирж и ботов-прокладок, уводящих трафик
SCAM_PROCLADKA_PATTERNS = [
    r"перейдите\s+(?:в|по|на)\s+(?:бота|ссылке|ссылку|канал|сайт)",
    r"для\s+отклика\s+(?:перейдите|напишите\s+боту)",
    r"откликнуться\s+(?:в\s+боте|через\s+бота)",
    r"наша\s+биржа\s+фриланса",
    r"t\.me\/(?:[a-zA-Z0-9_]+bot\?start=[a-zA-Z0-9_-]+)",
    r"подпишитесь\s+на\s+(?:канал|резерв)",
    r"вакансия\s+переехала\s+в",
    r"работа\s+только\s+для\s+подписчиков\s+бота",
    r"(?:kwork|fl\.ru|freelance\.ru|habr\.freelance|youdo|weblancer)"
]

_scam_regex = re.compile("|".join(SCAM_PROCLADKA_PATTERNS), re.IGNORECASE)

BOT_USERNAME_REGEX = re.compile(r"(?:bot|_bot|robot)$", re.IGNORECASE)

KNOWN_BOT_USERNAMES = {
    "vash_vacansy_bot", "chatkeeperbot", "missrose_bot", "freqrobot", "gram_piarbot",
    "zelenka_post_bot", "combot", "fsub_bot", "traficmaker_subscribebot", "ghclone5bot",
    "chatassist_bot", "morejobs", "scam_bot", "arbitrage_bot_pro", "mari_pro_vakansii_bot",
    "defensy_bot"
}


def is_bot_or_service_username(username: Optional[str]) -> bool:
    """Проверяет, является ли юзернейм ботом или сервисным пересыльщиком."""
    if not username:
        return False
    u = username.lower().strip().lstrip("@")
    if len(u) < 3:
        return True
    if BOT_USERNAME_REGEX.search(u) or u in KNOWN_BOT_USERNAMES:
        return True
    return False


def is_scam_procladka(text: str) -> Tuple[bool, str]:
    """
    Проверяет, является ли пост биржей-прокладкой или спам-воронкой.
    Возвращает (is_scam, matched_reason).
    """
    match = _scam_regex.search(text)
    if match:
        return True, f"Обнаружен паттерн биржи-прокладки: '{match.group(0)}'"
    return False, ""


def clean_message_text(text: str) -> str:
    """Удаляет лишний мусор, множественные переносы и служебные теги."""
    if not text:
        return ""
    text = re.sub(r"[\r\n]{3,}", "\n\n", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return text.strip()


def normalize_text_for_hash(text: str) -> str:
    """Нормализует текст для вычисления отпечатка кросс-канальных дубликатов."""
    if not text:
        return ""
    # Удаляем URL
    t = re.sub(r"https?://\S+", "", text.lower())
    # Удаляем юзернеймы (@handle)
    t = re.sub(r"@[a-zA-Z0-9_]+", "", t)
    # Удаляем любые не буквенно-цифровые символы (пунктуация, смайлы, пробелы)
    t = re.sub(r"[^\w]", "", t)
    # Берем срез очищенного текста
    return t[:250]


def compute_content_hash(text: str) -> str:
    """Вычисляет MD5-хэш нормализованного текста заказа для дедупликации."""
    norm = normalize_text_for_hash(text)
    if len(norm) < 15:
        # Для слишком коротких сообщений хэшируем как есть
        return hashlib.md5(text.strip().encode("utf-8")).hexdigest()
    return hashlib.md5(norm.encode("utf-8")).hexdigest()
