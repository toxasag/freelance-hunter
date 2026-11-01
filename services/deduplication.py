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

BOT_USERNAME_REGEX = re.compile(r"(?:_bot|bot|robot|moderator|helper)$", re.IGNORECASE)

KNOWN_BOT_USERNAMES = {
    "vash_vacansy_bot", "chatkeeperbot", "missrose_bot", "freqrobot", "gram_piarbot",
    "zelenka_post_bot", "combot", "fsub_bot", "traficmaker_subscribebot", "ghclone5bot",
    "chatassist_bot", "morejobs", "scam_bot", "arbitrage_bot_pro", "mari_pro_vakansii_bot",
    "defensy_bot", "creepermoderatorbot", "botsbaseru", "autoposb", "autopost",
    "getclient_tg_bot", "no_scam_warn", "belbott1", "exchanger_bots", "digitaltenderbot"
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


def normalize_text_for_hash(text: str, contact: Optional[str] = None) -> str:
    """
    Нормализует текст для вычисления отпечатка кросс-канальных дубликатов.
    ВАЖНО: Контакт заказчика учитывается в хэше, чтобы объявления от разных
    заказчиков со схожим текстом никогда не считались дубликатами друг друга!
    """
    if not text:
        return ""
    # Удаляем URL (ссылки могут содержать разные трекинг-метки)
    t = re.sub(r"https?://\S+", "", text.lower())
    # Удаляем технические подписи сервисов авторассылок и ботов
    t = re.sub(r"(?:отправлено|рассылка|передано|постинг|опубликовано)\s+(?:через|с\s+помощью)\s+@?[a-zA-Z0-9_]+", "", t, flags=re.IGNORECASE)
    # Удаляем любые не буквенно-цифровые символы (пунктуация, смайлы, пробелы)
    t = re.sub(r"[^\w@]", "", t)
    base = t[:250]
    if contact:
        c_clean = contact.lower().strip().lstrip("@")
        return f"{c_clean}:{base}"
    return base


def compute_content_hash(text: str, contact: Optional[str] = None) -> str:
    """Вычисляет MD5-хэш с учетом контакта заказчика для безопасной дедупликации."""
    norm = normalize_text_for_hash(text, contact=contact)
    if len(norm) < 15:
        raw = f"{contact or ''}:{text.strip()}"
        return hashlib.md5(raw.encode("utf-8")).hexdigest()
    return hashlib.md5(norm.encode("utf-8")).hexdigest()
