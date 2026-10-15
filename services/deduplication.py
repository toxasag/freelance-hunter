import re
from typing import Tuple, Dict, Any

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
