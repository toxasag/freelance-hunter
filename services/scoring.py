import re
from typing import Dict, Any, Optional, Tuple
from services.deduplication import is_scam_procladka, clean_message_text
from services.pitch_generator import generate_pitch


def extract_budget(text: str) -> Tuple[Optional[str], Optional[float]]:
    """
    Извлекает строку бюджета и числовой эквивалент в рублях.
    Примеры: '5000 руб', '5 000 ₽', '45 000 руб', '100$', '50к', '30 000 рублей'.
    """
    # 50к / 50k
    m_k = re.search(r"(\d+)(?:к|k)\b", text, re.IGNORECASE)
    if m_k:
        val = float(m_k.group(1)) * 1000
        return f"{m_k.group(1)}к руб", val

    # Сумма (с возможными пробелами в тысячах: 45 000) + руб/₽/$
    m_rub = re.search(r"(\d[\d\s_]*\d|\d+)\s*(?:руб|рублей|р\b|₽)", text, re.IGNORECASE)
    if m_rub:
        raw_digits = re.sub(r"[\s_]", "", m_rub.group(1))
        if raw_digits.isdigit():
            val = float(raw_digits)
            return f"{int(val)} ₽", val

    m_usd = re.search(r"\$\s*(\d[\d\s_]*\d|\d+)", text) or re.search(r"(\d[\d\s_]*\d|\d+)\s*\$", text)
    if m_usd:
        raw_digits = re.sub(r"[\s_]", "", m_usd.group(1))
        if raw_digits.isdigit():
            val = float(raw_digits) * 95.0
            return f"${int(float(raw_digits))}", val

    if any(k in text.lower() for k in ["договорная", "по договоренности", "обсудим"]):
        return "Договорная", None

    return None, None


def evaluate_order(raw_text: str, source_channel: str = "@freelance_feed") -> Dict[str, Any]:
    """
    Основной аналитический пайплайн скоринга (0-100).
    Возвращает словарь с оценкой, статусом, причинами и готовым питчем.
    """
    clean_text = clean_message_text(raw_text)
    lower = clean_text.lower()
    
    # 1. Проверка на спам-биржи и каналы-прокладки
    is_scam, scam_reason = is_scam_procladka(clean_text)
    if is_scam:
        return {
            "score": 0,
            "status": "SCAM_PROCLADKA",
            "score_reason": scam_reason,
            "budget_raw": None,
            "budget_rub": None,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 2. Извлечение бюджета
    budget_raw, budget_rub = extract_budget(clean_text)

    # 3. Анализ стека и категории
    is_python_related = any(k in lower for k in ["python", "пайтон", "питон", "telethon", "fastapi", "django", "парсер", "бот", "ai", "сбор", "скрипт", "скрейп"])
    is_design_or_copy = any(k in lower for k in [
        "копирайт", "дизайн карточек", "набор текста", "курсов", "диплом", "рерайт",
        "реферат", "эссе", "контрольн", "студент", "сессия", "сочинение"
    ])
    
    # Высокосложные проекты
    is_highload_complex = any(k in lower for k in [
        "аналог telegram", "клон telegram", "копию telegram",
        "аналог телеграм", "свою соцсеть", "свой мессенджер",
        "маркетплейс с нуля", "erp систему"
    ])

    score = 50
    reasons = []
    is_underpriced = False

    # Нецелевой заказ (текст, дизайн, курсовые)
    if is_design_or_copy and not is_python_related:
        score = 10
        reasons.append("Не наш профиль (копирайтинг / дизайн / курсовые)")
        return {
            "score": score,
            "status": "REJECTED",
            "score_reason": "; ".join(reasons),
            "budget_raw": budget_raw,
            "budget_rub": budget_rub,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 4. Детект неадекватных/нищебродских заказов («аналог Telegram за 5000 рублей»)
    if is_highload_complex and (budget_rub is not None and budget_rub <= 15000):
        score = 25
        is_underpriced = True
        display_budget = budget_raw if budget_raw else f"{int(budget_rub)} ₽"
        reasons.append(f"Неадекватный бюджет: комплексная платформа за {display_budget}")
    elif is_highload_complex and (budget_rub is None or budget_rub <= 30000):
        score = 30
        is_underpriced = True
        reasons.append("Сложная архитектура мессенджера/соцсети при сомнительном чеке")
    elif budget_rub is not None and budget_rub < 1500 and is_python_related:
        score = 28
        is_underpriced = True
        reasons.append(f"Крайне низкий чек для разработки ({int(budget_rub)} ₽)")
    elif is_python_related:
        score = 75
        reasons.append("Целевой стек разработки (Python / Bots / Scraping)")
        if budget_rub and budget_rub >= 20000:
            score += 15
            reasons.append(f"Отличный бюджет ({int(budget_rub)} ₽)")
        elif budget_raw == "Договорная":
            score += 5
            reasons.append("Гибкий бюджет (по договоренности)")
    else:
        score = 45
        reasons.append("Общая разработка без детального стека")

    score = max(0, min(100, score))

    # Логика утверждения:
    # Заказы со скорингом 20-79 (включая неадекватный бюджет) СТРОГО идут на утверждение фаундеру
    requires_approval = (20 <= score < 80) or is_underpriced
    status = "PENDING_APPROVAL" if requires_approval else ("APPROVED" if score >= 80 else "REJECTED")

    # Формируем питч
    proposed_pitch = generate_pitch(
        clean_text,
        score=score,
        budget_raw=budget_raw,
        is_underpriced=is_underpriced
    )

    return {
        "score": score,
        "status": status,
        "score_reason": "; ".join(reasons) if reasons else "Базовый скоринг",
        "budget_raw": budget_raw,
        "budget_rub": budget_rub,
        "is_underpriced": is_underpriced,
        "requires_approval": requires_approval,
        "clean_text": clean_text,
        "proposed_pitch": proposed_pitch
    }
