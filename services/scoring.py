import re
from typing import Dict, Any, Optional, Tuple
from config import settings
from services.deduplication import is_scam_procladka, clean_message_text
from services.pitch_generator import generate_pitch


def classify_market_niche(text: str) -> str:
    """
    Автоматическая точная классификация ниши / категории рынка по тексту вакансии.
    Использует границы слов, чтобы избежать ложных срабатываний (робота != бот, суббота != бот).
    """
    if not text:
        return "Не определена"
    t = text.lower()

    # 1. Сбор данных / Парсинг
    if any(k in t for k in ["парс", "скрейп", "scraping", "сбор данных", "краулер", "выгрузк"]):
        return "Парсинг & Данные"

    # 2. Telegram боты и Чат-боты (с защитой от слов работа/робота/суббота)
    bot_pattern = re.compile(
        r"(?<![а-яa-z0-9_])(бот|бота|боту|ботом|боте|боты|ботов|ботам|ботами|ботах|bot|bots)(?![а-яa-z0-9_])",
        re.IGNORECASE
    )
    if any(k in t for k in ["телеграм бот", "telegram бот", "tg bot", "тг бот", "aiogram", "telethon", "pyrogram", "чат-бот", "чат бот", "создать бота", "написать бота"]) or (bot_pattern.search(t) and any(k in t for k in ["тг", "tg", "telegram", "телеграм", "чат", "разработ", "написа", "созда", "скрипт", "автопост"])):
        return "Telegram Боты"

    # 3. Python & Backend
    if any(k in t for k in ["python", "пайтон", "питон", "fastapi", "django", "flask", "бэкенд", "backend", "fast api", "баз[аы] данных", "sql", "postgresql", "node.js"]):
        return "Python & Backend"

    # 4. Frontend & Web
    if any(k in t for k in ["frontend", "фронтенд", "react", "vue", "next.js", "верстк", "html", "css", "веб-сайт", "лендинг", "fullstack", "full stack", "веб-разработ", "tilda", "тильд", "wordpress", "вордпресс"]):
        return "Frontend & Web"

    # 5. Mobile Dev
    if any(k in t for k in ["flutter", "react native", "ios", "android", "мобильн", "swift", "kotlin", "app store", "google play"]):
        return "Mobile Dev"

    # 6. Дизайн & UI/UX
    if any(k in t for k in ["figma", "ui/ux", "ux/ui", "интерфейс", "прототип", "веб-дизайн", "редизайн"]) or (any(k in t for k in ["дизайн", "баннер", "логотип"]) and not any(k in t for k in ["дизайн карточек", "карточки товара", "инфографик"])):
        return "Дизайн & UI/UX"

    # 7. Маркетинг & Трафик
    if any(k in t for k in ["маркетинг", "smm", "трафик", "таргет", "реклам", "seo", "арбитраж"]):
        return "Маркетинг & Трафик"

    # 8. Боты общего плана (если слово бот стоит отдельно и не является частью другого слова)
    if bot_pattern.search(t):
        return "Telegram Боты"

    # 9. Копирайтинг & Тексты
    if any(k in t for k in ["копирайт", "рерайт", "стать", "текст"]):
        return "Копирайтинг"

    return "Не определена"


def extract_order_contact(
    author_username: Optional[str],
    text: str,
    lead_contact: Optional[str] = None,
    source_channel: str = ""
) -> Optional[str]:
    """
    Точно и надежно извлекает прямой контакт заказчика:
    1. Ищет контекстные маркеры в тексте (отклик, писать в лс, связь, контакт, тг, tg, telegram, резюме)
    2. Исключает ботов (_bot, bot), каналы и служебные аккаунты
    3. Использует author_username ТОЛЬКО если это реальный пользователь (не бот)
    """
    from services.deduplication import is_bot_or_service_username

    if lead_contact and lead_contact.strip() and not is_bot_or_service_username(lead_contact):
        return lead_contact.strip()

    def is_valid_candidate(u: str) -> bool:
        if not u:
            return False
        clean_u = u.strip().lstrip("@")
        if len(clean_u) < 3 or len(clean_u) > 32:
            return False
        if is_bot_or_service_username(clean_u):
            return False
        if source_channel and clean_u.lower() == source_channel.strip().lower().lstrip("@"):
            return False
        return True

    if text:
        # 1. Поиск по явным маркерам связи
        marker_patterns = [
            r"(?:отклик[а-я]*|пишите|писать|написать|связь|контакт[а-я]*|в\s+лс|в\s+личку|личк[аеу]|тг|tg|telegram|резюме|менеджер|hr|обращаться)\s*[:—–\-]?\s*(?:в\s+лс\s*|в\s+тг\s*)?(?:@|https?:\/\/t\.me\/)([a-zA-Z0-9_]{4,32})",
            r"(?:@|https?:\/\/t\.me\/)([a-zA-Z0-9_]{4,32})\s*[:—–\-]?\s*(?:для\s+отклика|для\s+связи|лс|пишите)"
        ]
        for p in marker_patterns:
            m = re.search(p, text, re.IGNORECASE)
            if m and is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

        # 2. Поиск любой ссылки t.me/username, не являющейся ботом
        for m in re.finditer(r"t\.me\/([a-zA-Z0-9_]{4,32})", text, re.IGNORECASE):
            if is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

        # 3. Поиск любого юзернейма @username в тексте (не бот)
        for m in re.finditer(r"@([a-zA-Z0-9_]{4,32})", text):
            if is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

    # 4. Фоллбек на author_username ТОЛЬКО если автор не является ботом
    if author_username and is_valid_candidate(author_username):
        return "@" + author_username.strip().lstrip("@")

    return None


def compute_order_stage(order_dict_or_obj: Any) -> str:
    """
    Вычисляет этап воронки для заказа:
    - replied: клиент ответил (или статус лида ANSWERED / REPLIED / MEETING_BOOKED)
    - sent: отправлен питч в ЛС (SENT или OUTREACH_FAILED)
    - spam: спам / биржи-прокладки / отклонен (SCAM_PROCLADKA, REJECTED)
    - qualified: отобранные целевые заказы (APPROVED, QUALIFIED или score >= 70 с контактом и нишей)
    - review: заказы с сомнением (NEEDS_REVIEW, BORDERLINE, score < 70, нет ниши или контакта)
    - new: новые входящие заказы
    """
    if isinstance(order_dict_or_obj, dict):
        d = order_dict_or_obj
        status = d.get("status")
        score = d.get("score") or 0
        niche = d.get("market_niche") or "Не определена"
        contact = d.get("lead_contact")
        client_replied = d.get("client_replied")
        lead_status = d.get("lead_status")
    else:
        status = getattr(order_dict_or_obj, "status", None)
        score = getattr(order_dict_or_obj, "score", 0) or 0
        niche = getattr(order_dict_or_obj, "market_niche", None) or "Не определена"
        contact = getattr(order_dict_or_obj, "lead_contact", None)
        client_replied = getattr(order_dict_or_obj, "client_replied", False)
        lead_status = getattr(order_dict_or_obj, "lead_status", None)

    if client_replied or (lead_status and lead_status in ["ANSWERED", "REPLIED", "MEETING_BOOKED", "DIALOG"]):
        return "replied"
    if status in ["SENT", "OUTREACH_FAILED"]:
        return "sent"
    if status in ["SCAM_PROCLADKA", "REJECTED"]:
        return "spam"
    if status in ["APPROVED", "QUALIFIED"]:
        return "qualified"
    if status in ["NEEDS_REVIEW", "BORDERLINE"]:
        return "review"
    if status in ["NEW", "DETECTED"]:
        return "new"

    # Авто-квалификация для неразобранных / исторических заказов:
    if score >= 70 and contact and niche != "Не определена":
        return "qualified"
    elif niche == "Не определена" or score < 70 or not contact:
        return "review"
    else:
        return "new"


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
            "market_niche": "Спам / Прокладка",
            "budget_raw": None,
            "budget_rub": None,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 2. Извлечение бюджета
    budget_raw, budget_rub = extract_budget(clean_text)

    # 3. Анализ ниши
    market_niche = classify_market_niche(clean_text)

    # 4. Проверка на намерения заказа/вакансии (отсеиваем игровой чат-флуд и пустую болтовню)
    has_order_intent = any(k in lower for k in [
        "ищу", "ищем", "нужен", "нужна", "нужны", "нужно", "требует", "ваканси", "заказ", "проект",
        "разработ", "сделать", "написать", "бот", "сайт", "тз", "оплат", "бюджет", "отклик",
        "работа", "робота", "hiring", "looking for", "job", "remote"
    ])
    if (len(clean_text) < 25 and not has_order_intent) or (not has_order_intent and market_niche == "Не определена" and not budget_raw):
        return {
            "score": 0,
            "status": "CHAT_CHATTER",
            "score_reason": "Разговорный чат-флуд / нет признаков вакансии или заказа",
            "market_niche": "Не определена",
            "budget_raw": None,
            "budget_rub": None,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 5. Отсев непрофильного мусора (студенческие домашки, нелегальщина, физический труд, аренда жилья)
    is_illegal = any(k in lower for k in [
        "водительск", "прав а", "права рф", "курьер наличных", "дроп", "обнал", "куплю тинькофф",
        "куплю райф", "куплю альфа", "куплю карты", "18+ дроп"
    ])
    is_student_homework = any(k in lower for k in [
        "курсов", "диплом", "реферат", "эссе", "контрольн", "студент", "сессия", "сочинение", "домашка", "лабораторн"
    ])
    is_manual_labor = any(k in lower for k in [
        "уборка", "клининг", "прибиральниц", "грузчик", "разнорабоч", "фасовщи", "упаковщи", "склад", "ранер", "посудомой"
    ])
    is_housing_rental = any(k in lower for k in [
        "аренда квартир", "сдам квартир", "сниму квартир", "сдам комнат", "сниму комнат",
        "койко мест", "kvartira", "хона берилади", "топширилади", "жилье", "посуточно",
        "комната топширилади", "квартира kerak", "ayol kishiga kvartira", "икки хонали", "квартира", "комнату"
    ])

    if is_illegal or is_student_homework or is_manual_labor or is_housing_rental:
        reason_desc = (
            "Нелегальные услуги / дропы" if is_illegal else (
                "Студенческие работы / рефераты" if is_student_homework else (
                    "Аренда жилья / бытовые объявления" if is_housing_rental else "Неквалифицированный / физический труд"
                )
            )
        )
        return {
            "score": 10,
            "status": "REJECTED",
            "score_reason": f"Не наш профиль ({reason_desc})",
            "market_niche": market_niche,
            "budget_raw": budget_raw,
            "budget_rub": budget_rub,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # Высокосложные проекты
    is_highload_complex = any(k in lower for k in [
        "аналог telegram", "клон telegram", "копию telegram",
        "аналог телеграм", "свою соцсеть", "свой мессенджер",
        "маркетплейс с нуля", "erp систему"
    ])

    score = 50
    reasons = []
    is_underpriced = False

    # 6. Анализ бюджета и скоринг по нишам
    # Целевой стек: Telegram Боты, Python & Backend, Парсинг & Данные, Frontend & Web, Mobile Dev
    is_tech_niche = market_niche in [
        "Telegram Боты", "Python & Backend", "Парсинг & Данные", "Frontend & Web", "Mobile Dev"
    ]

    if is_highload_complex and (budget_rub is not None and budget_rub <= 15000):
        score = 65
        is_underpriced = True
        display_budget = budget_raw if budget_raw else f"{int(budget_rub)} ₽"
        reasons.append(f"Комплексная задача ({display_budget}) — предложить поэтапный MVP в диалоге")
    elif is_highload_complex and (budget_rub is None or budget_rub <= 30000):
        score = 70
        is_underpriced = True
        reasons.append("Сложная архитектура — обсудить детали ТЗ и разбить на спринты")
    elif is_tech_niche:
        score = 80
        reasons.append(f"Целевая ниша разработки ({market_niche})")
        if budget_rub and budget_rub >= 20000:
            score += 15
            reasons.append(f"Отличный бюджет ({int(budget_rub)} ₽)")
        elif budget_raw == "Договорная":
            score += 5
            reasons.append("Гибкий бюджет (по договоренности)")
        elif budget_rub and budget_rub < 3000:
            score = 70
            is_underpriced = True
            reasons.append(f"Стартовый бюджет ({int(budget_rub)} ₽) — повод для первого касания и апселла")
    elif market_niche == "Дизайн & UI/UX":
        score = 75
        reasons.append("Дизайн интерфейсов & UI/UX")
        if budget_rub and budget_rub >= 20000:
            score += 10
            reasons.append(f"Хороший бюджет ({int(budget_rub)} ₽)")
    elif market_niche == "Маркетинг & Трафик":
        score = 65
        reasons.append("Маркетинг & Трафик")
    elif market_niche == "Копирайтинг":
        score = 50
        reasons.append("Копирайтинг / Тексты")
    else:
        score = 60
        reasons.append("Общая разработка без детального стека (уточнить задачу в ЛС)")

    score = max(0, min(100, score))

    # Логика утверждения:
    # Заказы со скорингом 20-79 (включая неадекватный бюджет) СТРОГО идут на утверждение фаундеру
    requires_approval = (20 <= score < 80) or is_underpriced
    status = "PENDING_APPROVAL" if requires_approval else ("APPROVED" if score >= 80 else "REJECTED")

    # Формируем питч только если явно включена генерация в настройках
    proposed_pitch = None
    if getattr(settings, "generate_pitches", False):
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
        "market_niche": market_niche,
        "budget_raw": budget_raw,
        "budget_rub": budget_rub,
        "is_underpriced": is_underpriced,
        "requires_approval": requires_approval,
        "clean_text": clean_text,
        "proposed_pitch": proposed_pitch
    }
