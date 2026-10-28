import re
import unicodedata
from typing import Dict, Any, Optional, Tuple
from config import settings
from services.deduplication import is_scam_procladka, clean_message_text
from services.pitch_generator import generate_pitch


def normalize_text(text: str) -> str:
    """
    Нормализует Unicode (NFKC) для устранения шрифтовых трюков спамеров
    (математические жирные шрифты, псевдо-капс, греческие/латинские гомоглифы).
    """
    if not text:
        return ""
    norm = unicodedata.normalize("NFKC", text)
    norm = (
        norm.replace("ᴍ", "m")
        .replace("ʀ", "r")
        .replace("ᴏ", "o")
        .replace("ʙ", "b")
        .replace("ᴛ", "t")
        .replace("ᴄ", "c")
        .replace("ʏ", "y")
        .replace("ᴘ", "p")
    )
    # Заменяем греческие гомоглифы (часто используются спамерами адалта и скама: κ, ρ, π, τ)
    greek_trans = str.maketrans({
        "κ": "к", "Κ": "К",
        "ρ": "р", "Ρ": "Р",
        "π": "п", "Π": "П",
        "τ": "т", "Τ": "Т",
        "ν": "v", "Ν": "N"
    })
    return norm.translate(greek_trans)


# Паттерны продавцов, спамеров, предложений услуг исполнителей и серого рынка (НЕ заказчики)
SELLER_AND_SPAM_PATTERNS = [
    # 1. Продажа подписок, цифровых товаров, софта
    (
        r"(?:the\s+ultimate\s+digital\s+deals|claude\s+ai|chatgpt\s+plus|openai\s+chatgpt|spotify\s+premium|youtube\s+premium|discord\s+nitro|github\s+copilot)",
        "Продажа подписок / аккаунтов (Digital Deals)"
    ),
    (
        r"(?:продажа\s+tg\s+аккаунтов|продажа\s+тг\s+аккаунтов|продажа\s+аккаунтов|купить\s+аккаунт|аккаунт[а-я]*\s+с\s+отлег|session\+json|tdata|физы|авторег[и]?|саморег[и]?)",
        "Продажа Telegram-аккаунтов / сессий"
    ),
    (
        r"(?:верифицированные\s+аккаунты|крипто-биржи\s+okx|аккаунты\s+бирж|купить\s+прокси|прокси\s+с\s+которыми\s+пускает|прокси\s+для\s+парсинга|номер[а-я]*\s+под\s+смс|смс\s+активац)",
        "Продажа аккаунтов / номеров / прокси"
    ),
    (
        r"(?:в\s+наличии.*(?:адалт|групп|доски|базы|аккаунты|подписки))",
        "Продажа баз / досок / аккаунтов"
    ),

    # 2. Спам-рассылки, инвайтинг, продвижение в ТГ
    (
        r"(?:рассылк[а-я]*\s+по\s+чатам|рассылк[а-я]*\s+в\s+лс|рассылк[а-я]*\s+в\s+личные|инвайтинг|инвайт\s+в\s+чат|проспам|продвижение\s+в\s+telegram|продвижение\s+в\s+телеграм|база\s+чатов|размещение\s+вашей\s+рекламы|быстрая\s+рассылка\s+по|vip\s+рассылка|вип\s+рассылка|эффективная\s+рассылка|по\s+тематическим\s+telegram\s+чатам|обучение\s+telegram-рассылкам|бот\s+для\s+рассылки|рассылка\s+че[рp]ез\s+@[a-z0-9_]+|отправлено\s+с\s+помощью\s+@[a-z0-9_]+|реклама\s+в\s+tg-чатах|ручного\s+фарма\s+на\s+reddit)",
        "Спам-рассылка / инвайтинг / продвижение"
    ),

    # 3. Фрилансеры и студии предлагают свои услуги / резюме (НЕ заказчики)
    (
        r"(?:#помогу|#резюме|#могу|#предлагаю_услуги|#обомне|#портфолио)",
        "Резюме / предложение услуг исполнителя"
    ),
    (
        r"(?:ищу\s+клиентов|ищу\s+заказчиков|ищу\s+заказы|ищу\s+работу|ищу\s+подработку|возьму\s+заказ|возьму\s+в\s+работу|готов\s+взять\s+заказ)",
        "Фрилансер ищет клиентов / заказы"
    ),
    (
        r"(?:разрабатываем\s+абсолютно|разрабатываем\s+вс[её]|наша\s+команда\s+разрабатывает|наша\s+студия|мы\s+умеем\s+абсолютно\s+вс[её]|сделаем\s+для\s+вас|разработаю\s+вам|сделаю\s+для\s+вас|предлагаю\s+услуги|оказываю\s+услуги|услуги\s+в\s+telegram\s+за\s+адекватный)",
        "Студия / разработчик предлагает услуги"
    ),
    (
        r"(?:ручные\s+вайтпейджи|лидер\s+на\s+рынке\s+дизайна|целевой\s+трафик\s+из\s+соцсетей|рассчитаем\s+объем\s+под\s+ваш\s+бюджет|почему\s+выбирают\s+именно\s+нас|для\s+постоянных\s+клиентов\s+—\s+индивидуальные)",
        "Предложение услуг / прайс исполнителя"
    ),
    (
        r"(?:я\s+фрилансер|я\s+разработчик|я\s+программист|я\s+дизайнер)\s*,?\s*(?:могу|помогу|пишите|обращайтесь)",
        "Фрилансер предлагает услуги"
    ),
    (
        r"(?:услуги\s+(?:скриптера|разработчика|программиста|дизайнера|ботодела|верстальщика)|разрабатываю\s+(?:проекты|ботов|сайты|приложения|софт)|что\s+могу\s+сделать|работаю\s+индивидуально|если\s+есть\s+идея\s+или\s+тз\s*[-—–]?\s*пишите)",
        "Фрилансер предлагает услуги (разрабатываю/услуги)"
    ),

    # 4. VPN-боты партнерки, казино, слоты
    (
        r"(?:запусти\s+свой\s+vpn-бот|создай\s+собственного\s+vpn-бота|зарабатывай\s+на\s+наценках|dragonplay|volt\s+vpn)",
        "Партнерка VPN-ботов / промо"
    ),
    (
        r"(?:lion\s+casino|казино|casino|вейджер\s*x\d+|бонус\s+за\s+регистрацию|фриспин)",
        "Казино / азартные игры"
    ),

    # 5. Взлом, пробив, скупка карт, дропы, сомнительный ворк, обнал, верификации
    (
        r"(?:выгрузки/взлом|услуги\s+взлома|взлом\s+месенджеров|деанон|пробив|снос\s+аккаунт|снос\s+тг|снос\s+канал|разморозка\s+tg|spamblock\s+tg|метка\s+s[сc]am|снос[а-я]*\s+сессий|мануал\s+мфо|ловля\s+физов)",
        "Услуги взлома / пробива / деанона / снос сессий"
    ),
    (
        r"(?:пушкинск[а-я]*\s+карт|пушкинских|чистые\s+гу\s+без\s+фрода|без\s+фрода|дебет\s+карты|дебетовые\s+карты|куплю\s+через\s+гаранта\s+дебет|скупка\s+карт|скупаю\s+аккаунты|скупаю\s+карты|скупаю\s+ип|нальщик[а-я]*|набирает\s+нальщиков|qr-ип|qr-мерч)",
        "Скупка карт / Пушкинские / дропы / нальщики"
    ),
    (
        r"(?:даю\s+ворк\s+для\s+всех|нет\s+опыта\?\s+набираю\s+команду|работа\s+на\s+авито.*без\s+опыта|размещать\s+объявления\s+по\s+готовым\s+шаблонам|при[её]м[а-я]*\s+денег|залив[а-я]*\s+на\s+карту|refund|рефанд[а-я]*)",
        "Сомнительный ворк / спам на Авито / дропы / заливы / рефанд"
    ),
    (
        r"(?:ozon\s+bank|alfa\s+bank|япэй|юмани.*15\$|под\s+вериф|гос\s+ключ|высокий\s+кредитный\s+рейтинг|yandex\s+сплит|яндекс\s+сплит|password\s+resets|xfinity|comcast|на\s+в[eе]рификацию\s+крипт|криптобирж\s+whitebird|bybit\s+и\s+другие|пройти\s+верификацию|оплата\s+за\s+верификацию)",
        "Серая финансовая схема / дропы / верификации / фишинг"
    ),
    (
        r"(?:рекламные\s+кабинеты\s+со\s+спендом|рекламных\s+кабинетов|рк\s*\|\s*спенд|биллинг\s+на\s+ваш\s+выбор|fbashop)",
        "Продажа рекламных кабинетов / аккаунтов"
    ),

    # 6. Автомодерация, капчи и спам-приветствия в чатах
    (
        r"(?:ссылка\s+удалена|сообщение\s+удалено\s+ботом|это\s+капча|пройдите\s+капчу|способ\s+убедиться,?\s+что\s+вы\s+не\s+бот|подтвердите,?\s+что\s+вы\s+не\s+(?:бот|робот)|выберите\s+ту\s+картинку\s+из\s+списка|добро\s+пожаловать\s+в\s+(?:наш\s+|эту\s+)?(?:чат|группу)|чтобы\s+иметь\s+возможность\s+отправлять\s+сообщения|кликните\s+по\s+ней|ba_sa_analytics|кредитный-эксперт|kredit_ekspert|кредит\s+для\s+бизнеса)",
        "Служебное сообщение бота / капча / промо чатов"
    ),

    # 7. Инфобизнес, промо курсов, лид-магниты, чек-листы и реклама каналов
    (
        r"(?:забрать\s+(?:можно\s+)?по\s+ссылке|забирай(?:те)?\s+по\s+ссылке|ссылка\s+на\s+материал[а-я]*|переходи(?:те)?\s+по\s+ссылке|taplink\.cc|канал\s+про\s+[а-яa-z0-9_]+|подписывай(?:ся|тесь)\s+на\s+канал|авторский\s+канал|мой\s+tg-канал|мой\s+тг-канал|перейти\s+в\s+канал\s+[«\"]?связка|самый\s+простой\s+бизнес|партн[её]рская\s+модель)",
        "Реклама канала / лид-магнит / инфобизнес"
    ),
    (
        r"(?:подготовил[а]?\s+(?:для\s+вас\s+)?(?:материал|чек-лист|гайд|подборк)|делюсь\s+(?:материал|чек-лист|гайд|полезн)|бесплатн[а-я]*\s+(?:материал|вебинар|интенсив|курс|урок|гайды|чек-лист[а-я]*))",
        "Лид-магнит / чек-листы / обучающие материалы"
    ),
    (
        r"(?:запуск\s+курса|программа\s+курса|записаться\s+на\s+(?:курс|вебинар|интенсив|обучение|марафон)|авторский\s+курс|обучаю\s+(?:заработку|фрилансу|дизайну|программированию)|наставничество\s+(?:по|в|для))",
        "Реклама курса / наставничество / инфобизнес"
    ),

    # 8. Физический труд, перевозки, водители, склады, бытовые поручения, цветы
    (
        r"(?:водитель[а-я]*|регулярн[а-я]*\s+рейс[а-я]*|за\s+(?:один\s+)?рейс|водитель-экспедитор|категори[ия]\s+[bcde]|со\s+своим\s+(?:авто|автомобилем)|грузоперевозк[а-я]*|автокурьер|личный\s+водитель|таксист|курьер[а-я]*\s+одноразок|одноразок|человек\s+с\s+правами|позицию\s+курьера)",
        "Водители / рейсы / перевозки / курьеры"
    ),
    (
        r"(?:разгруз[а-я]*|погруз[а-я]*|перенести\s+(?:ящики|коробки|мебель|вещи|товар)|разобрать\s+обувь|протереть\s+полки|привести\s+склад|расставить\s+коробки|разрузить\s+газель|газель\s+с\s+мебелью|подсобник[а-я]*|разнорабоч[а-я]*|грузчик[а-я]*|уборк[а-я]*|клининг|посудомойк[а-я]*|сборк[а-я]*\s+(?:мебели|тумб[ыа]|шкаф[а-я]*)|цветочный\s+салон|упаковка\s+букетов|уход\s+за\s+цветами|домашними\s+делами|жд[её]т\s+сборки)",
        "Неквалифицированный / физический / бытовой труд"
    ),

    # 9. Adult / OnlyFans / Fansly / Модельные агентства / Секстинг
    (
        r"(?:🔞|секс[а-яa-z]*|секст[а-яa-z]*|s[eе]кст[а-яa-z]*|чаттер[а-яa-z]*|адалт[а-я]*|adult|onlyfans|fansly|manyvids|loyalfans|вебкам|webcam|модельн[а-я]*\s+(?:агент|скаут|бизнес|агентств)|набор\s+моделей|работа\s+моделью|ищем\s+моделей|приглашаем\s+девушек.*модел|вакансия\s+для\s+девушек.*модел|ai[- ]?модел[а-я]*|комисси[ия]\s+of\b)",
        "Adult / OnlyFans / Модельные агентства / Секстинг"
    ),

    # 10. Игровой рынок, аккаунты, игровая валюта, Telegram Stars, TON/крипто-обмен
    (
        r"(?:продам\s*:?\s*зв[её]зд[а-я]*|куплю\s*:?\s*зв[её]зд[а-я]*|зв[её]зд[а-я]*\s*(?:⭐|\*)\s*по\s+курсу|telegram\s+stars|stars\s+tg|зв[её]зды\s+telegram|pubg\s+mobile|standoff\s*2|brawl\s+stars|бравл\s+старс|\d+\s*бойц[а-я]*.*\d+\s*кубк[а-я]*|\d+\s*кубк[а-я]*.*\d+\s*бойц[а-я]*|nft\s+(?:подарки|username)|коллекционные\s+юзернеймы)",
        "Игровой рынок / Stars / NFT / крипто-обмен"
    ),

    # 11. Спам-шаблоны помощниц WB / ведения ЛК
    (
        r"(?:помощниц[а-я]*\s+по\s+управлению\s+аккаунтом.*(?:вайлдберриз|wb)|(?:помощниц[а-я]*|ассистентк[а-я]*)\s+для\s+(?:работы\s+с\s+|ведения\s+лк\s*)(?:wb|вайлдберриз)|ваканси[а-я]*\s+помощниц[ыа]|рассмотрю\s+всех,?\s*опыт\s+не\s+важен|опыт\s+не\s+обязателен,?\s*есть\s+обучение|зарплата\s+выше\s+среднего,?\s*обучение\s+бесплатное|предлагаю\s+вакансию\s+для\s+менеджеров\s+вб|требуется\s+ассистентка;?\s*опыт\s+не\s+обязателен|ведение\s+лк\s*вб)",
        "Спам-шаблон помощниц WB / ведения ЛК"
    ),

    # 12. MLM декрет, спам-наживки на быстрый заработок и накрутка
    (
        r"(?:жд[её]шь\s+пособи[яй]|зависишь\s+от\s+пособий|денег\s+мужа|сидя\s+в\s+декрете|жив[её]шь\s+от\s+зп\s+до\s+зп|прямо\s+со?\s+своего\s+телефона|для\s+девушек\s+от\s+\d+\s+лет|девушки,?\s+от\s+\d+\s+лет|свободн[а-я]*\s+\d+\s+минут\s+в\s+день|дело\s+на\s+полчаса|пол\s*[- ]?часа\s+вечером|задач[а-я]*\s+для\s+девочек|шанс\s+забрать\s+\d+\s*[кk]|задание\s+на\s+\d+\s*час[а-я]*,\s*\d+\s*[рp]|легкий\s+заработок\s+для\s+всех|подработка\s+на\s+\d+[- ]\d+\s+минут|\d+\s*[₽р]\s+за\s+комментарий|за\s+комментарий\s+в\s+tiktok|textflow|доход\s+за\s+работу\s+с\s+трафиком)",
        "Спам-наживка / MLM декрет / накрутка"
    ),

    # 13. Нецелевые спам-шаблоны рекрутинга в агентства («Возьмем в команду»)
    (
        r"(?:\b(?:возьм[её]м|бер[её]м|набираем)\b[^\n\.\!\?]{0,35}\bкоманд[а-я]*|\bнабор\s+в\s+команду\b)",
        "Шаблон рекрутинга / набор в команду («Возьмем в команду»)"
    )
]

# Паттерны реальных заказчиков и вакансий
BUYER_PATTERNS = [
    (r"#ищу\b", "Хэштег #ищу"),
    (r"#вакансия\b", "Хэштег #вакансия"),
    (r"#заказ\b", "Хэштег #заказ"),
    (r"#требуется\b", "Хэштег #требуется"),
    (r"#нужен\b", "Хэштег #нужен"),
    (
        r"\b(?:ищем|открыт\s+набор)\b",
        "Поиск сотрудников"
    ),
    (
        r"(?:открыта\s+вакансия|вакансия\s*[:—–]|горящая\s+вакансия|\bвакансия\b)",
        "Вакансия компании"
    ),
    (
        r"(?:нужен|ищу|ищем|требуется)\s+(?:разработчик|программист|специалист|техспец|человек|дизайнер|верстальщик|ботодел|таргетолог|копирайтер|сайтолог|тильдолог)",
        "Поиск конкретного специалиста"
    ),
    (
        r"(?:нужен|ищу|ищем|требуется)\s*(?:[:—–\-])?\s*(?:менеджер|оператор|лидген|ассистент|сотрудник)",
        "Поиск менеджера / сотрудника"
    ),
    (
        r"(?:sales\s+manager|комьюнити[- ]менеджер|менеджер\s+по\s+продажам|менеджер\s+чата|лид[- ]?менеджер)",
        "Позиция менеджера / клиентский сервис"
    ),
    (
        r"(?:нужен|нужно|требуется)\s+(?:сделать|разработать|написать|создать|спарсить|перенести|починить)\s+(?:бот|сайт|парсер|скрипт|лендинг|сервис|приложение|вёрстк)",
        "Задача на разработку"
    ),
    (r"новый\s+заказ", "Прямой маркер нового заказа"),
    (
        r"(?:\bтз\b|техническое\s+задание|описание\s+задачи|суть\s+задачи)\s*[:—–\-]|(?:\bзадача\b|\bзадачи\b)\s*:",
        "Наличие ТЗ или описания задачи заказчика"
    ),
    (
        r"(?:для\s+отклика|контакты\s+для\s+отклика)\s*[:—–\-]",
        "Блок контактов для отклика на вакансию"
    )
]


def detect_seller_or_spam(text: str) -> Tuple[bool, str]:
    """Проверяет, является ли пост спамом, продажей товаров/услуг или резюме."""
    if not text:
        return False, ""
    norm = normalize_text(text)
    # 3 или более скрытых тегов пользователей tg://user?id= (массовый спам-тегинг)
    if len(re.findall(r"tg://user\?id=\d+", norm)) >= 3:
        return True, "Массовый тегинг пользователей (спам-линк)"
    for pat, desc in SELLER_AND_SPAM_PATTERNS:
        if re.search(pat, norm, re.IGNORECASE):
            return True, desc
    return False, ""


def detect_buyer_intent(text: str) -> Tuple[bool, str]:
    """Проверяет наличие явного намерения заказчика (поиск исполнителя, вакансия, ТЗ)."""
    if not text:
        return False, ""
    norm = normalize_text(text)
    for pat, desc in BUYER_PATTERNS:
        if re.search(pat, norm, re.IGNORECASE):
            return True, desc
    return False, ""


def classify_market_niche(text: str) -> str:
    """
    Автоматическая точная классификация ниши / категории рынка по тексту вакансии.
    Использует границы слов и контекстные маркеры задач.
    """
    if not text:
        return "Не определена"
    norm = normalize_text(text)
    t = norm.lower()

    # 1. Сбор данных / Парсинг
    if any(k in t for k in ["парс", "скрейп", "scraping", "сбор данных", "краулер", "выгрузка данных", "выгрузка базы", "выгрузить базу"]):
        return "Парсинг & Данные"

    # 2. Telegram боты и Чат-боты (СТРОГО задачи на создание/разработку/настройку/ревью ботов)
    bot_dev = any(k in t for k in [
        "разработ", "написа", "созда", "скрипт", "автопост", "чат-бот", "чат бот", "чатбот",
        "тг бот", "tg bot", "aiogram", "telethon", "pyrogram", "ботмейкер", "бот-мейкер",
        "настройка", "ревью", "починить", "доработать", "интеграц"
    ])
    bot_pattern = re.compile(
        r"(?<![а-яa-z0-9_])(бот|бота|боту|ботом|боте|боты|ботов|bot|bots)(?![а-яa-z0-9_])",
        re.IGNORECASE
    )
    if (bot_pattern.search(t) and bot_dev) or any(k in t for k in [
        "телеграм бот", "telegram бот", "aiogram", "telethon", "pyrogram", "чат-бот", "чат бот", "чатбот",
        "создать бота", "написать бота", "разработать бота", "специалист по ботам", "ботмейкер", "бот-мейкер"
    ]):
        return "Telegram Боты"

    # 3. Python & Backend
    if any(k in t for k in ["python", "пайтон", "питон", "fastapi", "django", "flask", "бэкенд", "backend", "fast api", "баз данных", "базы данных", "postgresql", "node.js"]):
        return "Python & Backend"

    # 4. Сайты на Tilda & Конструкторы (отдельно от чистого кода!)
    if any(k in t for k in ["tilda", "тильд", "тильдолог", "сайтолог", "таплинк", "taplink", "creatium", "webflow", "лендинг на tilda", "лендинг на тильде", "сайт на tilda", "лендинг под ключ", "собрать сайт", "wordpress", "вордпресс"]):
        return "Сайты на Tilda & Конструкторы"

    # 5. Frontend & Вёрстка (чистый код)
    if any(k in t for k in ["frontend", "фронтенд", "react", "vue", "next.js", "верстк", "вёрстк", "html", "css", "веб-разработ", "починить верстку", "адаптивная верстка", "fullstack", "full stack"]):
        return "Frontend & Вёрстка"

    # 6. Mobile Dev (защита от слов 'автомобиль' и 'автомобильный')
    mobile_pattern = re.compile(
        r"(?<![а-яa-z0-9_])(мобильн(?:ое|ый|ая|ую|ые|ых|ым|ом|ой)?\s+(?:приложен|разработ|разраб|апп|разработать|стек|dev)|mobile\s+app|mobile\s+dev|ios|android|flutter|react\s+native|swift|kotlin)(?![а-яa-z0-9_])",
        re.IGNORECASE
    )
    if mobile_pattern.search(t):
        return "Mobile Dev"

    # 7. Инфографика & Карточки маркетплейсов (WB / Ozon)
    if any(k in t for k in ["карточек", "карточки", "инфографик", "карточек товаров", "карточки товара", "карточки маркетплейс", "визуального стиля для wildberries", "оформление преимуществ товара", "для wildberries ищем дизайнера", "дизайн карточек", "оформление карточек"]):
        return "Инфографика & Карточки WB/Ozon"

    # 8. Проджекты & Продюсеры (запуски, проджект-менеджеры)
    if any(k in t for k in ["проджект", "продюсер", "project manager", "руководитель проектов", "координатор проекта", "управление проектами", "продюсирование"]):
        return "Проджекты & Продюсеры"

    # 9. Видеомонтаж & Reels / Shorts / TikTok
    if any(k in t for k in ["рилс", "reels", "shorts", "видеомонтаж", "монтаж видео", "монтажер", "монтажёр", "видеоролик", "нарезка видео", "tiktok", "тикток", "рилсмейкер", "capcut", "after effects", "premiere"]):
        return "Видеомонтаж & Reels"

    # 10. Дизайн превью & Баннеры (YouTube обложки, кликабельные превью, баннеры)
    if any(k in t for k in ["превью", "превьюх", "превью для ютуб", "youtube превью", "обложки для видео", "обложка для ютуб", "баннер", "баннеры", "дизайн баннер", "рекламные баннеры"]) or re.search(r"(?:дизайн\s+креатив|креатив[а-я]*\s+(?:для\s+рекламы|для\s+таргета)|рекламн[а-я]*\s+креатив)", t):
        return "Дизайн превью & Баннеры"

    # 11. UI/UX & Веб-дизайн (Figma, интерфейсы, дизайн сайтов)
    if any(k in t for k in ["figma", "ui/ux", "ux/ui", "веб-дизайн", "дизайн сайта", "дизайнер сайта", "редизайн", "интерфейс", "прототип сайта", "макет сайта", "дизайн приложения", "дизайн лендинг"]):
        return "UI/UX & Веб-дизайн"

    # 12. Графический дизайн & Логотипы (логотипы, айдентика, брендбук)
    if any(k in t for k in ["логотип", "фирменный стиль", "айдентик", "брендбук", "графический дизайнер", "иллюстратор", "вектор", "полиграфи", "оформление группы", "оформление сообществ", "визуальный стиль"]):
        return "Графический дизайн & Логотипы"

    # 13. Менеджеры & Продажи (продажи, переписка, чаты, лидгены, операторы)
    manager_pattern = re.compile(
        r"(?:менеджер[а-я]*\s+(?:по\s+продажам|по\s+работе\s+с\s+клиентами|чата|переписки|по\s+лидам|по\s+заявкам|в\s+чат|в\s+тг|в\s+telegram|маркетплейс[а-я]*|магазина|сопровождени[а-я]*|по\s+лидогенерации|по\s+клиентам)|"
        r"(?:ищем|нужен|требуется|вакансия|открыта|набор)\s*(?:[:—–\-])?\s*(?:к\s+команде\s+)?(?:в\s+команду\s+)?(?:лид[- ]?)?менеджер[а-я]*|"
        r"оператор[а-я]*\s+(?:чата|переписки|входящих|лидов|на\s+сообщения)|"
        r"лид[- ]?менеджер|sales\s+manager|лидогенератор)",
        re.IGNORECASE
    )
    if manager_pattern.search(t):
        return "Менеджеры & Продажи"

    # 14. Авитологи (специалисты по Авито)
    if any(k in t for k in ["авитолог", "авитолога", "продвижение на авито", "ведение авито"]):
        return "Авитологи"

    # 15. Контекстная реклама & Директ (Яндекс.Директ, Google Ads, РСЯ, поисковая реклама)
    if any(k in t for k in [
        "директ", "директолог", "контекст", "контекстолог", "контекстная реклама",
        "яндекс.директ", "яндекс директ", "рся", "google ads", "гугл адс",
        "поисковая реклама", "семантика", "семантическое ядро", "ppc", "настройка яндекс"
    ]):
        return "Контекстная реклама & Директ"

    # 16. Таргетированная реклама (соцсети, Telegram Ads, VK Ads, таргетинг, медиабаинг)
    if any(k in t for k in [
        "таргет", "таргетолог", "таргетинг", "таргетированная реклама",
        "telegram ads", "тг адс", "vk ads", "вк реклама", "трафик из соцсетей",
        "траффер", "media buyer", "медиабайер", "закупка рекламы", "закуп рекламы",
        "закупщик", "посевы", "трафик-менеджер", "трафик менеджер", "маркетолог",
        "маркетинг", "лидогенераци", "лидген", "трафик"
    ]):
        return "Таргетированная реклама"

    # 17. SMM & Ведение каналов
    if any(k in t for k in ["smm", "смм", "ведение канала", "контент-план", "контентменеджер", "контент-менеджер", "сторисмейкер", "комьюнити менеджер", "комьюнити-менеджер", "постинг в канал"]):
        return "SMM & Ведение каналов"

    # 17. Копирайтинг & Сценарии (тексты без ложного совпадения с глаголом 'стать')
    if any(k in t for k in ["копирайт", "рерайт", "сценарист", "сценарии", "сценарий", "написание статей", "тексты для", "статей"]) or re.search(r"\bстать[иеяю]\b", t):
        return "Копирайтинг & Сценарии"

    # 18. Поддержка и клиентский сервис
    if any(k in t for k in ["служба поддержки", "специалист поддержки", "саппорт", "клиентский сервис", "техподдержк", "модератор чата", "следить за чатом"]):
        return "Поддержка / Саппорт"

    # Fallback на дизайн и сайты
    if any(k in t for k in ["дизайн", "дизайнер"]):
        return "Графический дизайн & Логотипы"
    if any(k in t for k in ["сайт", "лендинг"]):
        return "Сайты на Tilda & Конструкторы"

    return "Не определена"

    return "Не определена"


def extract_order_contact(
    author_username: Optional[str],
    text: str,
    lead_contact: Optional[str] = None,
    source_channel: str = ""
) -> Optional[str]:
    """
    Точно и надежно извлекает прямой контакт заказчика:
    1. Ищет контекстные маркеры отклика в тексте (отклик, писать в лс, связь, контакт, тг, tg, telegram, резюме) - ВЫСШИЙ ПРИОРИТЕТ!
    2. Проверяет lead_contact, если он не является ботом или каналом
    3. Ищет ссылки t.me/username и упоминания @username в тексте (не боты)
    4. Исключает ботов (_bot, bot), каналы и служебные аккаунты
    5. Использует author_username ТОЛЬКО если это реальный пользователь (не бот)
    """
    from services.deduplication import is_bot_or_service_username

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

    # ПРИОРИТЕТ 1: Явные маркеры связи в самом тексте вакансии!
    # (Для отклика пишите в ЛС: @karijun, связь: @user, писать: @client)
    if text:
        marker_patterns = [
            r"(?:отклик[а-я]*|пишите|писать|написать|связь|контакт[а-я]*|в\s+лс|в\s+личку|личк[аеу]|тг|tg|telegram|резюме|менеджер|hr|обращаться)\s*[:—–\-]?\s*(?:в\s+лс\s*|в\s+тг\s*)?(?:@|https?:\/\/t\.me\/)([a-zA-Z0-9_]{4,32})",
            r"(?:@|https?:\/\/t\.me\/)([a-zA-Z0-9_]{4,32})\s*[:—–\-]?\s*(?:для\s+отклика|для\s+связи|лс|пишите)"
        ]
        for p in marker_patterns:
            m = re.search(p, text, re.IGNORECASE)
            if m and is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

    # ПРИОРИТЕТ 2: Проверяем переданный ранее контакт (если он валидный и не бот)
    if lead_contact and lead_contact.strip() and is_valid_candidate(lead_contact):
        return "@" + lead_contact.strip().lstrip("@")

    # ПРИОРИТЕТ 3: Поиск любой ссылки t.me/username в тексте (не бот)
    if text:
        for m in re.finditer(r"t\.me\/([a-zA-Z0-9_]{4,32})", text, re.IGNORECASE):
            if is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

        # ПРИОРИТЕТ 4: Любой @username в тексте (не бот)
        for m in re.finditer(r"@([a-zA-Z0-9_]{4,32})", text):
            if is_valid_candidate(m.group(1)):
                return "@" + m.group(1).lstrip("@")

    # ПРИОРИТЕТ 5: Фоллбек на автора сообщения (только если не бот и не канал)
    if author_username and is_valid_candidate(author_username):
        return "@" + author_username.strip().lstrip("@")

    return None


def compute_order_stage(order_dict_or_obj: Any) -> str:
    """
    Вычисляет этап воронки для заказа:
    - replied: клиент ответил (или статус лида ANSWERED / REPLIED / MEETING_BOOKED)
    - sent: отправлен питч в ЛС (только статус SENT)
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
    if status == "SENT":
        return "sent"
    if status in ["SCAM_PROCLADKA", "REJECTED"]:
        return "spam"
    if status in ["APPROVED", "QUALIFIED"]:
        return "qualified"
    if status in ["NEEDS_REVIEW", "BORDERLINE", "OUTREACH_FAILED"]:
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
    Поддерживает разделители тысяч точками, запятыми и пробелами:
    - '30.000₽' -> ('30000 ₽', 30000.0)
    - '30 000 руб' -> ('30000 ₽', 30000.0)
    - '2.000р' -> ('2000 ₽', 2000.0)
    - '50к' -> ('50000 ₽', 50000.0)
    - '$100' -> ('$100', 9500.0)
    - 'договорная' -> ('Договорная', None)
    Никогда не возвращает ложное '0 ₽' при ошибках парсинга.
    """
    if not text:
        return None, None
    t = text

    # 1. k / к (50к, 50k, 150к руб)
    m_k = re.search(r"(\d+(?:[.,]\d+)?)\s*(?:к|k)\b(?:\s*(?:руб|рублей|р\b|₽))?", t, re.IGNORECASE)
    if m_k:
        try:
            val = float(m_k.group(1).replace(",", ".")) * 1000
            if val > 0:
                return f"{int(val)} ₽", val
        except ValueError:
            pass

    # 2. Сумма в рублях с точками, пробелами или запятыми в тысячах (30.000₽, 30 000 руб, 2.000р, 45,000₽)
    m_rub = re.search(r"(?:бюджет|оплата|ставка|зп|зарплата|цена)?\s*[:—–\-]?\s*(?:от|до)?\s*(\d[\d\s.,_]*\d|\d+)\s*(?:руб|рублей|рубля|р\b|₽)", t, re.IGNORECASE)
    if m_rub:
        raw_str = m_rub.group(1)
        clean_str = re.sub(r"[\s_]", "", raw_str)
        # Если формат тысяч с разделителем (например 30.000 или 30,000 или 1.500.000)
        if re.match(r"^\d{1,3}(?:[.,]\d{3})+$", clean_str):
            clean_str = re.sub(r"[.,]", "", clean_str)
        elif "." in clean_str or "," in clean_str:
            clean_str = re.sub(r"[,]", ".", clean_str)
        try:
            val = float(clean_str)
            if val > 0:
                return f"{int(val)} ₽", val
        except ValueError:
            pass

    # 3. USD ($100, 100$)
    m_usd = re.search(r"\$\s*(\d[\d\s.,_]*\d|\d+)", t) or re.search(r"(\d[\d\s.,_]*\d|\d+)\s*\$", t)
    if m_usd:
        raw_str = re.sub(r"[\s_]", "", m_usd.group(1))
        if re.match(r"^\d{1,3}(?:[.,]\d{3})+$", raw_str):
            raw_str = re.sub(r"[.,]", "", raw_str)
        try:
            val = float(raw_str) * 95.0
            if val > 0:
                return f"${int(float(raw_str))}", val
        except ValueError:
            pass

    if any(k in t.lower() for k in ["договорная", "по договоренности", "обсудим", "сдельная"]):
        return "Договорная", None

    return None, None


def evaluate_order(raw_text: str, source_channel: str = "@freelance_feed") -> Dict[str, Any]:
    """
    Основной аналитический пайплайн скоринга (0-100).
    Возвращает словарь с оценкой, статусом, причинами и готовым питчем.
    """
    clean_text = clean_message_text(raw_text)
    norm_text = normalize_text(clean_text)
    lower = norm_text.lower()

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

    # 2. Проверка на продавцов, спам, резюме и серый рынок (НЕ заказчики)
    is_seller, seller_reason = detect_seller_or_spam(norm_text)
    if is_seller:
        return {
            "score": 10,
            "status": "REJECTED",
            "score_reason": f"Предложение услуг / продажа / спам ({seller_reason})",
            "market_niche": "Не определена",
            "budget_raw": None,
            "budget_rub": None,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 3. Извлечение бюджета
    budget_raw, budget_rub = extract_budget(clean_text)

    # 4. Анализ ниши и намерения заказчика
    market_niche = classify_market_niche(norm_text)
    has_buyer_intent, buyer_desc = detect_buyer_intent(norm_text)

    # 5. Проверка на намерения заказа/вакансии (отсеиваем чат-флуд и сообщения без намерения найма)
    if (len(clean_text) < 25 and not has_buyer_intent) or (not has_buyer_intent and market_niche == "Не определена"):
        return {
            "score": 0,
            "status": "CHAT_CHATTER",
            "score_reason": "Разговорный чат-флуд / нет признаков вакансии или целевой задачи",
            "market_niche": "Не определена",
            "budget_raw": budget_raw,
            "budget_rub": budget_rub,
            "is_underpriced": False,
            "requires_approval": False,
            "clean_text": clean_text,
            "proposed_pitch": None
        }

    # 6. Отсев непрофильного мусора (студенческие домашки, нелегальщина, физический труд, аренда жилья)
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

    # 7. Анализ бюджета и скоринг по нишам
    # Целевой технический стек
    is_tech_niche = market_niche in [
        "Telegram Боты", "Python & Backend", "Парсинг & Данные", "Frontend & Вёрстка", "Mobile Dev", "Сайты на Tilda & Конструкторы"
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
        if has_buyer_intent:
            score = 85
            reasons.append(f"Целевая ниша разработки ({market_niche})")
            reasons.append(f"Заказчик: {buyer_desc}")
            if budget_rub and budget_rub >= 20000:
                score += 10
                reasons.append(f"Отличный бюджет ({int(budget_rub)} ₽)")
            elif budget_raw == "Договорная":
                score += 5
                reasons.append("Гибкий бюджет (по договоренности)")
            elif budget_rub and budget_rub < 3000:
                score = 75
                is_underpriced = True
                reasons.append(f"Стартовый бюджет ({int(budget_rub)} ₽) — повод для первого касания и апселла")
        else:
            score = 55
            reasons.append(f"Упоминание технологий ({market_niche}), но нет прямого намерения заказа (уточнить в ЛС)")
    elif market_niche == "Менеджеры & Продажи":
        score = 80 if has_buyer_intent else 55
        reasons.append("Вакансия: Менеджеры / Продажи / Клиентский сервис")
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
            reasons.append("Предложить автоматизацию и замену рутины Telegram-ботом")
        if budget_rub and budget_rub >= 30000:
            score += 10
            reasons.append(f"Хороший бюджет / ставка ({int(budget_rub)} ₽)")
        elif budget_raw == "Договорная":
            score += 5
            reasons.append("Гибкие условия (по договоренности)")
    elif market_niche in ["Инфографика & Карточки WB/Ozon", "Дизайн превью & Баннеры", "UI/UX & Веб-дизайн", "Графический дизайн & Логотипы"]:
        score = 80 if has_buyer_intent else 50
        reasons.append(f"Дизайн & Визуал ({market_niche})")
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
        if budget_rub and budget_rub >= 20000:
            score += 10
            reasons.append(f"Хороший бюджет ({int(budget_rub)} ₽)")
    elif market_niche in ["Видеомонтаж & Reels", "Проджекты & Продюсеры"]:
        score = 80 if has_buyer_intent else 50
        reasons.append(f"Креатив & Управление ({market_niche})")
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
        if budget_rub and budget_rub >= 25000:
            score += 10
            reasons.append(f"Отличная ставка ({int(budget_rub)} ₽)")
    elif market_niche in ["Таргетированная реклама", "Контекстная реклама & Директ", "Авитологи", "SMM & Ведение каналов"]:
        score = 75 if has_buyer_intent else 45
        reasons.append(f"Маркетинг & Трафик ({market_niche})")
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
    elif market_niche in ["Копирайтинг & Сценарии", "Поддержка / Саппорт"]:
        score = 70 if has_buyer_intent else 40
        reasons.append(f"Контент & Сервис ({market_niche})")
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
    else:
        score = 60 if has_buyer_intent else 30
        if has_buyer_intent:
            reasons.append(f"Заказчик: {buyer_desc}")
            reasons.append("Запрос без детального стека (уточнить задачу в ЛС)")
        else:
            reasons.append("Общее сообщение без явного технического ТЗ")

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
