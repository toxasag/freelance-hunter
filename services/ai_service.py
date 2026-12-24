import os
import re
import json
import time
import random
import hashlib
import logging
import asyncio
from datetime import datetime, timezone, timedelta
from collections import deque
from contextlib import asynccontextmanager
from typing import Dict, Any, List, Optional, Tuple
import httpx
from dotenv import load_dotenv
from config import settings
from services.scoring import evaluate_order

logger = logging.getLogger(__name__)


# Список поддерживаемых и fallback-моделей Gemini в API v1beta
GEMINI_FALLBACK_MODELS = [
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.8-flash",
    "gemini-flash-latest",
    "gemma-4-26b-a4b-it",
]

# Резервная цепочка рабочих моделей для OpenAI-совместимых провайдеров (Noir Light)
OPENAI_FALLBACK_MODELS = [
    "rimu-stable",                       # Сверхбыстрый роутер (0.99s)
    "qwen-plus-latest",                  # Быстрый и стабильный Qwen Plus (1.0s)
    "qwen-max",                          # Флагман Qwen Max (1.4s)
    "Qwen/Qwen3-Omni-30B-A3B-Instruct",  # Быстрый Qwen3 Omni (2.2s)
    "ByteDance-Seed/Seed-OSS-36B-Instruct",  # Seed OSS 36B (2.4s)
    "qwen-long",                         # Qwen Long
    "qwen-plus",                         # Qwen Plus
]


def normalize_openai_model_name(model_name: Optional[str], base_url: str = "") -> str:
    """
    Нормализует частые опечатки в названиях моделей (например, glm-53 -> glm-5.3).
    """
    if not model_name:
        return "glm-5.3"
    m = model_name.strip()
    m_lower = m.lower()
    if m_lower in ["glm-53", "glm53", "glm 53", "glm_53", "glm5.3"]:
        return "glm-5.3"
    if m_lower in ["glm-4", "glm4", "glm4-flash", "glm-4flash"]:
        return "glm-4-flash"
    if m_lower in ["glm-45", "glm45"]:
        return "glm-4.5"
    if m_lower in ["qwen38", "qwen-38", "qwen-27b", "qwen27b", "qwen3.8"]:
        return "qwen3.8-27b"
    return m


def extract_json_object(raw_text: str) -> Optional[Dict[str, Any]]:
    """
    Надежно извлекает и парсит JSON-объект из ответа любой LLM,
    вычищая теги рассуждений (<think>), markdown code fences (```json) и лишний мусор.
    """
    if not raw_text:
        return None
    # 1. Убираем теги рассуждений моделей (deepseek, glm и др.)
    text = re.sub(r"<think>.*?</think>", "", raw_text, flags=re.DOTALL).strip()
    
    # 2. Убираем markdown код-блоки
    if "```" in text:
        text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*```$", "", text)
        text = text.strip()

    # 3. Прямой парсинг
    try:
        return json.loads(text)
    except Exception:
        pass

    # 4. Поиск границ первого { и последнего }
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        try:
            return json.loads(text[start:end+1])
        except Exception:
            pass

    return None


def is_foreign_text(text: str) -> bool:
    """
    Определяет, написан ли текст на иностранном языке (английский, узбекский, украинский, казахский и т.д.).
    Использует морфологический анализ, спецсимволы и лексические маркеры.
    """
    if not text:
        return False
    t = text.lower()

    # 1. Специфические символы украинского, белорусского, казахского, узбекского
    if re.search(r"[ієїґўқғҳәңөұү]", t):
        return True

    # 2. Ключевые маркеры среднеазиатских языков на латинице (узбекский и т.д.)
    if re.search(r"\b(kerak|kvartira|ishlar|ishchi|bolsa|qarz|uchun|mayli|oylik|ayol|kishi|yaqinroq|qizga|uylanish|xonaga|sotiladi|beriladi|kerag)\b", t):
        return True

    # 3. Подсчет букв
    cyrillic = len(re.findall(r"[а-яё]", t))
    latin = len(re.findall(r"[a-z]", t))
    total = cyrillic + latin
    if total < 10:
        return False

    # Если чистая латиница (английский, европейские языки)
    if cyrillic == 0 and latin > 15:
        return True

    # Если латиницы больше 45% и нет базовых русских слов-связок
    if (latin / total) > 0.45:
        ru_stops = ["ищу", "нужен", "нужна", "нужно", "требуется", "оплата", "руб", "для", "работы", "разработчик", "привет", "заказ"]
        if not any(w in t for w in ru_stops):
            return True

    return False


class GeminiKeyPool:
    """
    Пул API-ключей Google Gemini с автоматической ротацией:
    - Round-robin распределение нагрузки
    - Автоматический переход к следующему ключу при 429 (Resource Exhausted)
    - Временный кулдаун исчерпанных ключей
    """

    def __init__(self, raw_keys: Optional[str] = None):
        self.keys: List[str] = []
        self.cooldowns: Dict[str, float] = {}
        self.current_idx: int = 0
        if raw_keys:
            self.set_keys(raw_keys)

    def set_keys(self, raw_keys: str):
        parts = re.split(r"[\n,;]+", raw_keys)
        seen = set()
        self.keys = [k.strip() for k in parts if k.strip() and not (k.strip() in seen or seen.add(k.strip()))]
        self.cooldowns = {}
        self.current_idx = 0

    def get_active_key(self) -> Optional[str]:
        if not self.keys:
            return None
        now = time.time()
        # Проверяем ключи, не находящиеся в кулдауне
        for i in range(len(self.keys)):
            idx = (self.current_idx + i) % len(self.keys)
            key = self.keys[idx]
            if self.cooldowns.get(key, 0) < now:
                self.current_idx = (idx + 1) % len(self.keys)
                return key
        # Если все на кулдауне, возвращаем наименее заблокированный
        return self.keys[self.current_idx % len(self.keys)]

    def mark_key_exhausted(self, key: str, cooldown_seconds: int = 60):
        self.cooldowns[key] = time.time() + cooldown_seconds


class AsyncRateLimiter:
    """
    Клиентский ограничитель скорости (RPM + минимальный интервал RPS) и параллелизма (Semaphore)
    с безопасной привязкой к текущему event loop.
    """

    def __init__(self, max_rpm: int = 30, min_interval: float = 0.4, max_concurrency: int = 2):
        self.max_rpm = max(1, int(max_rpm))
        self.min_interval = max(0.0, float(min_interval))
        self.max_concurrency = max(1, int(max_concurrency))
        self._timestamps: deque = deque()
        self._last_request_at: float = 0.0
        self._loop_id: Optional[int] = None
        self._lock: Optional[asyncio.Lock] = None
        self._semaphore: Optional[asyncio.Semaphore] = None
        self.total_requests: int = 0
        self.throttled_count: int = 0

    def _ensure_primitives(self) -> None:
        loop = asyncio.get_running_loop()
        lid = id(loop)
        if self._loop_id != lid or self._lock is None or self._semaphore is None:
            self._loop_id = lid
            self._lock = asyncio.Lock()
            self._semaphore = asyncio.Semaphore(self.max_concurrency)

    @asynccontextmanager
    async def slot(self):
        self._ensure_primitives()
        async with self._semaphore:
            while True:
                wait_for = 0.0
                async with self._lock:
                    now = time.monotonic()
                    while self._timestamps and now - self._timestamps[0] >= 60.0:
                        self._timestamps.popleft()

                    if self.min_interval > 0 and self._last_request_at > 0:
                        since_last = now - self._last_request_at
                        if since_last < self.min_interval:
                            wait_for = max(wait_for, self.min_interval - since_last)

                    if len(self._timestamps) >= self.max_rpm:
                        oldest = self._timestamps[0]
                        wait_for = max(wait_for, 60.0 - (now - oldest) + 0.02)

                    if wait_for <= 0.0:
                        self._last_request_at = now
                        self._timestamps.append(now)
                        self.total_requests += 1
                        break

                    self.throttled_count += 1
                await asyncio.sleep(wait_for)
            yield


class AIService:
    """
    Универсальный менеджер ИИ-анализа:
    1. Пул ключей Gemini (с ротацией при исчерпании квот).
    2. OpenAI-совместимые провайдеры (Noir Light, OpenAI, DeepSeek, OpenRouter) с rate-limiter, Semaphore и backoff.
    3. Автономный режим БЕЗ ИИ: мгновенный 0-token спам-фильтр + эвристический скоринг + шаблоны контр-офферов.
    """

    def __init__(self):
        load_dotenv(override=True)
        gemini_raw = os.getenv("GEMINI_API_KEYS") or getattr(settings, "gemini_api_keys", "") or getattr(settings, "ai_api_key", "") or ""
        self.gemini_pool = GeminiKeyPool(gemini_raw)
        self.gemini_model = os.getenv("GEMINI_MODEL") or getattr(settings, "gemini_model", "gemini-3.5-flash")
        self.openai_base_url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        self.openai_api_key = os.getenv("OPENAI_API_KEY", "")
        self.openai_model = normalize_openai_model_name(os.getenv("OPENAI_MODEL", "glm-5.3"), self.openai_base_url)
        self.active_provider = os.getenv("AI_PROVIDER", "auto")  # auto, gemini, openai, heuristic

        self._rate_limiter = AsyncRateLimiter(
            max_rpm=int(os.getenv("AI_MAX_RPM", "20")),
            min_interval=float(os.getenv("AI_MIN_INTERVAL", "0.5")),
            max_concurrency=int(os.getenv("AI_MAX_CONCURRENCY", "2")),
        )
        self._http_client: Optional[httpx.AsyncClient] = None
        self._http_loop_id: Optional[int] = None
        self._openai_cooldown_until: float = 0.0
        self._unavailable_openai_models: set = set()
        self._verify_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self.last_error_type: Optional[str] = None
        self.last_error: Optional[str] = None

    @staticmethod
    def _parse_retry_after(header_val: Optional[str], body_text: str = "") -> Optional[float]:
        """Извлекает задержку в секундах из заголовка Retry-After или тела ответа провайдера."""
        if header_val:
            try:
                sec = float(header_val.strip())
                return max(0.5, min(60.0, sec))
            except Exception:
                pass
        if body_text:
            m = re.search(r"(?:повторите\s+через|retry\s+(?:after|in))\s+(\d+(?:[.,]\d+)?)\s*(?:с|s|sec)", body_text, re.IGNORECASE)
            if m:
                try:
                    sec = float(m.group(1).replace(",", "."))
                    return max(0.5, min(60.0, sec))
                except Exception:
                    pass
        return None

    @staticmethod
    def _seconds_until_utc_midnight() -> float:
        """Возвращает число секунд до ближайшего сброса дневной квоты (00:00 UTC + 10s)."""
        now_utc = datetime.now(timezone.utc)
        next_midnight = (now_utc + timedelta(days=1)).replace(hour=0, minute=0, second=10, microsecond=0)
        return max(300.0, (next_midnight - now_utc).total_seconds())

    def _get_http_client(self, timeout: float = 12.0) -> httpx.AsyncClient:
        """Возвращает переиспользуемый httpx.AsyncClient для текущего event loop."""
        loop = asyncio.get_running_loop()
        lid = id(loop)
        if self._http_client is None or self._http_client.is_closed or self._http_loop_id != lid:
            self._http_loop_id = lid
            self._http_client = httpx.AsyncClient(
                timeout=httpx.Timeout(connect=5.0, read=timeout, write=5.0, pool=5.0),
                limits=httpx.Limits(max_connections=10, max_keepalive_connections=5),
                http2=False,
            )
        return self._http_client

    async def _call_openai_chat(
        self,
        messages: List[Dict[str, str]],
        temperature: float = 0.1,
        max_tokens: int = 300,
        response_format: Optional[Dict[str, str]] = None,
        timeout: float = 12.0,
        max_retries_per_model: int = 2,
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Единый защищенный вызов OpenAI-совместимого chat/completions:
        - Ограничение RPM/RPS + Semaphore
        - Переиспользуемый AsyncClient с явным User-Agent
        - Разделение ошибок 403/401/429(day_limit vs rate_limit)/404/5xx/timeout
        - Экспоненциальный backoff с jitter и cooldown при бане/исчерпании дневной квоты
        """
        if not self.openai_api_key:
            return None, None

        now_m = time.monotonic()
        if self._openai_cooldown_until > now_m:
            return None, None

        base_url = self.openai_base_url.rstrip("/")
        url = f"{base_url}/chat/completions"
        norm_model = normalize_openai_model_name(self.openai_model, base_url)
        candidates = [norm_model] + [m for m in OPENAI_FALLBACK_MODELS if m != norm_model]
        candidates = [m for m in candidates if m not in self._unavailable_openai_models]
        if not candidates:
            self._unavailable_openai_models.clear()
            candidates = [norm_model]

        headers = {
            "Authorization": f"Bearer {self.openai_api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        }
        client = self._get_http_client(timeout=timeout)

        for model_name in candidates:
            payload: Dict[str, Any] = {
                "model": model_name,
                "messages": messages,
                "temperature": temperature,
                "max_tokens": max_tokens,
            }
            if response_format:
                payload["response_format"] = response_format

            for attempt in range(max_retries_per_model + 1):
                try:
                    async with self._rate_limiter.slot():
                        resp = await client.post(url, json=payload, headers=headers, timeout=timeout)

                    if resp.status_code == 200:
                        data = resp.json()
                        content = (data.get("choices", [{}])[0].get("message", {}).get("content") or "").strip()
                        if content:
                            self.openai_model = model_name
                            self.last_error_type = None
                            self.last_error = None
                            return content, model_name
                        break

                    body_low = (resp.text or "").lower()
                    if resp.status_code == 403:
                        is_plan_limit = any(k in body_low for k in ("model_not_in_plan", "не входит в тариф", "доступна на тарифах"))
                        if is_plan_limit:
                            self.last_error_type = "403_model_not_in_plan"
                            self.last_error = f"HTTP 403: модель {model_name} не входит в тариф"
                            self._unavailable_openai_models.add(model_name)
                            logger.warning(f"⚠️ AI OpenAI 403 model_not_in_plan для {model_name} — переход к fallback-модели")
                            break
                        self.last_error_type = "403_waf_or_ip_ban"
                        self.last_error = "HTTP 403 Forbidden (WAF/IP ban на провайдере)"
                        self._openai_cooldown_until = time.monotonic() + 300.0
                        logger.warning(f"🚫 AI OpenAI 403 Forbidden на {base_url} — включен cooldown 300с")
                        return None, None

                    if resp.status_code == 401:
                        self.last_error_type = "401_auth"
                        self.last_error = "HTTP 401 Unauthorized (неверный ключ или несовместимый endpoint)"
                        self._openai_cooldown_until = time.monotonic() + 300.0
                        logger.warning(f"🔑 AI OpenAI 401 Auth Error на {base_url} — включен cooldown 300с")
                        return None, None

                    if resp.status_code == 429:
                        is_day_limit = any(k in body_low for k in ("day_limit", "дневной лимит", "exceeded your current quota", "quota_exceeded"))
                        if is_day_limit:
                            cd_sec = self._seconds_until_utc_midnight()
                            self.last_error_type = "429_day_limit"
                            self.last_error = f"HTTP 429: исчерпан дневной лимит запросов провайдера (сброс через {int(cd_sec)}с)"
                            self._openai_cooldown_until = time.monotonic() + cd_sec
                            logger.warning(f"⏳ AI OpenAI 429 day_limit на {base_url} — cooldown до 00:00 UTC ({int(cd_sec)}с)")
                            return None, None
                        self.last_error_type = "429_rate_limit"
                        retry_after = self._parse_retry_after(
                            resp.headers.get("retry-after") or resp.headers.get("Retry-After"),
                            resp.text or ""
                        )
                        self.last_error = f"HTTP 429: превышен лимит RPM/RPS (Retry-After={retry_after})"
                        if attempt < max_retries_per_model:
                            base_delay = 0.8 * (2 ** attempt) + random.uniform(0.1, 0.4)
                            delay = max(base_delay, retry_after or 0.0)
                            await asyncio.sleep(min(30.0, delay))
                            continue
                        break

                    if resp.status_code == 404:
                        self.last_error_type = "404_model_not_found"
                        self.last_error = f"HTTP 404: модель {model_name} не поддерживается"
                        self._unavailable_openai_models.add(model_name)
                        break

                    if resp.status_code == 402:
                        self.last_error_type = "402_quota"
                        self.last_error = f"HTTP 402: квота по модели {model_name} исчерпана"
                        self._unavailable_openai_models.add(model_name)
                        break

                    if resp.status_code in (500, 502, 503, 504):
                        self.last_error_type = "5xx_upstream"
                        self.last_error = f"HTTP {resp.status_code} от upstream провайдера"
                        if attempt < max_retries_per_model:
                            delay = min(8.0, 0.8 * (2 ** attempt) + random.uniform(0.1, 0.4))
                            await asyncio.sleep(delay)
                            continue
                        break

                    self.last_error_type = f"http_{resp.status_code}"
                    self.last_error = f"HTTP {resp.status_code}"
                    break

                except httpx.TimeoutException:
                    self.last_error_type = "timeout"
                    self.last_error = f"Таймаут запроса ({timeout}s) к модели {model_name}"
                    if attempt < max_retries_per_model:
                        delay = min(6.0, 0.7 * (2 ** attempt) + random.uniform(0.1, 0.3))
                        await asyncio.sleep(delay)
                        continue
                    break
                except Exception as exc:
                    self.last_error_type = "network_error"
                    self.last_error = f"Сетевая ошибка: {type(exc).__name__}"
                    break

        return None, None

    def get_status(self) -> Dict[str, Any]:
        """Возвращает информацию о подключенных провайдерах и ключах."""
        gemini_count = len(self.gemini_pool.keys)
        has_gemini = gemini_count > 0
        has_openai = bool(self.openai_api_key)

        masked_gemini = [
            f"{k[:4]}••••••••••••••••{k[-4:]}" if len(k) >= 8 else "••••"
            for k in self.gemini_pool.keys
        ]
        masked_openai = (
            f"{self.openai_api_key[:3]}••••••••••••••••{self.openai_api_key[-4:]}"
            if len(self.openai_api_key) >= 7 else ("—" if not self.openai_api_key else "••••")
        )

        return {
            "active_provider": self.active_provider,
            "generate_pitches": getattr(settings, "generate_pitches", False),
            "gemini": {
                "configured": has_gemini,
                "keys_count": gemini_count,
                "keys_masked": masked_gemini,
                "model": self.gemini_model,
                "available_models": GEMINI_FALLBACK_MODELS
            },
            "openai_compatible": {
                "configured": has_openai,
                "base_url": self.openai_base_url,
                "api_key_masked": masked_openai,
                "model": self.openai_model,
                "available_models": OPENAI_FALLBACK_MODELS
            },
            "rate_limit": {
                "max_rpm": self._rate_limiter.max_rpm,
                "min_interval": self._rate_limiter.min_interval,
                "max_concurrency": self._rate_limiter.max_concurrency,
                "total_requests": self._rate_limiter.total_requests,
                "throttled_count": self._rate_limiter.throttled_count,
                "cooldown_remaining_sec": max(0, int(self._openai_cooldown_until - time.monotonic())),
                "last_error_type": self.last_error_type,
                "last_error": self.last_error,
            },
            "heuristic_fallback_ready": True,
            "heuristic_description": "0-Token спам-фильтр бирж-прокладок + эвристический скоринг бюджета (0-100) + библиотека проверенных питчей"
        }

    async def test_connection(
        self,
        provider: str,
        gemini_keys_raw: Optional[str] = None,
        gemini_model: Optional[str] = None,
        openai_base_url: Optional[str] = None,
        openai_api_key: Optional[str] = None,
        openai_model: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Тестирует подключение к выбранному ИИ-провайдеру с умным авто-fallback.
        """
        start_t = time.time()

        if provider == "gemini":
            pool = GeminiKeyPool(gemini_keys_raw) if gemini_keys_raw else self.gemini_pool
            key = pool.get_active_key()
            if not key:
                return {"success": False, "error": "Не указан ни один API ключ Gemini"}

            requested_model = (gemini_model or (self.gemini_model if self.gemini_model in GEMINI_FALLBACK_MODELS else "gemini-3.5-flash")).strip()
            candidates = [requested_model]
            for m in GEMINI_FALLBACK_MODELS:
                if m not in candidates:
                    candidates.append(m)

            keys_to_try = pool.keys[:3] if pool.keys else ([key] if key else [])
            last_error = ""
            for k in keys_to_try:
                for model_name in candidates:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={k}"
                    payload = {
                        "contents": [{"parts": [{"text": "Тест связи. Ответь одним словом: РАБОТАЕТ"}]}],
                        "generationConfig": {
                            "temperature": 0.1,
                            "maxOutputTokens": 100,
                            "thinkingConfig": {"thinkingBudget": 0}
                        }
                    }

                    try:
                        async with httpx.AsyncClient(timeout=15.0) as client:
                            resp = await client.post(url, json=payload)
                            latency = round((time.time() - start_t) * 1000, 1)
                            if resp.status_code == 200:
                                data = resp.json()
                                parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                                texts = [p.get("text", "").strip() for p in parts if p.get("text")]
                                text = " ".join(texts)
                                switched_note = ""
                                if model_name != requested_model:
                                    switched_note = f" (автоматически переключено с устаревшей модели {requested_model})"
                                
                                self.gemini_model = model_name
                                return {
                                    "success": True,
                                    "provider": "Google Gemini",
                                    "model": model_name,
                                    "fallback_applied": model_name != requested_model,
                                    "latency_ms": latency,
                                    "reply": text or "РАБОТАЕТ",
                                    "message": f"Связь с Gemini API установлена за {latency} мс! Модель {model_name}{switched_note} ответила: '{text or 'РАБОТАЕТ'}'"
                                }
                            elif resp.status_code == 404:
                                last_error = f"Модель {model_name} не найдена (404)"
                                continue
                            elif resp.status_code == 503:
                                last_error = f"Модель {model_name} перегружена (503 Service Unavailable)"
                                continue
                            elif resp.status_code == 429:
                                pool.mark_key_exhausted(k, cooldown_seconds=60)
                                last_error = "Превышен лимит квоты (429 Quota Exceeded)"
                                break
                            else:
                                last_error = f"Код {resp.status_code}: {resp.text[:180]}"
                    except Exception as e:
                        last_error = f"Ошибка сети при обращении к {model_name}: {str(e)}"

            return {"success": False, "error": f"Ни один ключ/модель Gemini не ответила. Последняя ошибка: {last_error}"}

        elif provider == "openai":
            base_url = (openai_base_url or self.openai_base_url).rstrip("/")
            api_key = (openai_api_key or self.openai_api_key).strip()
            raw_model = (openai_model or self.openai_model).strip()
            if not api_key:
                return {"success": False, "error": "Не указан API ключ OpenAI-совместимого провайдера"}

            norm_model = normalize_openai_model_name(raw_model, base_url)
            candidates = [norm_model]
            if raw_model != norm_model and raw_model not in candidates:
                candidates.insert(0, raw_model)
            for m in OPENAI_FALLBACK_MODELS:
                if m not in candidates:
                    candidates.append(m)

            last_error = ""
            for model_name in candidates:
                url = f"{base_url}/chat/completions"
                payload = {
                    "model": model_name,
                    "messages": [{"role": "user", "content": "Тест связи. Ответь одним словом: РАБОТАЕТ"}],
                    "temperature": 0.1,
                    "max_tokens": 20
                }
                headers = {
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
                }

                try:
                    async with httpx.AsyncClient(timeout=10.0) as client:
                        resp = await client.post(url, json=payload, headers=headers)
                        latency = round((time.time() - start_t) * 1000, 1)
                        if resp.status_code == 200:
                            data = resp.json()
                            reply = data.get("choices", [{}])[0].get("message", {}).get("content", "").strip()
                            switched_note = ""
                            if model_name != raw_model:
                                switched_note = f" (автоматически скорректировано с «{raw_model}» на «{model_name}»)"
                            self.openai_model = model_name
                            return {
                                "success": True,
                                "provider": f"OpenAI-Compatible ({base_url})",
                                "model": model_name,
                                "raw_requested_model": raw_model,
                                "fallback_applied": model_name != raw_model,
                                "latency_ms": latency,
                                "reply": reply,
                                "message": f"Связь установлена за {latency} мс! Модель {model_name}{switched_note} ответила: '{reply}'"
                            }
                        elif resp.status_code in [404, 502, 503]:
                            last_error = f"Модель {model_name} вернула код {resp.status_code}: {resp.text[:150]}"
                            continue
                        elif resp.status_code == 429:
                            last_error = f"Лимит запросов к {model_name} (429)"
                            continue
                        else:
                            last_error = f"Код {resp.status_code}: {resp.text[:180]}"
                except Exception as e:
                    last_error = f"Ошибка сети при обращении к {model_name}: {str(e)}"

            return {"success": False, "error": f"Ни одна модель провайдера не ответила. Последняя ошибка: {last_error}"}

        elif provider == "heuristic":
            # Проверка эвристического автономного режима
            return {
                "success": True,
                "provider": "Автономный эвристический движок (Без ИИ)",
                "latency_ms": 0.1,
                "message": "Эвристический анализатор активен: мгновенный regex-скоринг бюджета, фильтр спам-прокладок и шаблоны питчей работают с нулевой задержкой."
            }

        return {"success": False, "error": "Неизвестный провайдер"}

    async def translate_to_russian(self, text: str) -> Optional[str]:
        """
        Переводит текст с любого иностранного языка на естественный русский.
        Использует пул ключей Gemini (или OpenAI fallback).
        """
        if not text or not is_foreign_text(text):
            return None

        prompt = (
            "Переведи текст сообщения на русский язык полностью и точно.\n"
            "Сохраняй смысл, юзернеймы (@...), телефоны и ссылки.\n"
            "Не добавляй отсебятины, пояснений и кавычек. Выведи только полный русский перевод:\n\n"
            f"{text}"
        )

        # 1. Пробуем Gemini
        if self.gemini_pool.keys:
            candidates = [self.gemini_model]
            for m in GEMINI_FALLBACK_MODELS:
                if m not in candidates:
                    candidates.append(m)

            for _ in range(min(3, len(self.gemini_pool.keys))):
                key = self.gemini_pool.get_active_key()
                if not key:
                    break
                for model in candidates:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
                    payload = {
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"temperature": 0.1, "maxOutputTokens": 600}
                    }
                    try:
                        async with httpx.AsyncClient(timeout=10.0) as client:
                            resp = await client.post(url, json=payload)
                            if resp.status_code == 200:
                                data = resp.json()
                                parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                                texts = [p.get("text", "").strip() for p in parts if p.get("text")]
                                res = " ".join(texts).strip()
                                if res:
                                    return res
                            elif resp.status_code == 429:
                                self.gemini_pool.mark_key_exhausted(key, cooldown_seconds=60)
                                break
                    except Exception:
                        continue

        # 2. Фолбэк на OpenAI-совместимый API (через единый защищенный клиент и rate-limiter)
        if self.openai_api_key and self.active_provider in ["auto", "openai"]:
            translated, _ = await self._call_openai_chat(
                messages=[{"role": "user", "content": prompt}],
                temperature=0.1,
                max_tokens=600,
                timeout=10.0,
            )
            if translated:
                return translated

        return None

    async def analyze_and_pitch(self, raw_text: str, source_channel: str = "@freelance_feed") -> Dict[str, Any]:
        """
        Комплексный анализ заказа:
        - Если ИИ не подключен / ошибка: мгновенный fallback на детерминированный скоринг.
        - Если ИИ подключен: расширенный анализ задачи и персонализированный отклик.
        """
        # 1. Всегда прогоняем через базовый эвристический скоринг
        heuristic_res = evaluate_order(raw_text, source_channel=source_channel)

        # Если это спам-прокладка или явно отсеянный заказ — ИИ даже не тратит токены
        if heuristic_res["status"] in ["SCAM_PROCLADKA", "REJECTED"]:
            heuristic_res["ai_used"] = False
            heuristic_res["ai_model"] = None
            return heuristic_res

        # Если выбран режим «только эвристика» или ключей нет
        if self.active_provider == "heuristic" or (not self.gemini_pool.keys and not self.openai_api_key):
            heuristic_res["ai_used"] = False
            heuristic_res["ai_model"] = "heuristic_v1"
            return heuristic_res

        # 2. Пытаемся сгенерировать отклик (если включено в настройках)
        # ИИ-верификация запускается отдельно самым последним шагом после фильтра целевых ниш
        if getattr(settings, "generate_pitches", False) and heuristic_res.get("status") != "REJECTED":
            ai_pitch = await self._generate_ai_pitch(raw_text, heuristic_res)
            if ai_pitch:
                heuristic_res["proposed_pitch"] = ai_pitch
        else:
            heuristic_res["proposed_pitch"] = None

        return heuristic_res

    async def verify_order_with_ai(
        self,
        text: str,
        heuristic_res: Dict[str, Any],
        active_niches: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Финальная ИИ-верификация заказа ПОСЛЕ этапа фильтра целевых ниш.
        Использует легкую модель (Gemini 3.5 Flash / Flash Lite) в строгом JSON-режиме:
        - Проверяет, реальный ли это заказчик с ТЗ/бюджетом, или скрытая реклама/лид-магнит/продажа/непрофильный пост.
        - Учитывает мульти-специалистские заказы: если требуется несколько специалистов и среди них есть хотя бы одна ниша из active_niches, отбирает заказ и выбирает эту нишу.
        - Если это лид-магнит/спам или непрофильный пост: понижает статус до REJECTED, предотвращая попадание в «Отобранные».
        - При сбое API или режиме heuristic: прозрачный fallback на эвристику (zero crash).
        """
        if self.active_provider == "heuristic" or (not self.gemini_pool.keys and not self.openai_api_key):
            heuristic_res["ai_used"] = False
            return heuristic_res

        # Кэш верификации одинаковых текстов (экономия квоты при повторных прогонах)
        cache_key = hashlib.md5(f"{text[:1500]}|{','.join(sorted(active_niches or []))}".encode("utf-8")).hexdigest()
        cached_entry = self._verify_cache.get(cache_key)
        if cached_entry and (time.monotonic() - cached_entry[0]) < 21600.0:
            merged = dict(heuristic_res)
            merged.update(cached_entry[1])
            return merged

        few_shot_block = ""
        try:
            from services.niche_learning import get_few_shot_niche_examples
            few_shot_block = await get_few_shot_niche_examples(limit=25)
        except Exception:
            pass

        from services.scoring import CANONICAL_TARGET_NICHES
        allowed_niches_str = "\n".join(f"- {n}" for n in CANONICAL_TARGET_NICHES)
        active_niches_block = ""
        if active_niches:
            active_str = "\n".join(f"- {n}" for n in active_niches)
            active_niches_block = (
                "ВКЛЮЧЕННЫЕ К ОТКЛИКУ ЦЕЛЕВЫЕ НИШИ ФАУНДЕРА:\n"
                f"{active_str}\n"
                "ПРАВИЛО МУЛЬТИ-ЗАКАЗОВ И ПРОФИЛЬНОСТИ:\n"
                "- Если в заказе требуется сразу несколько специалистов и среди них присутствует ХОТЯ БЫ ОДНА подходящая специализация из включенных целевых ниш выше, заказ СЧИТАЕТСЯ целевым (is_real_client_order: true), а в market_niche укажи именно эту подходящую целевую нишу.\n"
                "- Если пост НЕ содержит реального заказа ни по одной из включенных целевых ниш (например, непрофильный найм вроде Scrum Master, бухгалтер, менеджер по продажам, юрист, оффлайн-вакансия), ставь is_real_client_order: false, category: 'non_target' или укажи точную непрофильную рубрику из общего списка.\n\n"
            )

        prompt = (
            "Ты — строгий AI-аудитор заказов freelance биржи.\n"
            "Определи, является ли этот пост РЕАЛЬНЫМ заказом/вакансией от заказчика, который ищет исполнителя и готов платить деньги за разработку/дизайн/услуги, ИЛИ это реклама/спам/продажа/экспертный пост/лид-магнит/предложение услуг исполнителя/непрофильный пост.\n"
            "ВАЖНО: Шаблоны вроде «Возьмем в команду», «Берем в команду», «Набор в команду», нецелевой рекрутинг в агентства без конкретного ТЗ/бюджета, а также штатные корпоративные вакансии (full-time найм на оклад в ИТ-компании/банки вроде CMO, DevOps, Java, Tech Lead, Product Manager без разового фриланс-заказа/ТЗ) строго считай нецелевыми (is_real_client_order: false, category: 'spam').\n\n"
            f"{active_niches_block}"
            "СТРОГО ВЫБИРАЙ market_niche ТОЛЬКО ИЗ СПИСКА РАЗРЕШЕННЫХ РУБРИК:\n"
            f"{allowed_niches_str}\n\n"
            "ПРАВИЛО ПРИОРИТЕТА СПЕЦИАЛИЗАЦИЙ (строго следуй ему, даже если автор использовал общее слово маркетолог/дизайнер):\n"
            "1. Закупка рекламы, посевы, реклама у блогеров -> «Закупщик рекламы» (даже если в тексте написано менеджер-маркетолог!).\n"
            "2. Таргет, таргетолог, VK Ads, Telegram Ads -> «Таргетированная реклама» (даже если написано маркетолог или лидогенератор!).\n"
            "3. Авитолог, продвижение на Авито -> «Авитологи» (даже если написано маркетолог!).\n"
            "4. Маркетплейсы, менеджер маркетплейса, карточки WB/Ozon, SEO карточек -> «Менеджеры маркетплейсов».\n"
            "5. Сценарист, копирайтер, написание текстов -> «Копирайтинг & Сценарии».\n"
            "6. Рилсмейкер, монтажер, reels, shorts, моушен -> «Видеомонтаж & Reels».\n"
            "7. Рубрику «Маркетолог» выбирай ТОЛЬКО если ищут маркетолога на общую стратегию без конкретной узкой специализации выше.\n\n"
            f"{few_shot_block}\n"
            f"Текст поста:\n{text[:1500]}\n\n"
            "ПРАВИЛО ДЛЯ demo_offer:\n"
            "Если is_real_client_order = true, напиши 1–2 конкретных живых предложения на русском от лица исполнителя с предложением бесплатного демо/первого шага именно под эту задачу (без канцелярита и воды):\n"
            "- Для сайтов, лендингов, дизайна/верстки: предложи бесплатно сделать прототип или дизайн первого экрана до оплаты.\n"
            "- Для Telegram-ботов, Mini App, автоматизации: предложи бесплатно собрать и показать демо-прототип сценария или ключевой механики.\n"
            "- Для парсинга и скриптов сбора данных: предложи бесплатно спарсить первые 20–30 тестовых строк в Excel/CSV.\n"
            "- Для настройки рекламы, Директа, таргета, SEO: предложи бесплатный экспресс-аудит и 3–5 конкретных точек роста.\n"
            "- Для дизайна карточек WB/Ozon, логотипов, Reels/видео: предложи бесплатный концепт первого слайда/набросок.\n"
            "- Для прочих задач: предложи бесплатный короткий тестовый фрагмент, структуру или разбор задачи.\n"
            "Если is_real_client_order = false, верни \"demo_offer\": \"\".\n\n"
            "Ответь СТРОГО в формате JSON без разметки и кавычек markdown:\n"
            "{\n"
            '  "is_real_client_order": true,\n'
            '  "confidence": 95,\n'
            '  "category": "client_order",\n'
            '  "market_niche": "Выбранная рубрика из списка",\n'
            '  "reason": "Краткое объяснение на русском",\n'
            '  "demo_offer": "Конкретное предложение бесплатного демо под задачу"\n'
            "}"
        )

        # 1. Попытка через Google Gemini (пул ключей с авторотацией)
        if self.gemini_pool.keys and self.active_provider in ["auto", "gemini"]:
            candidates = [self.gemini_model]
            for m in GEMINI_FALLBACK_MODELS:
                if m not in candidates:
                    candidates.append(m)

            for _ in range(min(3, len(self.gemini_pool.keys))):
                key = self.gemini_pool.get_active_key()
                if not key:
                    break

                for model_name in candidates:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={key}"
                    payload = {
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {
                            "temperature": 0.1,
                            "maxOutputTokens": 420,
                            "responseMimeType": "application/json"
                        }
                    }
                    try:
                        async with httpx.AsyncClient(timeout=10.0) as client:
                            resp = await client.post(url, json=payload)
                            if resp.status_code == 200:
                                data = resp.json()
                                parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                                raw_json = "".join(p.get("text", "") for p in parts if p.get("text")).strip()
                                parsed = json.loads(raw_json)

                                is_real = parsed.get("is_real_client_order", True)
                                reason = parsed.get("reason") or "Проверено ИИ"
                                niche = parsed.get("market_niche")
                                demo_offer = (parsed.get("demo_offer") or "").strip()

                                heuristic_res["ai_verified"] = is_real
                                heuristic_res["ai_used"] = True
                                heuristic_res["ai_model"] = model_name

                                if not is_real:
                                    heuristic_res["status"] = "REJECTED"
                                    heuristic_res["score"] = 10
                                    heuristic_res["score_reason"] = f"[ИИ Спам-Фильтр]: {reason}"
                                else:
                                    heuristic_res["score_reason"] = f"[ИИ Подтверждено]: {reason}"
                                    if niche and niche in CANONICAL_TARGET_NICHES:
                                        heuristic_res["market_niche"] = niche
                                    if demo_offer:
                                        heuristic_res["demo_offer"] = demo_offer

                                return heuristic_res
                            elif resp.status_code in [429, 500, 502, 503, 504]:
                                continue
                    except Exception:
                        continue

        # 2. Попытка через OpenAI-совместимый API (через единый защищенный клиент и rate-limiter)
        if self.openai_api_key and self.active_provider in ["auto", "openai"]:
            raw_json, used_model = await self._call_openai_chat(
                messages=[{"role": "user", "content": prompt}],
                temperature=0.1,
                max_tokens=420,
                response_format={"type": "json_object"},
                timeout=12.0,
            )
            if raw_json:
                parsed = extract_json_object(raw_json)
                if parsed:
                    is_real = parsed.get("is_real_client_order", True)
                    reason = parsed.get("reason") or "Проверено ИИ"
                    niche = parsed.get("market_niche")
                    demo_offer = (parsed.get("demo_offer") or "").strip()

                    heuristic_res["ai_verified"] = is_real
                    heuristic_res["ai_used"] = True
                    heuristic_res["ai_model"] = used_model

                    if not is_real:
                        heuristic_res["status"] = "REJECTED"
                        heuristic_res["score"] = 10
                        heuristic_res["score_reason"] = f"[ИИ Спам-Фильтр]: {reason}"
                    else:
                        heuristic_res["score_reason"] = f"[ИИ Подтверждено]: {reason}"
                        if niche and niche in CANONICAL_TARGET_NICHES:
                            heuristic_res["market_niche"] = niche
                        if demo_offer:
                            heuristic_res["demo_offer"] = demo_offer

                    if len(self._verify_cache) >= 500:
                        self._verify_cache.clear()
                    self._verify_cache[cache_key] = (
                        time.monotonic(),
                        {
                            "ai_verified": heuristic_res["ai_verified"],
                            "ai_used": True,
                            "ai_model": used_model,
                            "status": heuristic_res["status"],
                            "score": heuristic_res["score"],
                            "score_reason": heuristic_res["score_reason"],
                            "market_niche": heuristic_res["market_niche"],
                            "demo_offer": heuristic_res.get("demo_offer"),
                        },
                    )
                    return heuristic_res

        # При сбое ИИ - мягкий фоллбэк на эвристику
        heuristic_res["ai_used"] = False
        return heuristic_res

    async def _generate_ai_pitch(self, text: str, heuristic_res: Dict[str, Any]) -> Optional[str]:
        """Генерирует живой питч через ИИ с ротацией ключей и авто-fallback моделей."""
        prompt = (
            f"Ты — опытный соло-разработчик Python / Telegram боты / парсеры. Напиши короткий (2-4 предложения), "
            f"живой и убедительный отклик в ЛС на следующий заказ фриланса. "
            f"Никакого слопа, никаких 'Здравствуйте, меня зовут...', без канцеляризмов. "
            f"Сразу к сути: техническая уверенность, конкретное предложение, вопрос по задаче.\n\n"
            f"Заказ:\n{text}\n\n"
            f"Оценка бюджета: {heuristic_res.get('budget_raw') or 'Договорная'}.\n"
            f"Отклик:"
        )

        # Пробуем Gemini
        if self.gemini_pool.keys and self.active_provider in ["auto", "gemini"]:
            candidates = [self.gemini_model]
            for m in GEMINI_FALLBACK_MODELS:
                if m not in candidates:
                    candidates.append(m)

            for _ in range(min(3, len(self.gemini_pool.keys))):
                key = self.gemini_pool.get_active_key()
                if not key:
                    break

                for model_name in candidates:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={key}"
                    try:
                        async with httpx.AsyncClient(timeout=15.0) as client:
                            resp = await client.post(url, json={
                                "contents": [{"parts": [{"text": prompt}]}],
                                "generationConfig": {
                                    "temperature": 0.4,
                                    "maxOutputTokens": 350,
                                    "thinkingConfig": {"thinkingBudget": 0}
                                }
                            })
                            if resp.status_code == 200:
                                data = resp.json()
                                parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                                texts = [p.get("text", "").strip() for p in parts if p.get("text")]
                                if texts:
                                    self.gemini_model = model_name
                                    return "\n".join(texts)
                            elif resp.status_code == 404:
                                continue
                            elif resp.status_code in [429, 500, 502, 503, 504]:
                                continue
                    except Exception:
                        continue

        # Пробуем OpenAI-совместимый (через единый защищенный клиент и rate-limiter)
        if self.openai_api_key and self.active_provider in ["auto", "openai"]:
            content, _ = await self._call_openai_chat(
                messages=[{"role": "user", "content": prompt}],
                temperature=0.4,
                max_tokens=250,
                timeout=12.0,
            )
            if content:
                return content

        return None

    def save_settings_to_env(
        self,
        gemini_keys_raw: Optional[str] = None,
        gemini_model: Optional[str] = None,
        openai_base_url: Optional[str] = None,
        openai_api_key: Optional[str] = None,
        openai_model: Optional[str] = None,
        ai_provider: Optional[str] = None,
        generate_pitches: Optional[bool] = None
    ):
        """Сохраняет настройки ИИ-провайдеров в файл .env."""
        env_path = ".env"
        lines = []
        if os.path.exists(env_path):
            with open(env_path, "r", encoding="utf-8") as f:
                lines = f.readlines()

        if gemini_keys_raw and gemini_keys_raw.strip():
            self.gemini_pool.set_keys(gemini_keys_raw)

        if gemini_model and gemini_model.strip():
            self.gemini_model = gemini_model.strip()

        if openai_base_url is not None and openai_base_url.strip():
            self.openai_base_url = openai_base_url.rstrip("/")

        if openai_api_key is not None:
            self.openai_api_key = openai_api_key.strip()

        if openai_model is not None and openai_model.strip():
            self.openai_model = normalize_openai_model_name(openai_model.strip(), self.openai_base_url)

        if ai_provider is not None and ai_provider.strip():
            self.active_provider = ai_provider.strip()

        if generate_pitches is not None:
            settings.generate_pitches = bool(generate_pitches)

        self._openai_cooldown_until = 0.0
        self._unavailable_openai_models.clear()
        self._verify_cache.clear()
        self.last_error_type = None
        self.last_error = None

        updates = {
            "GEMINI_API_KEYS": ",".join(self.gemini_pool.keys),
            "GEMINI_MODEL": self.gemini_model,
            "OPENAI_BASE_URL": self.openai_base_url,
            "OPENAI_API_KEY": self.openai_api_key,
            "OPENAI_MODEL": self.openai_model,
            "AI_PROVIDER": self.active_provider,
            "GENERATE_PITCHES": "true" if getattr(settings, "generate_pitches", False) else "false"
        }

        # Сохраняем в рабочий .env и в прод /home/vibeforge/projects/freelance-hunter/.env
        target_paths = [".env", "/home/vibeforge/projects/freelance-hunter/.env"]
        for p in target_paths:
            try:
                curr_lines = []
                if os.path.exists(p):
                    with open(p, "r", encoding="utf-8") as f:
                        curr_lines = f.readlines()
                found = set()
                new_lines = []
                for line in curr_lines:
                    matched = False
                    for k, v in updates.items():
                        if line.startswith(f"{k}="):
                            new_lines.append(f"{k}={v}\n")
                            found.add(k)
                            matched = True
                            break
                    if not matched:
                        new_lines.append(line)
                for k, v in updates.items():
                    if k not in found:
                        new_lines.append(f"{k}={v}\n")
                with open(p, "w", encoding="utf-8") as f:
                    f.writelines(new_lines)
            except Exception:
                pass

    async def fetch_available_openai_models(self) -> Dict[str, Any]:
        """
        Обращается к эндпоинту GET /models текущего провайдера и возвращает список моделей
        с разделением на рекомендованные/проверенные и полный список.
        """
        recommended_preset = [
            {"id": "glm-5.3", "title": "GLM 5.3", "desc": "Флагман Noir Light (глубокий анализ, рассуждения)", "badge": "Флагман", "speed": "2.2s", "status": "active"},
            {"id": "glm-4-flash", "title": "GLM 4 Flash", "desc": "Сверхбыстрый анализ без задержек", "badge": "Быстрый", "speed": "0.9s", "status": "active"},
            {"id": "qwen3.8-27b", "title": "Qwen 3.8 27B", "desc": "Высокая точность русского языка", "badge": "Точный", "speed": "1.1s", "status": "active"},
            {"id": "laguna", "title": "Laguna", "desc": "Рекордная скорость отклика", "badge": "0.6s", "speed": "0.6s", "status": "active"},
            {"id": "agnes-3.0-flash", "title": "Agnes 3.0 Flash", "desc": "Легкий быстрый Flash", "badge": "Flash", "speed": "0.8s", "status": "active"},
            {"id": "kimi-k3", "title": "Kimi K3", "desc": "Стабильная базовая модель", "badge": "Kimi", "speed": "2.4s", "status": "active"}
        ]

        if not self.openai_api_key:
            return {
                "success": True,
                "provider": self.openai_base_url,
                "current_model": self.openai_model,
                "recommended": recommended_preset,
                "all_models": [m["id"] for m in recommended_preset]
            }

        url = f"{self.openai_base_url}/models"
        headers = {
            "Authorization": f"Bearer {self.openai_api_key}",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.get(url, headers=headers)
                if resp.status_code == 200:
                    data = resp.json()
                    all_ids = [m.get("id") for m in data.get("data", []) if m.get("id")]
                    return {
                        "success": True,
                        "provider": self.openai_base_url,
                        "current_model": self.openai_model,
                        "recommended": recommended_preset,
                        "all_models": sorted(all_ids)
                    }
        except Exception:
            pass

        return {
            "success": True,
            "provider": self.openai_base_url,
            "current_model": self.openai_model,
            "recommended": recommended_preset,
            "all_models": [m["id"] for m in recommended_preset]
        }

        found = set()
        new_lines = []
        for line in lines:
            matched = False
            for k, v in updates.items():
                if line.startswith(f"{k}="):
                    new_lines.append(f"{k}={v}\n")
                    found.add(k)
                    matched = True
                    break
            if not matched:
                new_lines.append(line)

        for k, v in updates.items():
            if k not in found:
                new_lines.append(f"{k}={v}\n")

        with open(env_path, "w", encoding="utf-8") as f:
            f.writelines(new_lines)


ai_service = AIService()
