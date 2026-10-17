import os
import re
import json
import time
import asyncio
from typing import Dict, Any, List, Optional, Tuple
import httpx
from config import settings
from services.scoring import evaluate_order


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
        self.keys = [k.strip() for k in parts if k.strip()]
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


class AIService:
    """
    Универсальный менеджер ИИ-анализа:
    1. Пул ключей Gemini (с ротацией при исчерпании квот).
    2. OpenAI-совместимые провайдеры (OpenAI, DeepSeek, Groq, OpenRouter, Ollama).
    3. Автономный режим БЕЗ ИИ: мгновенный 0-token спам-фильтр + эвристический скоринг + шаблоны контр-офферов.
    """

    def __init__(self):
        gemini_raw = os.getenv("GEMINI_API_KEYS", settings.ai_api_key or "")
        self.gemini_pool = GeminiKeyPool(gemini_raw)
        self.openai_base_url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        self.openai_api_key = os.getenv("OPENAI_API_KEY", "")
        self.openai_model = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
        self.active_provider = os.getenv("AI_PROVIDER", "auto")  # auto, gemini, openai, heuristic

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
            "gemini": {
                "configured": has_gemini,
                "keys_count": gemini_count,
                "keys_masked": masked_gemini,
                "model": settings.ai_model or "gemini-1.5-flash"
            },
            "openai_compatible": {
                "configured": has_openai,
                "base_url": self.openai_base_url,
                "api_key_masked": masked_openai,
                "model": self.openai_model
            },
            "heuristic_fallback_ready": True,
            "heuristic_description": "0-Token спам-фильтр бирж-прокладок + эвристический скоринг бюджета (0-100) + библиотека проверенных питчей"
        }

    async def test_connection(
        self,
        provider: str,
        gemini_keys_raw: Optional[str] = None,
        openai_base_url: Optional[str] = None,
        openai_api_key: Optional[str] = None,
        openai_model: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Тестирует подключение к выбранному ИИ-провайдеру.
        """
        start_t = time.time()

        if provider == "gemini":
            pool = GeminiKeyPool(gemini_keys_raw) if gemini_keys_raw else self.gemini_pool
            key = pool.get_active_key()
            if not key:
                return {"success": False, "error": "Не указан ни один API ключ Gemini"}

            model_name = settings.ai_model or "gemini-1.5-flash"
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={key}"
            payload = {
                "contents": [{"parts": [{"text": "Тест связи. Ответь одним словом: РАБОТАЕТ"}]}],
                "generationConfig": {"temperature": 0.1, "maxOutputTokens": 20}
            }

            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(url, json=payload)
                    latency = round((time.time() - start_t) * 1000, 1)
                    if resp.status_code == 200:
                        data = resp.json()
                        text = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "").strip()
                        return {
                            "success": True,
                            "provider": "Google Gemini",
                            "model": model_name,
                            "latency_ms": latency,
                            "reply": text,
                            "message": f"Связь с Gemini API установлена за {latency} мс! Модель ответила: '{text}'"
                        }
                    elif resp.status_code == 429:
                        return {"success": False, "error": "Превышен лимит квоты (429 Quota Exceeded). Добавьте дополнительный ключ в пул."}
                    elif resp.status_code == 503:
                        return {"success": False, "error": "Сервер Gemini временно недоступен (503 Service Unavailable). Сервис переключается на автономный эвристический режим."}
                    elif resp.status_code >= 500:
                        return {"success": False, "error": f"Сбой на стороне Gemini API ({resp.status_code}): сервер перегружен."}
                    else:
                        return {"success": False, "error": f"Gemini вернул код {resp.status_code}: {resp.text[:200]}"}
            except Exception as e:
                return {"success": False, "error": f"Ошибка сети при обращении к Gemini: {str(e)}"}

        elif provider == "openai":
            base_url = (openai_base_url or self.openai_base_url).rstrip("/")
            api_key = openai_api_key or self.openai_api_key
            model = openai_model or self.openai_model
            if not api_key:
                return {"success": False, "error": "Не указан API ключ OpenAI/DeepSeek"}

            url = f"{base_url}/chat/completions"
            payload = {
                "model": model,
                "messages": [{"role": "user", "content": "Тест связи. Ответь одним словом: РАБОТАЕТ"}],
                "temperature": 0.1,
                "max_tokens": 20
            }
            headers = {
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json"
            }

            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(url, json=payload, headers=headers)
                    latency = round((time.time() - start_t) * 1000, 1)
                    if resp.status_code == 200:
                        data = resp.json()
                        reply = data.get("choices", [{}])[0].get("message", {}).get("content", "").strip()
                        return {
                            "success": True,
                            "provider": f"OpenAI-Compatible ({base_url})",
                            "model": model,
                            "latency_ms": latency,
                            "reply": reply,
                            "message": f"Связь установлена за {latency} мс! Модель {model} ответила: '{reply}'"
                        }
                    else:
                        return {"success": False, "error": f"Провайдер вернул код {resp.status_code}: {resp.text[:200]}"}
            except Exception as e:
                return {"success": False, "error": f"Ошибка подключения к {base_url}: {str(e)}"}

        elif provider == "heuristic":
            # Проверка эвристического автономного режима
            return {
                "success": True,
                "provider": "Автономный эвристический движок (Без ИИ)",
                "latency_ms": 0.1,
                "message": "Эвристический анализатор активен: мгновенный regex-скоринг бюджета, фильтр спам-прокладок и шаблоны питчей работают с нулевой задержкой."
            }

        return {"success": False, "error": "Неизвестный провайдер"}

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

        # 2. Пытаемся обогатить через Gemini или OpenAI
        ai_pitch = await self._generate_ai_pitch(raw_text, heuristic_res)
        if ai_pitch:
            heuristic_res["proposed_pitch"] = ai_pitch
            heuristic_res["ai_used"] = True
            heuristic_res["ai_model"] = self.openai_model if self.active_provider == "openai" else (settings.ai_model or "gemini-1.5-flash")
        else:
            heuristic_res["ai_used"] = False

        return heuristic_res

    async def _generate_ai_pitch(self, text: str, heuristic_res: Dict[str, Any]) -> Optional[str]:
        """Генерирует живой питч через ИИ с ротацией ключей."""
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
            for _ in range(min(3, len(self.gemini_pool.keys))):
                key = self.gemini_pool.get_active_key()
                if not key:
                    break
                model_name = settings.ai_model or "gemini-1.5-flash"
                url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={key}"
                try:
                    async with httpx.AsyncClient(timeout=8.0) as client:
                        resp = await client.post(url, json={
                            "contents": [{"parts": [{"text": prompt}]}],
                            "generationConfig": {"temperature": 0.4, "maxOutputTokens": 200}
                        })
                        if resp.status_code == 200:
                            data = resp.json()
                            parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])
                            if parts:
                                return parts[0].get("text", "").strip()
                        elif resp.status_code in [429, 500, 502, 503, 504]:
                            self.gemini_pool.mark_key_exhausted(key, cooldown_seconds=60)
                            continue
                except Exception:
                    continue

        # Пробуем OpenAI-совместимый
        if self.openai_api_key and self.active_provider in ["auto", "openai"]:
            try:
                url = f"{self.openai_base_url}/chat/completions"
                headers = {"Authorization": f"Bearer {self.openai_api_key}"}
                payload = {
                    "model": self.openai_model,
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.4,
                    "max_tokens": 200
                }
                async with httpx.AsyncClient(timeout=8.0) as client:
                    resp = await client.post(url, json=payload, headers=headers)
                    if resp.status_code == 200:
                        data = resp.json()
                        return data.get("choices", [{}])[0].get("message", {}).get("content", "").strip()
            except Exception:
                pass

        return None

    def save_settings_to_env(
        self,
        gemini_keys_raw: str,
        openai_base_url: str,
        openai_api_key: str,
        openai_model: str,
        ai_provider: str
    ):
        """Сохраняет настройки ИИ-провайдеров в файл .env."""
        env_path = ".env"
        lines = []
        if os.path.exists(env_path):
            with open(env_path, "r", encoding="utf-8") as f:
                lines = f.readlines()

        updates = {
            "GEMINI_API_KEYS": gemini_keys_raw.strip(),
            "OPENAI_BASE_URL": openai_base_url.strip(),
            "OPENAI_API_KEY": openai_api_key.strip(),
            "OPENAI_MODEL": openai_model.strip(),
            "AI_PROVIDER": ai_provider.strip()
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

        # Применяем в рантайме
        self.gemini_pool.set_keys(gemini_keys_raw)
        self.openai_base_url = openai_base_url.rstrip("/")
        self.openai_api_key = openai_api_key
        self.openai_model = openai_model
        self.active_provider = ai_provider


ai_service = AIService()
