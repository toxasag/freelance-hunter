import asyncio
import json
import httpx
import pytest

from services.ai_service import AIService, AsyncRateLimiter


class _FakeResp:
    def __init__(self, status_code: int, json_data=None, text: str = "", headers=None):
        self.status_code = status_code
        self._json = json_data
        self.text = text or (json.dumps(json_data) if json_data is not None else "")
        self.headers = headers or {}

    def json(self):
        return self._json


@pytest.mark.asyncio
async def test_403_triggers_cooldown_without_model_storm(monkeypatch):
    """При 403 Forbidden цикл по fallback-моделям прерывается после 1 запроса и включается cooldown."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"

    calls = []

    class FakeClient:
        is_closed = False

        async def post(self, url, json=None, headers=None, timeout=None):
            calls.append(json["model"])
            return _FakeResp(403, text="<html>403 Forbidden</html>")

    monkeypatch.setattr(svc, "_get_http_client", lambda timeout=12.0: FakeClient())
    svc._rate_limiter = AsyncRateLimiter(max_rpm=100, min_interval=0.0, max_concurrency=2)

    content, model = await svc._call_openai_chat([{"role": "user", "content": "ping"}])
    assert content is None
    assert model is None
    assert len(calls) == 1
    assert svc.last_error_type == "403_waf_or_ip_ban"
    assert svc._openai_cooldown_until > 0

    # Повторный вызов в период cooldown не делает HTTP-запрос
    content2, _ = await svc._call_openai_chat([{"role": "user", "content": "ping2"}])
    assert content2 is None
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_429_day_limit_stops_immediately(monkeypatch):
    """При 429 day_limit перебор моделей останавливается сразу и ставится cooldown."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"

    calls = []

    class FakeClient:
        is_closed = False

        async def post(self, url, json=None, headers=None, timeout=None):
            calls.append(json["model"])
            return _FakeResp(
                429,
                json_data={"error": {"message": "Дневной лимит запросов исчерпан (5000/сутки)", "code": "day_limit"}}
            )

    monkeypatch.setattr(svc, "_get_http_client", lambda timeout=12.0: FakeClient())
    svc._rate_limiter = AsyncRateLimiter(max_rpm=100, min_interval=0.0, max_concurrency=2)

    content, _ = await svc._call_openai_chat([{"role": "user", "content": "ping"}])
    assert content is None
    assert len(calls) == 1
    assert svc.last_error_type == "429_day_limit"


@pytest.mark.asyncio
async def test_429_rate_limit_and_timeout_retry_recovers(monkeypatch):
    """Временный 429 (без day_limit) и timeout делают backoff-повтор и успешно восстанавливаются."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"
    svc.openai_model = "qwen-plus-latest"

    attempts = {"n": 0}

    class FakeClient:
        is_closed = False

        async def post(self, url, json=None, headers=None, timeout=None):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise httpx.ReadTimeout("timeout")
            if attempts["n"] == 2:
                return _FakeResp(429, json_data={"error": {"message": "Too many requests", "code": "rate_limit"}})
            return _FakeResp(200, json_data={"choices": [{"message": {"content": "OK"}}]})

    monkeypatch.setattr(svc, "_get_http_client", lambda timeout=12.0: FakeClient())
    svc._rate_limiter = AsyncRateLimiter(max_rpm=100, min_interval=0.0, max_concurrency=2)

    # Ускорим sleep в тесте
    async def fast_sleep(_):
        return None

    monkeypatch.setattr("services.ai_service.asyncio.sleep", fast_sleep)

    content, model = await svc._call_openai_chat([{"role": "user", "content": "ping"}], max_retries_per_model=2)
    assert content == "OK"
    assert model == "qwen-plus-latest"
    assert attempts["n"] == 3
    assert svc.last_error_type is None


@pytest.mark.asyncio
async def test_rate_limiter_enforces_concurrency_and_interval():
    """AsyncRateLimiter ограничивает параллелизм Semaphore и соблюдает min_interval."""
    limiter = AsyncRateLimiter(max_rpm=60, min_interval=0.04, max_concurrency=2)
    active = 0
    max_seen = 0

    async def worker():
        nonlocal active, max_seen
        async with limiter.slot():
            active += 1
            max_seen = max(max_seen, active)
            await asyncio.sleep(0.02)
            active -= 1

    await asyncio.gather(*[worker() for _ in range(5)])
    assert max_seen <= 2
    assert limiter.total_requests == 5
    assert limiter.throttled_count >= 1


@pytest.mark.asyncio
async def test_429_respects_retry_after_header(monkeypatch):
    """При 429 с заголовком Retry-After задержка backoff учитывает значение Retry-After."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"
    svc.openai_model = "qwen-plus-latest"

    attempts = {"n": 0}
    sleeps = []

    class FakeClient:
        is_closed = False

        async def post(self, url, json=None, headers=None, timeout=None):
            attempts["n"] += 1
            if attempts["n"] == 1:
                return _FakeResp(
                    429,
                    json_data={"error": {"message": "Rate limit", "code": "rate_limit"}},
                    headers={"Retry-After": "1.5"},
                )
            return _FakeResp(200, json_data={"choices": [{"message": {"content": "OK"}}]})

    async def capture_sleep(sec):
        sleeps.append(sec)

    monkeypatch.setattr(svc, "_get_http_client", lambda timeout=12.0: FakeClient())
    monkeypatch.setattr("services.ai_service.asyncio.sleep", capture_sleep)
    svc._rate_limiter = AsyncRateLimiter(max_rpm=100, min_interval=0.0, max_concurrency=2)

    content, _ = await svc._call_openai_chat([{"role": "user", "content": "ping"}], max_retries_per_model=1)
    assert content == "OK"
    assert attempts["n"] == 2
    assert any(s >= 1.5 for s in sleeps)


@pytest.mark.asyncio
async def test_verify_order_uses_cache_on_repeat(monkeypatch):
    """Повторная верификация одинакового текста берется из кэша без лишнего HTTP-вызова."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"

    calls = {"n": 0}

    async def fake_chat(*args, **kwargs):
        calls["n"] += 1
        return json.dumps({
            "is_real_client_order": True,
            "confidence": 95,
            "category": "client_order",
            "market_niche": "Разработка ботов",
            "reason": "Тестовый заказ"
        }), "qwen-plus-latest"

    monkeypatch.setattr(svc, "_call_openai_chat", fake_chat)

    r1 = await svc.verify_order_with_ai("Нужен бот @user", {"score": 85, "status": "APPROVED", "market_niche": "Разработка ботов"}, active_niches=["Разработка ботов"])
    r2 = await svc.verify_order_with_ai("Нужен бот @user", {"score": 85, "status": "APPROVED", "market_niche": "Разработка ботов"}, active_niches=["Разработка ботов"])
    assert r1["ai_used"] is True
    assert r2["ai_used"] is True
    assert calls["n"] == 1


@pytest.mark.asyncio
async def test_403_model_not_in_plan_falls_back_to_next_model(monkeypatch):
    """При 403 model_not_in_plan модель пропускается и срабатывает следующая модель из fallback."""
    svc = AIService()
    svc.active_provider = "openai"
    svc.openai_api_key = "sk-dummy-test"
    svc.openai_base_url = "https://example.invalid/v1"
    svc.openai_model = "glm-5.3"

    tried = []

    class FakeClient:
        is_closed = False

        async def post(self, url, json=None, headers=None, timeout=None):
            m = json["model"]
            tried.append(m)
            if m == "glm-5.3":
                return _FakeResp(
                    403,
                    json_data={"error": {"message": "Модель glm-5.3 не входит в тариф Про.", "code": "model_not_in_plan"}},
                )
            return _FakeResp(200, json_data={"choices": [{"message": {"content": "OK"}}]})

    monkeypatch.setattr(svc, "_get_http_client", lambda timeout=12.0: FakeClient())
    svc._rate_limiter = AsyncRateLimiter(max_rpm=100, min_interval=0.0, max_concurrency=2)

    content, model = await svc._call_openai_chat([{"role": "user", "content": "ping"}])
    assert content == "OK"
    assert model == "qwen-plus-latest"
    assert tried == ["glm-5.3", "qwen-plus-latest"]
    assert "glm-5.3" in svc._unavailable_openai_models
    assert svc._openai_cooldown_until == 0.0


def test_parse_retry_after_from_russian_body():
    """Парсит задержку из русского сообщения провайдера (Повторите через 4 с)."""
    assert AIService._parse_retry_after(None, "Больше 60 запросов в минуту с аккаунта нельзя. Повторите через 4 с.") == 4.0
