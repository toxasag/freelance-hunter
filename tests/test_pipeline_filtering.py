import json
import pytest
from sqlalchemy import delete, select

from database.connection import init_db, get_db_session
from database.models import Order, SystemSetting
from services.scoring import classify_market_niches
from services.order_pipeline import process_incoming_message
from services.ai_service import ai_service


@pytest.mark.asyncio
async def test_multi_niche_order_selected_when_one_niche_matches(monkeypatch):
    """Мульти-нишевый заказ отбирается, если хотя бы одна его ниша входит в target_niches."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_multi_author"))
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        existing = (await session.execute(stmt)).scalars().first()
        old_val = existing.value if existing else None
        new_val = json.dumps(["Разработка ботов"], ensure_ascii=False)
        if existing:
            existing.value = new_val
        else:
            session.add(SystemSetting(key="target_niches", value=new_val))
        await session.commit()

    # Текст содержит и графический дизайн/копирайтинг, и разработку ботов
    text = "Ищем дизайнера логотипа, копирайтера и разработчика Telegram-бота на aiogram. Пишите в лс @test_multi_author"
    niches = classify_market_niches(text)
    assert "Разработка ботов" in niches

    called_after_filter = []

    async def fake_verify(eval_text, heuristic_res, active_niches=None):
        called_after_filter.append((heuristic_res.get("market_niche"), active_niches))
        heuristic_res["ai_used"] = True
        return heuristic_res

    monkeypatch.setattr(ai_service, "verify_order_with_ai", fake_verify)

    try:
        res = await process_incoming_message(
            source_channel="@test_multi_chan",
            raw_text=text,
            source_message_id=999001,
            author_username="test_multi_author"
        )
        assert res["market_niche"] == "Разработка ботов"
        assert res["status"] in ("APPROVED", "PENDING_APPROVAL")
        assert len(called_after_filter) == 1
        assert called_after_filter[0][0] == "Разработка ботов"
        assert called_after_filter[0][1] == ["Разработка ботов"]
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_multi_author"))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()


@pytest.mark.asyncio
async def test_ai_verification_runs_only_after_target_niches_filter(monkeypatch):
    """ИИ-верификация не вызывается для нецелевой ниши и отсекает непрофиль для целевой."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username.in_(["test_verify_order_author", "test_verify_order_author_2"])))
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        existing = (await session.execute(stmt)).scalars().first()
        old_val = existing.value if existing else None
        new_val = json.dumps(["Разработка ботов"], ensure_ascii=False)
        if existing:
            existing.value = new_val
        else:
            session.add(SystemSetting(key="target_niches", value=new_val))
        await session.commit()

    verify_calls = []

    async def fake_verify(eval_text, heuristic_res, active_niches=None):
        verify_calls.append(eval_text)
        heuristic_res["ai_used"] = True
        heuristic_res["status"] = "REJECTED"
        heuristic_res["score"] = 10
        heuristic_res["score_reason"] = "[ИИ Спам-Фильтр]: Непрофильный пост"
        return heuristic_res

    monkeypatch.setattr(ai_service, "verify_order_with_ai", fake_verify)

    try:
        # 1. Заказ в нецелевую нишу (SMM) — фильтр ниш отсекает до ИИ-верификации
        res_non_target = await process_incoming_message(
            source_channel="@test_verify_chan",
            raw_text="Нужен СММ специалист для ведения канала, пишите @test_verify_order_author",
            source_message_id=999002,
            author_username="test_verify_order_author"
        )
        assert res_non_target["status"] == "NEW"
        assert len(verify_calls) == 0

        # 2. Заказ в целевую нишу, но ИИ на последнем шаге отклоняет его
        res_rejected = await process_incoming_message(
            source_channel="@test_verify_chan",
            raw_text="Ищу разработчика телеграм бота под ключ для магазина, бюджет 30000 руб @test_verify_order_author_2",
            source_message_id=999003,
            author_username="test_verify_order_author_2"
        )
        assert len(verify_calls) == 1
        assert res_rejected["status"] == "REJECTED"
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username.in_(["test_verify_order_author", "test_verify_order_author_2"])))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()


def test_qualified_stage_hides_draft_pitch_in_ui():
    """На этапе Отобраны не показывается Черновик отклика в ЛС, а кнопка Сброс базы и отбраковка с обучением AI доступны."""
    with open("web/templates/index.html", "r", encoding="utf-8") as f:
        html = f.read()

    assert "Черновик отклика в ЛС:" not in html
    assert "Отправленный отклик в ЛС:" in html
    assert 'id="btnResetHarvest"' in html
    assert 'onclick="openResetModal()"' in html
    assert 'id="modalRejectOrder"' in html
    assert 'openRejectOrderModal(' in html
    assert 'quickDeleteOrder(' in html
    assert "document.getElementById('btnBatchSendQualified')" in html


@pytest.mark.asyncio
async def test_approve_order_blocks_already_sent_order():
    """Повторный вызов approve_order для уже отправленного заказа блокируется."""
    from datetime import datetime, timezone
    from services.approval_notifier import notifier

    await init_db()
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_already_sent_u"))
        order = Order(
            source_channel="@test_sent_ch",
            author_username="test_already_sent_u",
            lead_contact="@test_already_sent_u",
            raw_text="Разработка бота",
            clean_text="Разработка бота",
            score=85,
            status="SENT",
            lead_status="CONTACTED",
            sent_at=now,
            market_niche="Разработка ботов",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        oid = order.id

    try:
        res = await notifier.approve_order(oid)
        assert res["success"] is False
        assert "уже был отправлен" in res["error"]
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.id == oid))
            await session.commit()


@pytest.mark.asyncio
async def test_reject_order_with_ai_feedback():
    """Отбраковка заказа с комментарием сохраняет обучающий пример для ИИ и не банит автора при blacklist_author=False."""
    import httpx
    from datetime import datetime, timezone
    from web.app import app
    from services.niche_learning import get_niche_corrections, get_few_shot_niche_examples

    await init_db()
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_reject_feedback_user"))
        order = Order(
            source_channel="@test_reject_chan",
            author_username="test_reject_feedback_user",
            lead_contact="@test_reject_feedback_user",
            raw_text="Ищем Scrum Master в enterprise команду",
            clean_text="Ищем Scrum Master в enterprise команду",
            score=85,
            status="SENT",
            lead_status="CONTACTED",
            market_niche="Программирование & Кодинг",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            res = await client.post(
                f"/api/orders/{order_id}/stage",
                json={
                    "target_stage": "spam",
                    "comment": "Scrum Master это не разработка ПО",
                    "blacklist_author": False,
                    "train_ai": True
                }
            )
            assert res.status_code == 200
            data = res.json()
            assert data["success"] is True

        corrections = await get_niche_corrections(limit=5)
        assert any(c.get("order_id") == order_id and c.get("is_rejection") is True for c in corrections)
        few_shot = await get_few_shot_niche_examples(limit=5)
        assert "ОТБРАКОВАТЬ" in few_shot
        assert "Scrum Master это не разработка ПО" in few_shot
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.id == order_id))
            await session.commit()


@pytest.mark.asyncio
async def test_ai_failure_queues_retry_and_recovers(monkeypatch):
    """При сбое ИИ заказ попадает в NEEDS_REVIEW, а retry_failed_ai_verifications допроверяет его."""
    from services.order_pipeline import retry_failed_ai_verifications

    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_ai_retry_user"))
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        existing = (await session.execute(stmt)).scalars().first()
        old_val = existing.value if existing else None
        new_val = json.dumps(["Разработка ботов"], ensure_ascii=False)
        if existing:
            existing.value = new_val
        else:
            session.add(SystemSetting(key="target_niches", value=new_val))
        await session.commit()

    monkeypatch.setattr(ai_service, "active_provider", "openai")
    monkeypatch.setattr(ai_service, "openai_api_key", "sk-test-dummy")

    async def fake_fail(eval_text, heuristic_res, active_niches=None):
        heuristic_res["ai_used"] = False
        return heuristic_res

    monkeypatch.setattr(ai_service, "verify_order_with_ai", fake_fail)

    try:
        res = await process_incoming_message(
            source_channel="@test_retry_chan",
            raw_text="Ищу разработчика телеграм бота на python, бюджет 40000 руб @test_ai_retry_user",
            source_message_id=999055,
            author_username="test_ai_retry_user"
        )
        assert res["status"] == "NEEDS_REVIEW"
        assert "[Требует повторной ИИ-проверки]" in (res.get("score_reason") or "")

        async def fake_recover(eval_text, heuristic_res, active_niches=None):
            heuristic_res["ai_used"] = True
            heuristic_res["ai_verified"] = True
            heuristic_res["market_niche"] = "Разработка ботов"
            heuristic_res["score_reason"] = "[ИИ Подтверждено]: Реальный заказ на бота"
            return heuristic_res

        monkeypatch.setattr(ai_service, "verify_order_with_ai", fake_recover)
        retried = await retry_failed_ai_verifications(batch_limit=10)
        assert retried >= 1

        async with get_db_session() as session:
            updated = (await session.execute(select(Order).where(Order.id == res["id"]))).scalars().first()
            assert updated.status == "APPROVED"
            assert "[ИИ Подтверждено]" in (updated.score_reason or "")
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_ai_retry_user"))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()


def test_build_outreach_pitch_multiple_groups():
    """Для нескольких склеенных групп в отклике пишется, что объявление видели в разных группах."""
    from services.pitch_generator import build_outreach_pitch

    pitch_single = build_outreach_pitch("Нужен бот", source_channel="@chan1")
    assert "в канале @chan1" in pitch_single

    pitch_multi = build_outreach_pitch("Нужен бот", source_channel="@chan1, @chan2")
    assert "в разных группах (@chan1, @chan2)" in pitch_multi


@pytest.mark.asyncio
async def test_same_author_orders_within_24h_are_merged(monkeypatch):
    """Два разных по хэшу объявления одного автора за сутки склеиваются в один заказ с разными группами."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_merge_author"))
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        existing = (await session.execute(stmt)).scalars().first()
        old_val = existing.value if existing else None
        new_val = json.dumps(["Разработка ботов"], ensure_ascii=False)
        if existing:
            existing.value = new_val
        else:
            session.add(SystemSetting(key="target_niches", value=new_val))
        await session.commit()

    async def fake_ok(eval_text, heuristic_res, active_niches=None):
        heuristic_res["ai_used"] = True
        heuristic_res["ai_verified"] = True
        heuristic_res["market_niche"] = "Разработка ботов"
        heuristic_res["score_reason"] = "[ИИ Подтверждено]: Заказ на бота"
        return heuristic_res

    monkeypatch.setattr(ai_service, "verify_order_with_ai", fake_ok)

    try:
        res1 = await process_incoming_message(
            source_channel="@group_alpha",
            raw_text="Ищу разработчика телеграм бота для магазина, бюджет 30к @test_merge_author",
            source_message_id=999101,
            author_username="test_merge_author"
        )
        res2 = await process_incoming_message(
            source_channel="@group_beta",
            raw_text="Срочно нужен разработчик телеграм бота для CRM, бюджет 35к @test_merge_author",
            source_message_id=999102,
            author_username="test_merge_author"
        )
        assert res2["id"] == res1["id"]
        assert "@group_alpha" in res2["source_channel"]
        assert "@group_beta" in res2["source_channel"]
        assert "в разных группах" in (res2.get("proposed_pitch") or "")
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_merge_author"))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()


@pytest.mark.asyncio
async def test_init_db_enables_all_harvester_channels():
    """init_db включает сбор для живых каналов HARVESTER и не трогает отписанные/OUTREACH."""
    from database.models import AccountDialog, TelegramAccount, encrypt_session

    await init_db()
    async with get_db_session() as session:
        harv = TelegramAccount(phone="+79990001111", encrypted_session=encrypt_session("dummy"), role="HARVESTER", status="ACTIVE")
        out = TelegramAccount(phone="+79990002222", encrypted_session=encrypt_session("dummy"), role="OUTREACH", status="ACTIVE")
        session.add_all([harv, out])
        await session.flush()

        d_live = AccountDialog(account_id=harv.id, peer_id=777001, title="Test Live Channel", username="test_live_ch", dialog_type="CHANNEL", is_monitored=False)
        d_unsub = AccountDialog(account_id=harv.id, peer_id=777002, title="Test Unsub Channel", username="test_unsub_ch", dialog_type="CHANNEL", is_monitored=False, description="Отписан: Авто-чистка")
        d_out = AccountDialog(account_id=out.id, peer_id=777003, title="Test Outreach Channel", username="test_out_ch", dialog_type="CHANNEL", is_monitored=False)
        session.add_all([d_live, d_unsub, d_out])
        await session.commit()
        ids = (harv.id, out.id, d_live.id, d_unsub.id, d_out.id)

    try:
        await init_db()
        async with get_db_session() as session:
            live = (await session.execute(select(AccountDialog).where(AccountDialog.id == ids[2]))).scalars().first()
            unsub = (await session.execute(select(AccountDialog).where(AccountDialog.id == ids[3]))).scalars().first()
            out_d = (await session.execute(select(AccountDialog).where(AccountDialog.id == ids[4]))).scalars().first()
            assert live.is_monitored is True
            assert unsub.is_monitored is False
            assert out_d.is_monitored is False
    finally:
        async with get_db_session() as session:
            await session.execute(delete(AccountDialog).where(AccountDialog.id.in_([ids[2], ids[3], ids[4]])))
            await session.execute(delete(TelegramAccount).where(TelegramAccount.id.in_([ids[0], ids[1]])))
            await session.commit()


@pytest.mark.asyncio
async def test_needs_review_excluded_from_qualified_stage():
    """Заказы в статусе NEEDS_REVIEW не должны попадать во вкладку Отобраны."""
    import httpx
    from datetime import datetime, timezone
    from web.app import app

    await init_db()
    now = datetime.now(timezone.utc)
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_needs_review_excl"))
        order = Order(
            source_channel="@test_nr_chan",
            author_username="test_needs_review_excl",
            lead_contact="@test_needs_review_excl",
            raw_text="Тестовый заказ на бота, ожидает проверки ИИ",
            clean_text="Тестовый заказ на бота, ожидает проверки ИИ",
            score=85,
            status="NEEDS_REVIEW",
            market_niche="Разработка ботов",
            detected_at=now
        )
        session.add(order)
        await session.commit()
        order_id = order.id

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            res_qual = await client.get("/api/orders?stage=qualified")
            qual_ids = [o["id"] for o in res_qual.json()]
            assert order_id not in qual_ids
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.id == order_id))
            await session.commit()


def test_spam_rassylka_rejected_by_heuristic():
    """Спам-рассылки с призывом привести клиентов отсекаются эвристикой в REJECTED."""
    from services.scoring import evaluate_order

    res = evaluate_order("🚨 ПРИВЕДУ КЛИЕНТОВ В ВАШ БИЗНЕС ЧЕРЕЗ TELEGRAM! ❗️РАССЫЛКА! РАССЫЛКА! Писать @spam")
    assert res["status"] == "REJECTED"
    assert res["score"] == 10


@pytest.mark.asyncio
async def test_foreign_spam_does_not_call_translate(monkeypatch):
    """Иностранный спам/аренда жилья отсеивается до вызова AI-перевода."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_uz_spam"))
        await session.commit()

    translate_calls = []

    async def fake_translate(text):
        translate_calls.append(text)
        return "Нужна квартира"

    monkeypatch.setattr(ai_service, "translate_to_russian", fake_translate)

    try:
        res = await process_incoming_message(
            source_channel="@test_uz_chan",
            raw_text="Ayol kishiga kvartira kerak toza xona bor @test_uz_spam",
            source_message_id=999201,
            author_username="test_uz_spam"
        )
        assert len(translate_calls) == 0
        assert res["status"] in ("REJECTED", "ignored")
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_uz_spam"))
            await session.commit()


def test_build_outreach_pitch_custom_and_fallback_offers():
    """Проверяет подстановку custom_offer и фолбэк-оферов по нише/тексту даже в старый шаблон."""
    from services.pitch_generator import build_outreach_pitch

    old_tpl = (
        "Здравствуйте! Увидел ваше объявление в канале {channel}:\n\n"
        "«{quote}»\n\n"
        "Готов обсудить задачу и реализовать проект."
    )

    pitch_custom = build_outreach_pitch(
        "Нужен лендинг для стоматологии на Тильде",
        source_channel="@site_orders",
        template=old_tpl,
        market_niche="Разработка сайтов",
        custom_offer="Готов бесплатно сделать дизайн первого экрана лендинга для вашей стоматологии до оплаты.",
    )
    assert "Готов обсудить задачу и реализовать проект." not in pitch_custom
    assert "дизайн первого экрана лендинга для вашей стоматологии до оплаты" in pitch_custom

    pitch_fallback = build_outreach_pitch(
        "Нужно спарсить каталог товаров с сайта в Excel",
        source_channel="@parse_orders",
        template=old_tpl,
        market_niche="Парсинг & Скрипты",
    )
    assert "20–30 тестовых строк" in pitch_fallback


@pytest.mark.asyncio
async def test_verify_order_with_ai_demo_offer_flows_into_pitch(monkeypatch):
    """AI demo_offer из verify_order_with_ai попадает в итоговый proposed_pitch при обработке заказа."""
    await init_db()
    async with get_db_session() as session:
        await session.execute(delete(Order).where(Order.author_username == "test_offer_flow"))
        await session.execute(delete(Order).where(Order.source_channel == "@web_orders_test"))
        stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
        existing = (await session.execute(stmt)).scalars().first()
        old_val = existing.value if existing else None
        new_val = json.dumps(["Разработка сайтов & Web-дизайн"], ensure_ascii=False)
        if existing:
            existing.value = new_val
        else:
            session.add(SystemSetting(key="target_niches", value=new_val))
        await session.commit()

    ai_service._verify_cache.clear()
    monkeypatch.setattr(ai_service, "active_provider", "openai")
    monkeypatch.setattr(ai_service, "openai_api_key", "sk-test-key")
    monkeypatch.setattr(ai_service.gemini_pool, "keys", [])

    async def fake_call_openai_chat(**kwargs):
        return json.dumps({
            "is_real_client_order": True,
            "confidence": 96,
            "category": "client_order",
            "market_niche": "Разработка сайтов & Web-дизайн",
            "reason": "Заказчик ищет разработку сайта под ключ",
            "demo_offer": "Готов бесплатно подготовить прототип первого экрана вашего сайта до оплаты.",
        }, ensure_ascii=False), "rimu-stable"

    monkeypatch.setattr(ai_service, "_call_openai_chat", fake_call_openai_chat)

    try:
        res = await process_incoming_message(
            source_channel="@web_orders_test",
            raw_text="Ищу разработчика сделать сайт на WordPress под ключ, бюджет 50000 руб, писать @test_offer_flow",
            source_message_id=999302,
            author_username="test_offer_flow",
        )
        assert res["status"] in ("APPROVED", "PENDING_APPROVAL", "SENT")
        assert "прототип первого экрана вашего сайта до оплаты" in (res.get("proposed_pitch") or "")
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_offer_flow"))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()
