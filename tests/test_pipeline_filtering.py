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
        await session.execute(delete(Order).where(Order.author_username == "test_verify_order_author"))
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
            raw_text="Ищу разработчика телеграм бота под ключ для магазина, бюджет 30000 руб @test_verify_order_author",
            source_message_id=999003,
            author_username="test_verify_order_author"
        )
        assert len(verify_calls) == 1
        assert res_rejected["status"] == "REJECTED"
    finally:
        async with get_db_session() as session:
            await session.execute(delete(Order).where(Order.author_username == "test_verify_order_author"))
            stmt = select(SystemSetting).where(SystemSetting.key == "target_niches")
            s = (await session.execute(stmt)).scalars().first()
            if s and old_val is not None:
                s.value = old_val
            elif s and old_val is None:
                await session.delete(s)
            await session.commit()


def test_qualified_stage_hides_draft_pitch_in_ui():
    """На этапе Отобраны не показывается Черновик отклика в ЛС, а кнопка Сброс базы доступна."""
    with open("web/templates/index.html", "r", encoding="utf-8") as f:
        html = f.read()

    assert "Черновик отклика в ЛС:" not in html
    assert "Отправленный отклик в ЛС:" in html
    assert 'id="btnResetHarvest"' in html
    assert 'onclick="openResetModal()"' in html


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
