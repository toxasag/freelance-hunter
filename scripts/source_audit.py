#!/usr/bin/env python3
import sys
import os
import asyncio
import argparse

# Добавляем корень проекта в sys.path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from database.connection import init_db
from services.source_auditor import source_auditor


async def main():
    parser = argparse.ArgumentParser(description="Freelance Hunter: Source Audit & Sanitary Cleaner")
    parser.add_argument("--account-id", type=int, default=1, help="ID аккаунта для проверки (1: Genadich, 2: Remont_toua)")
    parser.add_argument("--action", choices=["prune", "discover", "clean-spam", "all"], default="all", help="Действие аудита")
    parser.add_argument("--days-threshold", type=int, default=30, help="TTL порог активности (дней)")
    parser.add_argument("--limit", type=int, default=30, help="Лимит сущностей для проверки")
    parser.add_argument("--execute", action="store_true", help="Реальное выполнение (по умолчанию включен --dry-run)")
    parser.add_argument("--auto-subscribe", action="store_true", help="Авто-подписка на найденные похожие каналы")

    args = parser.parse_args()
    dry_run = not args.execute

    print("=" * 70)
    print(f"🔍 FREELANCE HUNTER: SOURCE AUDITOR & SANITARY CLEANER")
    print(f"👤 Аккаунт ID: #{args.account_id}")
    print(f"⚙️  Режим: {'🛡️ DRY-RUN (Безопасная симуляция)' if dry_run else '⚡ LIVE EXECUTE (Реальное применение)'}")
    print(f"🎯 Действие: {args.action.upper()}")
    print("=" * 70)

    await init_db()

    # 1. PRUNING (Аудит активности и отписка)
    if args.action in ["prune", "all"]:
        print(f"\n[1/3] 🧹 ПРОВЕРКА АКТИВНОСТИ ИСТОЧНИКОВ (TTL: {args.days_threshold} дней)...")
        prune_res = await source_auditor.audit_and_prune_sources(
            account_id=args.account_id,
            days_threshold=args.days_threshold,
            dry_run=dry_run,
            max_channels=args.limit
        )
        if prune_res["success"]:
            print(f"✅ Проверено каналов: {prune_res['total_checked']}")
            print(f"   - Живых: {prune_res['alive_count']}")
            print(f"   - Мертвых (> {args.days_threshold}дн): {prune_res['dead_count']}")
            if not dry_run:
                print(f"   - Отписано: {prune_res['pruned_count']}")
            for ch in prune_res["channels"]:
                prefix = "[DRY-RUN]" if dry_run else "[ACTION]"
                status_icon = "🟢" if ch["is_alive"] else "🔴"
                print(f"   {status_icon} {prefix} {ch['title']} (@{ch['username']}): {ch['reason']} -> {ch['action_taken']}")
        else:
            print(f"❌ Ошибка проверки: {prune_res.get('error')}")

    # 2. DISCOVER SIMILAR CHANNELS
    if args.action in ["discover", "all"]:
        print(f"\n[2/3] 📡 ДИСКАВЕРИ ПОХОЖИХ КАНАЛОВ (Telegram Recommendations API)...")
        disc_res = await source_auditor.discover_similar_channels(
            account_id=args.account_id,
            dry_run=dry_run,
            auto_subscribe=args.auto_subscribe,
            limit_recommendations=args.limit
        )
        if disc_res["success"]:
            print(f"✅ Проанализировано ключевых источников: {len(disc_res['sources_analyzed'])}")
            print(f"   - Найдено рекомендаций: {disc_res['total_found']}")
            print(f"   - Новых добавлено: {disc_res['new_added']}")
            print(f"   - Уже было в базе: {disc_res['already_known']}")
            for item in disc_res["items"]:
                rel_icon = "⭐ Релевантен" if item["is_relevant"] else "⚪ Общий"
                prefix = "[DRY-RUN]" if dry_run else "[ACTION]"
                print(f"   {prefix} @{item['username']} ({item['title']}) | {rel_icon} -> {item['status']}")
        else:
            print(f"❌ Ошибка дискавери: {disc_res.get('error')}")

    # 3. SPAM CLEANER
    if args.action in ["clean-spam", "all"]:
        print(f"\n[3/3] 🗑️ САНИТАРНАЯ ОЧИСТКА ВХОДЯЩИХ СПАМ-ДИАЛОГОВ...")
        clean_res = await source_auditor.clean_spam_dialogs(
            account_id=args.account_id,
            dry_run=dry_run,
            ban_spammers=True,
            max_dialogs_to_scan=args.limit
        )
        if clean_res["success"]:
            print(f"✅ Просканировано диалогов: {clean_res['dialogs_scanned']}")
            print(f"   - Обнаружено спама: {clean_res['spam_detected']}")
            if not dry_run:
                print(f"   - Удалено диалогов: {clean_res['cleaned_count']}")
                print(f"   - Забанено спамеров: {clean_res['banned_count']}")
            for s in clean_res["items"]:
                prefix = "[DRY-RUN]" if dry_run else "[ACTION]"
                print(f"   🚫 {prefix} ID {s['dialog_id']} ({s['name']}): {s['reason']} -> {s['action_taken']}")
                print(f"      Текст: {s['snippet']}")
        else:
            print(f"❌ Ошибка очистки спама: {clean_res.get('error')}")

    print("\n" + "=" * 70)
    print("🏁 Аудит успешно завершен.")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
