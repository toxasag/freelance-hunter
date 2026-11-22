#!/usr/bin/env python3
"""
Скрипт миграции таксономии ниш рынка и фильтрации нецелевых МОП-звонарей в freelance_hunter.db
"""
import sys
import os
import json
import sqlite3
import re

# Подключаем корень проекта
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from services.scoring import classify_market_niche, SELLER_AND_SPAM_PATTERNS
from web.api import ALL_AVAILABLE_NICHES

DB_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'freelance_hunter.db'))

def run_migration():
    print(f"Connecting to {DB_PATH}...")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # 1. Обновляем системные настройки целевых ниш
    print("Updating system_settings target_niches...")
    c.execute("SELECT value FROM system_settings WHERE key = 'target_niches'")
    row = c.fetchone()
    niches_json = json.dumps(ALL_AVAILABLE_NICHES, ensure_ascii=False)
    if row:
        c.execute("UPDATE system_settings SET value = ?, updated_at = CURRENT_TIMESTAMP WHERE key = 'target_niches'", (niches_json,))
    else:
        c.execute("INSERT INTO system_settings (key, value) VALUES ('target_niches', ?)", (niches_json,))
    conn.commit()
    print(f"Set target_niches to {len(ALL_AVAILABLE_NICHES)} niches.")

    # 2. Компилируем regex МОП
    mop_regex = re.compile(SELLER_AND_SPAM_PATTERNS[-1][0], re.IGNORECASE)

    # 3. Читаем все заказы
    print("Fetching all orders...")
    c.execute("SELECT id, clean_text, raw_text, status, market_niche, score_reason FROM orders")
    orders = c.fetchall()
    total = len(orders)
    print(f"Total orders to process: {total}")

    updated_niches_count = 0
    rejected_mop_count = 0

    update_orders = []
    
    for oid, clean_text, raw_text, current_status, current_niche, current_reason in orders:
        txt = clean_text or raw_text or ""
        new_niche = classify_market_niche(txt)
        
        is_mop = bool(mop_regex.search(txt))
        
        new_status = current_status
        new_reason = current_reason
        
        if is_mop and current_status in ('APPROVED', 'QUALIFIED', 'NEEDS_REVIEW'):
            new_status = 'REJECTED'
            new_reason = 'МОП / холодные звонки за процент (нецелевой найм)'
            rejected_mop_count += 1
            update_orders.append((new_niche, new_status, new_reason, oid))
            updated_niches_count += 1
        elif new_niche != current_niche:
            update_orders.append((new_niche, new_status, new_reason, oid))
            updated_niches_count += 1

    print(f"Executing batch update on {len(update_orders)} records (MOP rejections: {rejected_mop_count})...")
    c.executemany(
        "UPDATE orders SET market_niche = ?, status = ?, score_reason = ? WHERE id = ?",
        update_orders
    )
    conn.commit()
    conn.close()

    print(f"Migration completed successfully! Updated {len(update_orders)} orders.")

if __name__ == "__main__":
    run_migration()
