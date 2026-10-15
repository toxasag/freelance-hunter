import uvicorn
from config import settings


def main():
    print("=" * 60)
    print("🚀 FREELANCE HUNTER: Telethon Radar & SLA 5-Min Pipeline")
    print(f"📡 Сервер запущен на: http://{settings.host}:{settings.port}")
    print(f"⏱  Жесткий SLA: {settings.sla_seconds} сек (5 минут)")
    print(f"⭐️ Порог авто-отклика: {settings.score_auto_threshold}+ pts")
    print(f"⚠️  Очередь утверждения фаундером: 20-{settings.score_auto_threshold - 1} pts (включая лоукост)")
    print(f"🛡  Безопасность пула: строго <= {settings.outreach_daily_limit} сообщений неконтактам/день")
    print("=" * 60)

    uvicorn.run(
        "web.app:app",
        host=settings.host,
        port=settings.port,
        reload=False,
        log_level="info"
    )


if __name__ == "__main__":
    main()
