import socket
import threading
import uvicorn
from config import settings


def _forward(src, dst):
    try:
        while True:
            data = src.recv(4096)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        try:
            src.close()
        except Exception:
            pass
        try:
            dst.close()
        except Exception:
            pass


def _handle_client(client, target_port: int):
    try:
        server = socket.create_connection(('127.0.0.1', target_port), timeout=5)
        threading.Thread(target=_forward, args=(client, server), daemon=True).start()
        threading.Thread(target=_forward, args=(server, client), daemon=True).start()
    except Exception:
        try:
            client.close()
        except Exception:
            pass


def _start_aux_proxy(proxy_port: int, target_port: int):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(('0.0.0.0', proxy_port))
        s.listen(50)
        print(f"🔄 Dual-Port Proxy активен: 0.0.0.0:{proxy_port} -> 127.0.0.1:{target_port}")
        while True:
            client, _ = s.accept()
            threading.Thread(target=_handle_client, args=(client, target_port), daemon=True).start()
    except Exception as e:
        print(f"Proxy notice: порт {proxy_port} не занят прокси ({e})")


def main():
    main_port = settings.port
    aux_port = 5602 if main_port == 5601 else (5601 if main_port == 5602 else None)

    if aux_port:
        proxy_thread = threading.Thread(target=_start_aux_proxy, args=(aux_port, main_port), daemon=True)
        proxy_thread.start()

    print("=" * 60)
    print("🚀 FREELANCE HUNTER: Telethon Radar & SLA 5-Min Pipeline")
    print(f"📡 Сервер запущен на: http://{settings.host}:{main_port}")
    if aux_port:
        print(f"📡 Дублирующий порт:  http://{settings.host}:{aux_port} (Dual-Port Proxy)")
    print(f"⏱  Жесткий SLA: {settings.sla_seconds} сек (5 минут)")
    print(f"⭐️ Порог авто-отклика: {settings.score_auto_threshold}+ pts")
    print(f"⚠️  Очередь утверждения фаундером: 20-{settings.score_auto_threshold - 1} pts (включая лоукост)")
    print(f"🛡  Безопасность пула: строго <= {settings.outreach_daily_limit} сообщений неконтактам/день")
    print("=" * 60)

    uvicorn.run(
        "web.app:app",
        host=settings.host,
        port=main_port,
        reload=False,
        log_level="info"
    )


if __name__ == "__main__":
    main()

