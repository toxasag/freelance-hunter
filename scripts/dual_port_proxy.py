import socket
import threading
import sys

def forward(src, dst):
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

def handle(client):
    try:
        server = socket.create_connection(('127.0.0.1', 5601), timeout=5)
        t1 = threading.Thread(target=forward, args=(client, server), daemon=True)
        t2 = threading.Thread(target=forward, args=(server, client), daemon=True)
        t1.start()
        t2.start()
    except Exception:
        client.close()

def main():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind(('0.0.0.0', 5602))
        s.listen(20)
        print("Dual-port proxy listening on 0.0.0.0:5602 -> 127.0.0.1:5601")
        while True:
            c, _ = s.accept()
            threading.Thread(target=handle, args=(c,), daemon=True).start()
    except Exception as e:
        print(f"Proxy bind/listen error: {e}", file=sys.stderr)

if __name__ == "__main__":
    main()
