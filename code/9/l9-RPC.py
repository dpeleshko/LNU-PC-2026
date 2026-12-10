import json
import socket
import threading
from typing import Any


# --- 1. СЕРВЕРНА ЧАСТИНА (виконує реальну процедуру) ---

class OrderServiceHandler:
    """Бізнес-логіка сервісу замовлень на стороні сервера."""

    def add(self, a: int, b: int) -> int:
        return a + b

    def get_order_total(self, price: float, qty: int, discount_pct: float = 0.0) -> float:
        subtotal = price * qty
        return round(subtotal * (1 - discount_pct / 100.0), 2)


class RpcServer:
    """TCP-сервер, який приймає запит, десеріалізує його і викликає метод."""

    def __init__(self, host: str, port: int, handler: OrderServiceHandler):
        self.host = host
        self.port = port
        self.handler = handler
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def _dispatch(self, payload: dict[str, Any]) -> dict[str, Any]:
        method_name = payload.get("method")
        args = payload.get("args", [])
        kwargs = payload.get("kwargs", {})

        func = getattr(self.handler, method_name, None)
        if not callable(func):
            return {"error": f"Unknown RPC method: {method_name}"}

        try:
            result = func(*args, **kwargs)
            return {"result": result}
        except Exception as exc:
            return {"error": str(exc)}

    def _serve(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind((self.host, self.port))
            srv.listen()
            srv.settimeout(0.2)

            while not self._stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue

                with conn:
                    raw_data = conn.recv(4096)
                    if not raw_data:
                        continue
                    # Десеріалізація байтів у словник запиту
                    request = json.loads(raw_data.decode("utf-8"))
                    response = self._dispatch(request)
                    # Серіалізація відповіді у байти та відправка назад по TCP
                    conn.sendall(json.dumps(response).encode("utf-8"))

    def start(self) -> None:
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=1.0)


# --- 2. КЛІЄНТСЬКА ЧАСТИНА (RPC Stub / Proxy) ---

class OrderServiceClient:
    """
    Клієнтський проксі (stub): для викликаючого коду виглядає як звичайні методи,
    але всередині серіалізує аргументи і відправляє їх через TCP-сокет.
    """

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port

    def _call_remote(self, method: str, *args: Any, **kwargs: Any) -> Any:
        # 1. Серіалізація виклику та аргументів у байти
        message = json.dumps({"method": method, "args": args, "kwargs": kwargs}).encode("utf-8")

        # 2. Керування TCP-з'єднанням і обмін повідомленнями по мережі
        with socket.create_connection((self.host, self.port), timeout=2.0) as sock:
            sock.sendall(message)
            raw_reply = sock.recv(4096)

        # 3. Десеріалізація відповіді сервера
        reply = json.loads(raw_reply.decode("utf-8"))
        if "error" in reply:
            raise RuntimeError(f"RPC помилка: {reply['error']}")
        return reply["result"]

    # Публічні методи виглядають як локальні виклики функцій
    def add(self, a: int, b: int) -> int:
        return self._call_remote("add", a, b)

    def get_order_total(self, price: float, qty: int, discount_pct: float = 0.0) -> float:
        return self._call_remote("get_order_total", price, qty, discount_pct=discount_pct)


# --- 3. ДЕМОНСТРАЦІЯ ---

def main() -> None:
    host, port = "127.0.0.1", 50505
    server = RpcServer(host, port, OrderServiceHandler())
    server.start()

    try:
        client = OrderServiceClient(host, port)

        # Виглядає як звичайний локальний виклик методу, але виконується через TCP
        total = client.get_order_total(price=499.0, qty=3, discount_pct=10.0)
        print("Сума замовлення (через RPC):", total)

        s = client.add(15, 27)
        print("Сума чисел (через RPC):", s)
    finally:
        server.stop()


if __name__ == "__main__":
    main()