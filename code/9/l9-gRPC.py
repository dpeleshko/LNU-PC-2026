import json
import time
from concurrent import futures
import grpc

# Імпорт згенерованих із .proto модулів
import order_service_pb2
import order_service_pb2_grpc


# --- 1. СЕРВЕР gRPC (HTTP/2 + бінарний Protobuf) ---
class OrderServiceServicer(order_service_pb2_grpc.OrderServiceServicer):
    def GetOrder(self, request, context):
        return order_service_pb2.OrderResponse(
            order_id=request.order_id,
            customer_name="Olena Kovalenko",
            total_amount=1499.50,
            items=["Laptop Stand", "USB-C Hub", "Mechanical Keyboard"],
        )

    def TrackOrderStream(self, request, context):
        # Серверний стримінг: передаємо кілька подій у межах одного HTTP/2 потоку
        statuses = ["CREATED", "PAID", "PACKED", "SHIPPED"]
        for status in statuses:
            yield order_service_pb2.OrderStatusEvent(
                order_id=request.order_id,
                status=status,
                timestamp=int(time.time()),
            )
            time.sleep(0.1)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    order_service_pb2_grpc.add_OrderServiceServicer_to_server(OrderServiceServicer(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    return server


# --- 2. КЛІЄНТ gRPC ТА ПОРІВНЯННЯ ОБСЯГУ ДАНИХ ---
def run_client():
    # Один HTTP/2 канал для всіх викликів і стримінгу
    with grpc.insecure_channel("localhost:50051") as channel:
        stub = order_service_pb2_grpc.OrderServiceStub(channel)

        # Unary RPC виклик
        response = stub.GetOrder(order_service_pb2.OrderRequest(order_id=1042))
        print("Відповідь gRPC:", response.customer_name, response.total_amount)

        # Порівняння розміру серіалізованих даних: Protobuf vs JSON
        protobuf_bytes = response.SerializeToString()
        json_bytes = json.dumps({
            "order_id": response.order_id,
            "customer_name": response.customer_name,
            "total_amount": response.total_amount,
            "items": list(response.items),
        }).encode("utf-8")

        print(f"Розмір Protobuf: {len(protobuf_bytes)} байт")
        print(f"Розмір JSON:     {len(json_bytes)} байт")

        # Server Streaming RPC у тому самому з'єднанні
        print("\nПотік статусів замовлення:")
        for event in stub.TrackOrderStream(order_service_pb2.OrderRequest(order_id=1042)):
            print(f"  -> order={event.order_id}, status={event.status}")


if __name__ == "__main__":
    grpc_server = serve()
    try:
        run_client()
    finally:
        grpc_server.stop(0)