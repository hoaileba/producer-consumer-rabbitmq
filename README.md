# RabbitMQ Docker Project

Hệ thống message queue đơn giản sử dụng RabbitMQ với Python và Docker.

## Cấu trúc thư mục

```
docker_rabbitmq/
├── producer.py          # Gửi tin nhắn
├── consumer.py          # Nhận tin nhắn
├── docker-compose.yml   # Cấu hình RabbitMQ
├── Dockerfile          # Container Python
├── requirements.txt    # Thư viện cần thiết
└── scripts/            # Script chạy nhanh
```

## Sử dụng repo

### Bước 1: Khởi động RabbitMQ
```bash
docker-compose up -d
```

### Bước 2: Build image để chạy producer và consumer
```bash
docker build -t rabbitmq_prd_con:latest .
```

### Bước 3: Gửi tin nhắn (Producer)
```bash
bash ./scripts/run_producer.sh 1 "Xin chào RabbitMQ!"
```
- 1 là id của procedure

### Bước 4: Nhận tin nhắn (Consumer)
```bash
bash ./scripts/run_consumer.sh 1 2
```
- nghĩa là id của consumer là 1, mất setup để 2s consumer mới xử lý xong message gửi đến

## Cấu hình

Tạo file `.env`:
```env
RABBITMQ_HOST=rabbitmq-server
RABBITMQ_PORT=5672
RABBITMQ_USERNAME=hoailb
RABBITMQ_PASSWORD=hoailb
```

## Giao diện quản lý

Truy cập: http://localhost:15672
- Username: `hoailb`
- Password: `hoailb`
