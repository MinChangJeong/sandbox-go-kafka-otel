# Distributed Tracing Demo

Go + Gin + Kafka + OpenTelemetry + Jaeger를 활용한 분산 추적 실습 환경

## 아키텍처

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            Docker Network: tracing-network                   │
│                                                                              │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐                    │
│  │   Zookeeper │────▶│    Kafka    │◀────│  Kafka UI   │                    │
│  │    :2181    │     │ :9092/:29092│     │    :8080    │                    │
│  └─────────────┘     └──────┬──────┘     └─────────────┘                    │
│                             │                                                │
│         ┌───────────────────┼───────────────────┐                           │
│         │                   │                   │                           │
│         ▼                   ▼                   ▼                           │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────┐                    │
│  │   Order     │────▶│  Payment    │────▶│  Delivery   │                    │
│  │   Service   │     │   Service   │     │   Service   │                    │
│  │    :8081    │     │    :8082    │     │    :8083    │                    │
│  └──────┬──────┘     └──────┬──────┘     └──────┬──────┘                    │
│         │                   │                   │                           │
│         └───────────────────┼───────────────────┘                           │
│                             │ OTLP (traces)                                 │
│                             ▼                                               │
│                      ┌─────────────┐                                        │
│                      │    OTel     │                                        │
│                      │  Collector  │                                        │
│                      │:4317/:4318  │                                        │
│                      └──────┬──────┘                                        │
│                             │ OTLP                                          │
│                             ▼                                               │
│                      ┌─────────────┐                                        │
│                      │   Jaeger    │                                        │
│                      │   :16686    │                                        │
│                      └─────────────┘                                        │
└─────────────────────────────────────────────────────────────────────────────┘
```

## 이벤트 흐름

```
HTTP POST /orders
       │
       ▼
┌─────────────────┐
│  Order Service  │ ─── Kafka: order-created ───▶ ┌──────────────────┐
│     (8081)      │                               │  Payment Service │
└─────────────────┘                               │      (8082)      │
                                                  │   (2초 처리)      │
                                                  └────────┬─────────┘
                                                           │
                                    Kafka: payment-completed
                                                           │
                                                           ▼
                                                  ┌──────────────────┐
                                                  │ Delivery Service │
                                                  │      (8083)      │
                                                  │  "배송 준비 완료"  │
                                                  └──────────────────┘
```

## 빠른 시작

```bash
# 1. 빌드 및 실행
docker-compose up -d --build

# 2. 상태 확인
docker-compose ps

# 3. 주문 생성 테스트
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"product": "Laptop", "quantity": 2}'

# 4. Jaeger UI에서 트레이스 확인
open http://localhost:16686
```

## 접속 URL

| 서비스 | URL | 용도 |
|--------|-----|------|
| Order API | http://localhost:8081 | 주문 생성 API |
| Jaeger UI | http://localhost:16686 | 분산 트레이스 시각화 |
| Kafka UI | http://localhost:8080 | Kafka 토픽/메시지 모니터링 |

## 컨테이너 구성

### Infrastructure

| 컨테이너 | 이미지 | 포트 | 역할 |
|----------|--------|------|------|
| zookeeper | confluentinc/cp-zookeeper:7.5.0 | 2181 | Kafka 메타데이터 관리 |
| kafka | confluentinc/cp-kafka:7.5.0 | 9092, 29092 | 메시지 브로커 |

### Observability

| 컨테이너 | 이미지 | 포트 | 역할 |
|----------|--------|------|------|
| jaeger | jaegertracing/all-in-one:1.52 | 16686, 4317, 4318 | 트레이스 저장 및 UI |
| otel-collector | otel/opentelemetry-collector-contrib:0.91.0 | 4319, 4320, 8888, 13133 | 트레이스 수집/전달 |
| kafka-ui | provectuslabs/kafka-ui:latest | 8080 | Kafka 모니터링 UI |

### Application

| 컨테이너 | 포트 | 역할 |
|----------|------|------|
| order-service | 8081 | REST API → OrderCreated 이벤트 발행 |
| payment-service | 8082 | 주문 이벤트 소비 → 2초 처리 → PaymentCompleted 발행 |
| delivery-service | 8083 | 결제 이벤트 소비 → 배송 준비 완료 |

## 포트 설명

### Kafka 다중 포트

```
9092  - 호스트(localhost)에서 접근
29092 - Docker 내부 컨테이너 간 통신
```

Kafka는 클라이언트에게 접속 주소를 알려주는데(`advertised.listeners`), 호스트와 Docker 내부에서 사용하는 주소가 다르기 때문에 2개의 리스너가 필요합니다.

### Jaeger 다중 포트

```
16686 - Web UI (브라우저 접속)
4317  - OTLP gRPC (트레이스 수신)
4318  - OTLP HTTP (트레이스 수신)
```

### OTel Collector 다중 포트

```
4319 (→4317) - OTLP gRPC 수신 (서비스들이 트레이스 전송)
4320 (→4318) - OTLP HTTP 수신
8888         - Prometheus 메트릭
13133        - Health check
```

## 프로젝트 구조

```
distributed-tracing-demo/
├── docker-compose.yaml
├── go.mod
├── go.sum
├── Makefile
├── README.md
├── otel-collector/
│   └── otel-collector-config.yaml
├── pkg/tracing/
│   ├── tracer.go           # OpenTelemetry SDK 초기화
│   └── kafka_carrier.go    # Kafka 헤더 Trace Context 전파
├── order-service/
│   ├── main.go
│   └── Dockerfile
├── payment-service/
│   ├── main.go
│   └── Dockerfile
└── delivery-service/
    ├── main.go
    └── Dockerfile
```

## Trace Context 전파

모든 서비스에서 동일한 Trace ID를 유지하기 위해 W3C TraceContext 표준을 사용합니다.

### HTTP → Kafka 전파

```go
// Producer: Trace Context를 Kafka 헤더에 주입
headers := []kafka.Header{}
tracing.InjectTraceContext(ctx, &headers)

msg := kafka.Message{
    Headers: headers,  // traceparent 헤더 포함
    ...
}
```

### Kafka → Service 전파

```go
// Consumer: Kafka 헤더에서 Trace Context 추출
extractedCtx := tracing.ExtractTraceContext(ctx, msg.Headers)

// 이 context로 새 span 시작 → 같은 Trace ID 유지
ctx, span := tracer.Start(extractedCtx, "process-payment")
```

## Jaeger UI 사용법

1. http://localhost:16686 접속
2. Service 드롭다운에서 `order-service` 선택
3. "Find Traces" 클릭
4. 트레이스 선택하여 상세 타임라인 확인

### 확인 포인트

- 3개 서비스가 하나의 Trace로 연결되어 있는지
- 각 Span의 소요 시간 (payment-service에서 2초 대기 확인)
- Tags에서 order.id, messaging.system 등 메타데이터 확인

## Kafka UI 사용법

1. http://localhost:8080 접속
2. Topics 메뉴에서 `order-created`, `payment-completed` 확인
3. Messages 탭에서 실제 메시지 내용 확인
4. Headers에서 `traceparent` 확인 (Trace ID 전파 증거)

## 명령어

```bash
# 전체 시작
docker-compose up -d --build

# 로그 확인
docker-compose logs -f

# 특정 서비스 로그
docker-compose logs -f order-service

# 전체 중지
docker-compose down

# 볼륨 포함 정리
docker-compose down -v --rmi local

# 주문 테스트
make order
# 또는
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"product": "Phone", "quantity": 3}'
```

## 기술 스택

- **Language**: Go 1.22
- **Framework**: Gin
- **Messaging**: Apache Kafka (Confluent)
- **Tracing**: OpenTelemetry SDK + OTLP Exporter
- **Visualization**: Jaeger
- **Container**: Docker Compose
