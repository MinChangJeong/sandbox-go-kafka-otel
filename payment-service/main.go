package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"distributed-tracing-demo/pkg/tracing"
)

type Order struct {
	ID        string `json:"id"`
	Product   string `json:"product"`
	Quantity  int    `json:"quantity"`
	CreatedAt string `json:"created_at"`
}

type PaymentEvent struct {
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
	Amount    int    `json:"amount"`
	ProcessedAt string `json:"processed_at"`
}

var (
	kafkaReader *kafka.Reader
	kafkaWriter *kafka.Writer
)

func main() {
	serviceName := os.Getenv("SERVICE_NAME")
	if serviceName == "" {
		serviceName = "payment-service"
	}

	tp, err := tracing.InitTracer(serviceName)
	if err != nil {
		log.Fatalf("Failed to initialize tracer: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tp.Shutdown(ctx); err != nil {
			log.Printf("Error shutting down tracer provider: %v", err)
		}
	}()

	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9092"
	}

	kafkaReader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{kafkaBroker},
		Topic:          "order-created",
		GroupID:        "payment-service-group",
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
	defer kafkaReader.Close()

	kafkaWriter = &kafka.Writer{
		Addr:         kafka.TCP(kafkaBroker),
		Topic:        "payment-completed",
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
	}
	defer kafkaWriter.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumeMessages(ctx)

	log.Printf("Payment service started, listening for OrderCreated events...")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down payment service...")
	cancel()
}

func consumeMessages(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			msg, err := kafkaReader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Error reading message: %v", err)
				continue
			}

			processOrder(ctx, msg)
		}
	}
}

func processOrder(ctx context.Context, msg kafka.Message) {
	extractedCtx := tracing.ExtractTraceContext(ctx, msg.Headers)
	tracer := tracing.GetTracer("payment-service")

	extractedCtx, span := tracer.Start(extractedCtx, "process-payment")
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination", "order-created"),
		attribute.String("messaging.operation", "receive"),
	)

	var order Order
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to unmarshal order")
		log.Printf("Error unmarshaling order: %v", err)
		return
	}

	span.SetAttributes(
		attribute.String("order.id", order.ID),
		attribute.String("order.product", order.Product),
		attribute.Int("order.quantity", order.Quantity),
	)

	log.Printf("Processing payment for order: %s", order.ID)

	processPayment(extractedCtx, order)

	paymentEvent := PaymentEvent{
		OrderID:     order.ID,
		Status:      "completed",
		Amount:      order.Quantity * 100,
		ProcessedAt: time.Now().Format(time.RFC3339),
	}

	if err := publishPaymentCompletedEvent(extractedCtx, paymentEvent); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to publish payment event")
		log.Printf("Error publishing payment event: %v", err)
		return
	}

	span.SetStatus(codes.Ok, "Payment processed successfully")
	log.Printf("Payment completed for order: %s, amount: %d", order.ID, paymentEvent.Amount)
}

func processPayment(ctx context.Context, order Order) {
	tracer := tracing.GetTracer("payment-service")
	_, span := tracer.Start(ctx, "payment-processing-delay")
	defer span.End()

	span.SetAttributes(
		attribute.String("order.id", order.ID),
		attribute.Int("processing.delay_ms", 2000),
	)

	time.Sleep(2 * time.Second)

	span.SetStatus(codes.Ok, "Payment processing completed")
}

func publishPaymentCompletedEvent(ctx context.Context, event PaymentEvent) error {
	tracer := tracing.GetTracer("payment-service")

	ctx, span := tracer.Start(ctx, "publish-payment-completed-event")
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination", "payment-completed"),
		attribute.String("messaging.operation", "publish"),
		attribute.String("order.id", event.OrderID),
	)

	eventJSON, err := json.Marshal(event)
	if err != nil {
		span.RecordError(err)
		return err
	}

	headers := []kafka.Header{}
	tracing.InjectTraceContext(ctx, &headers)

	msg := kafka.Message{
		Key:     []byte(event.OrderID),
		Value:   eventJSON,
		Headers: headers,
	}

	if err := kafkaWriter.WriteMessages(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to publish message")
		return err
	}

	span.SetStatus(codes.Ok, "Message published successfully")
	log.Printf("Published PaymentCompleted event for order: %s", event.OrderID)
	return nil
}
