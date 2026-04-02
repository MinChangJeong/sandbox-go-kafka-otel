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

type PaymentEvent struct {
	OrderID     string `json:"order_id"`
	Status      string `json:"status"`
	Amount      int    `json:"amount"`
	ProcessedAt string `json:"processed_at"`
}

var kafkaReader *kafka.Reader

func main() {
	serviceName := os.Getenv("SERVICE_NAME")
	if serviceName == "" {
		serviceName = "delivery-service"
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
		Topic:          "payment-completed",
		GroupID:        "delivery-service-group",
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.LastOffset,
	})
	defer kafkaReader.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go consumeMessages(ctx)

	log.Printf("Delivery service started, listening for PaymentCompleted events...")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down delivery service...")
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

			processDelivery(ctx, msg)
		}
	}
}

func processDelivery(ctx context.Context, msg kafka.Message) {
	extractedCtx := tracing.ExtractTraceContext(ctx, msg.Headers)
	tracer := tracing.GetTracer("delivery-service")

	extractedCtx, span := tracer.Start(extractedCtx, "prepare-delivery")
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination", "payment-completed"),
		attribute.String("messaging.operation", "receive"),
	)

	var paymentEvent PaymentEvent
	if err := json.Unmarshal(msg.Value, &paymentEvent); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to unmarshal payment event")
		log.Printf("Error unmarshaling payment event: %v", err)
		return
	}

	span.SetAttributes(
		attribute.String("order.id", paymentEvent.OrderID),
		attribute.String("payment.status", paymentEvent.Status),
		attribute.Int("payment.amount", paymentEvent.Amount),
	)

	prepareShipment(extractedCtx, paymentEvent)

	span.SetStatus(codes.Ok, "Delivery preparation completed")
	log.Printf("========================================")
	log.Printf("DELIVERY READY!")
	log.Printf("Order ID: %s", paymentEvent.OrderID)
	log.Printf("Payment Amount: %d", paymentEvent.Amount)
	log.Printf("Payment Status: %s", paymentEvent.Status)
	log.Printf("Ready for shipment at: %s", time.Now().Format(time.RFC3339))
	log.Printf("========================================")
}

func prepareShipment(ctx context.Context, event PaymentEvent) {
	tracer := tracing.GetTracer("delivery-service")
	_, span := tracer.Start(ctx, "prepare-shipment")
	defer span.End()

	span.SetAttributes(
		attribute.String("order.id", event.OrderID),
		attribute.String("shipment.status", "preparing"),
	)

	time.Sleep(500 * time.Millisecond)

	span.SetStatus(codes.Ok, "Shipment prepared")
}
