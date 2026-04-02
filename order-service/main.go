package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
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

type OrderRequest struct {
	Product  string `json:"product" binding:"required"`
	Quantity int    `json:"quantity" binding:"required,min=1"`
}

var kafkaWriter *kafka.Writer

func main() {
	serviceName := os.Getenv("SERVICE_NAME")
	if serviceName == "" {
		serviceName = "order-service"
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

	kafkaWriter = &kafka.Writer{
		Addr:         kafka.TCP(kafkaBroker),
		Topic:        "order-created",
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
	}
	defer kafkaWriter.Close()

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(otelgin.Middleware(serviceName))

	router.POST("/orders", createOrderHandler)
	router.GET("/health", healthHandler)

	port := os.Getenv("SERVICE_PORT")
	if port == "" {
		port = "8081"
	}

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: router,
	}

	go func() {
		log.Printf("Order service starting on port %s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}
}

func createOrderHandler(c *gin.Context) {
	ctx := c.Request.Context()
	tracer := tracing.GetTracer("order-service")

	ctx, span := tracer.Start(ctx, "create-order")
	defer span.End()

	var req OrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Invalid request body")
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	order := Order{
		ID:        uuid.New().String(),
		Product:   req.Product,
		Quantity:  req.Quantity,
		CreatedAt: time.Now().Format(time.RFC3339),
	}

	span.SetAttributes(
		attribute.String("order.id", order.ID),
		attribute.String("order.product", order.Product),
		attribute.Int("order.quantity", order.Quantity),
	)

	if err := publishOrderCreatedEvent(ctx, order); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to publish event")
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process order"})
		return
	}

	span.SetStatus(codes.Ok, "Order created successfully")
	log.Printf("Order created: %s for product: %s, quantity: %d", order.ID, order.Product, order.Quantity)

	c.JSON(http.StatusCreated, gin.H{
		"message": "Order created successfully",
		"order":   order,
	})
}

func publishOrderCreatedEvent(ctx context.Context, order Order) error {
	tracer := tracing.GetTracer("order-service")

	ctx, span := tracer.Start(ctx, "publish-order-created-event")
	defer span.End()

	span.SetAttributes(
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination", "order-created"),
		attribute.String("messaging.operation", "publish"),
	)

	orderJSON, err := json.Marshal(order)
	if err != nil {
		span.RecordError(err)
		return err
	}

	headers := []kafka.Header{}
	tracing.InjectTraceContext(ctx, &headers)

	msg := kafka.Message{
		Key:     []byte(order.ID),
		Value:   orderJSON,
		Headers: headers,
	}

	if err := kafkaWriter.WriteMessages(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Failed to publish message")
		return err
	}

	span.SetStatus(codes.Ok, "Message published successfully")
	log.Printf("Published OrderCreated event for order: %s", order.ID)
	return nil
}

func healthHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "healthy", "service": "order-service"})
}
