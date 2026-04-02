FROM golang:1.22-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY pkg/ ./pkg/
COPY order-service/ ./order-service/

RUN CGO_ENABLED=0 GOOS=linux go build -o /service ./order-service

FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

COPY --from=builder /service /app/service

EXPOSE 8081

CMD ["/app/service"]
