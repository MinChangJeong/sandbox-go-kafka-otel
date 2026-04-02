FROM golang:1.22-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY pkg/ ./pkg/
COPY delivery-service/ ./delivery-service/

RUN CGO_ENABLED=0 GOOS=linux go build -o /service ./delivery-service

FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

COPY --from=builder /service /app/service

EXPOSE 8083

CMD ["/app/service"]
