.PHONY: build up down logs clean test order

build:
	docker-compose build

up:
	docker-compose up -d

down:
	docker-compose down

logs:
	docker-compose logs -f

clean:
	docker-compose down -v --rmi local

order:
	curl -X POST http://localhost:8081/orders \
		-H "Content-Type: application/json" \
		-d '{"product": "Laptop", "quantity": 2}'

health:
	@echo "Order Service:"
	@curl -s http://localhost:8081/health | jq .
	@echo "\nPayment Service:"
	@curl -s http://localhost:8082/health 2>/dev/null || echo "No health endpoint"
	@echo "\nDelivery Service:"
	@curl -s http://localhost:8083/health 2>/dev/null || echo "No health endpoint"
