.PHONY: help up down logs clean test cassandra-status health metrics

help:
	@echo "Smart Warehouse Management System - Commands"
	@echo ""
	@echo "  make up              - Start all services"
	@echo "  make down            - Stop all services"
	@echo "  make logs            - View all logs"
	@echo "  make clean           - Stop and remove all data"
	@echo "  make test            - Run test scenarios"
	@echo "  make cassandra-status - Check Cassandra cluster status"
	@echo "  make health          - Check consumer health"
	@echo "  make metrics         - View consumer metrics"
	@echo "  make cqlsh           - Connect to Cassandra shell"
	@echo "  make kafka-topics    - List Kafka topics"
	@echo "  make consumer-logs   - View consumer logs"
	@echo "  make producer-logs   - View producer logs"

up:
	@echo "Starting all services..."
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	@sleep 30
	@echo "Services started! Check status with: make cassandra-status"

down:
	@echo "Stopping all services..."
	docker-compose down

logs:
	docker-compose logs -f

clean:
	@echo "Stopping and removing all data..."
	docker-compose down -v
	@echo "All data removed!"

test:
	@echo "Running test scenarios..."
	@chmod +x test-scenarios.sh
	@./test-scenarios.sh

cassandra-status:
	@echo "Cassandra cluster status:"
	docker exec cassandra-1 nodetool status

health:
	@echo "Consumer health check:"
	@curl -s http://localhost:8082/health | jq .

metrics:
	@echo "Consumer metrics:"
	@curl -s http://localhost:8082/metrics | grep -E "(events_processed_total|consumer_lag|cassandra_write_errors)"

cqlsh:
	docker exec -it cassandra-1 cqlsh

kafka-topics:
	@echo "Kafka topics:"
	docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

consumer-logs:
	docker-compose logs -f consumer

producer-logs:
	docker-compose logs -f wms-producer

grafana:
	@echo "Opening Grafana dashboard..."
	@echo "URL: http://localhost:3000"
	@echo "Login: admin/admin"

prometheus:
	@echo "Opening Prometheus..."
	@echo "URL: http://localhost:9090"
