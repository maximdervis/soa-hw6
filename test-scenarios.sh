#!/bin/bash
set -e

PRODUCER_URL="http://localhost:8080"
CONSUMER_URL="http://localhost:8082"

echo "Waiting for services to start..."
sleep 10

echo "1. Checking service health..."
curl -s $CONSUMER_URL/health | jq .
echo ""

echo "=== Scenario 1: Basic Warehouse Cycle ==="
echo "1.1 Receiving product SKU-001 (100 units) to ZONE-A..."
curl -s -X POST $PRODUCER_URL/api/events/product-received \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100}' | jq .

sleep 2

echo "1.2 Reserving 30 units..."
curl -s -X POST $PRODUCER_URL/api/events/product-reserved \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 30}' | jq .

sleep 2

echo "1.3 Moving 20 units to ZONE-B..."
curl -s -X POST $PRODUCER_URL/api/events/product-moved \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-001", "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 20}' | jq .

sleep 2

echo "1.4 Shipping 10 units from ZONE-A..."
curl -s -X POST $PRODUCER_URL/api/events/product-shipped \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 10}' | jq .

sleep 2

echo "Scenario 1 completed"
echo ""

echo "=== Scenario 2: Idempotency Test ==="
EVENT_ID=$(uuidgen)
echo "2.1 Sending event with ID: $EVENT_ID"
curl -s -X POST $PRODUCER_URL/api/events/custom \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"$EVENT_ID\",
    \"event_type\": \"PRODUCT_RECEIVED\",
    \"product_id\": \"SKU-002\",
    \"zone_id\": \"ZONE-A\",
    \"quantity\": 50
  }" | jq .

sleep 2

echo "2.2 Sending same event again (should be ignored)..."
curl -s -X POST $PRODUCER_URL/api/events/custom \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"$EVENT_ID\",
    \"event_type\": \"PRODUCT_RECEIVED\",
    \"product_id\": \"SKU-002\",
    \"zone_id\": \"ZONE-A\",
    \"quantity\": 50
  }" | jq .

sleep 2

echo "Scenario 2 completed (check logs for 'already processed')"
echo ""

echo "=== Scenario 3: Schema Evolution (V1 vs V2) ==="
echo "3.1 Sending V1 event (without supplier_id)..."
curl -s -X POST $PRODUCER_URL/api/events/product-received \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-100", "zone_id": "ZONE-A", "quantity": 100}' | jq .

sleep 2

echo "3.2 Sending V2 event (with supplier_id)..."
curl -s -X POST $PRODUCER_URL/api/events/product-received \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-101", "zone_id": "ZONE-A", "quantity": 200, "supplier_id": "SUP-001"}' | jq .

sleep 2

echo "Scenario 3 completed"
echo ""

echo "=== Scenario 4: Order Lifecycle ==="
echo "4.1 Creating order ORD-001..."
curl -s -X POST $PRODUCER_URL/api/events/order-created \
  -H "Content-Type: application/json" \
  -d '{
    "order_id": "ORD-001",
    "items": [
      {"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 5}
    ]
  }' | jq .

sleep 2

echo "4.2 Completing order ORD-001..."
curl -s -X POST $PRODUCER_URL/api/events/order-completed \
  -H "Content-Type: application/json" \
  -d '{"order_id": "ORD-001"}' | jq .

sleep 2

echo "Scenario 4 completed"
echo ""

echo "=== Scenario 5: Dead Letter Queue Test ==="
echo "5.1 Sending invalid event (negative quantity)..."
curl -s -X POST $PRODUCER_URL/api/events/product-shipped \
  -H "Content-Type: application/json" \
  -d '{"product_id": "SKU-999", "zone_id": "ZONE-A", "quantity": -10}' 

sleep 2

echo "5.2 Checking consumer is still healthy..."
curl -s $CONSUMER_URL/health | jq .

echo "Scenario 5 completed (check DLQ topic for failed event)"
echo ""

echo "=== Checking Metrics ==="
echo "Events processed:"
curl -s $CONSUMER_URL/metrics | grep "events_processed_total" | head -5

echo ""
echo "Consumer lag:"
curl -s $CONSUMER_URL/metrics | grep "consumer_lag" | head -3

echo ""
echo "=== All Test Scenarios Completed ==="
echo ""
