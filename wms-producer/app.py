import os
import json
import uuid
import time
from datetime import datetime
from flask import Flask, request, jsonify
from confluent_kafka import Producer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.avro import loads as avro_loads
import requests

app = Flask(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://localhost:8081')
TOPIC_NAME = 'warehouse-events'

event_version_counter = 0

def load_schema(schema_file):
    with open(schema_file, 'r') as f:
        return f.read()

try:
    value_schema_v1_str = load_schema('/app/schemas/warehouse-event-v1.avsc')
    value_schema_v2_str = load_schema('/app/schemas/warehouse-event-v2.avsc')
except FileNotFoundError:
    value_schema_v1_str = load_schema('../avro-schemas/warehouse-event-v1.avsc')
    value_schema_v2_str = load_schema('../avro-schemas/warehouse-event-v2.avsc')

producer_config = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'schema.registry.url': SCHEMA_REGISTRY_URL,
    'client.id': 'wms-producer'
}

avro_producer = AvroProducer(
    producer_config,
    default_value_schema=avro_loads(value_schema_v2_str)
)

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')

def get_next_version():
    global event_version_counter
    event_version_counter += 1
    return event_version_counter

def publish_event(event_data, use_v2_schema=True):
    try:
        if use_v2_schema:
            schema_str = value_schema_v2_str
        else:
            schema_str = value_schema_v1_str
            if 'supplier_id' in event_data:
                del event_data['supplier_id']
        
        producer = AvroProducer(
            producer_config,
            default_value_schema=avro_loads(schema_str)
        )
        
        producer.produce(
            topic=TOPIC_NAME,
            value=event_data,
            callback=delivery_report
        )
        producer.flush()
        
        return True, event_data['event_id']
    except Exception as e:
        print(f"Error publishing event: {e}")
        return False, str(e)

@app.route('/health', methods=['GET'])
def health():
    return jsonify({'status': 'healthy', 'service': 'wms-producer'}), 200

@app.route('/api/events/product-received', methods=['POST'])
def product_received():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'PRODUCT_RECEIVED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['zone_id'],
        'target_zone_id': None,
        'quantity': data['quantity'],
        'order_id': None,
        'order_items': None,
        'supplier_id': data.get('supplier_id') 
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/product-shipped', methods=['POST'])
def product_shipped():
    data = request.json
    
    if data.get('quantity', 0) < 0:
        return jsonify({'status': 'error', 'message': 'Invalid quantity: must be positive'}), 400
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'PRODUCT_SHIPPED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['zone_id'],
        'target_zone_id': None,
        'quantity': data['quantity'],
        'order_id': None,
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/product-moved', methods=['POST'])
def product_moved():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'PRODUCT_MOVED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['from_zone_id'],
        'target_zone_id': data['to_zone_id'],
        'quantity': data['quantity'],
        'order_id': None,
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/product-reserved', methods=['POST'])
def product_reserved():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'PRODUCT_RESERVED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['zone_id'],
        'target_zone_id': None,
        'quantity': data['quantity'],
        'order_id': data.get('order_id'),
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/product-released', methods=['POST'])
def product_released():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'PRODUCT_RELEASED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['zone_id'],
        'target_zone_id': None,
        'quantity': data['quantity'],
        'order_id': data.get('order_id'),
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/inventory-counted', methods=['POST'])
def inventory_counted():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'INVENTORY_COUNTED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['product_id'],
        'zone_id': data['zone_id'],
        'target_zone_id': None,
        'quantity': data['counted_quantity'],
        'order_id': None,
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/order-created', methods=['POST'])
def order_created():
    data = request.json
    
    order_items = [
        {
            'product_id': item['product_id'],
            'zone_id': item['zone_id'],
            'quantity': item['quantity']
        }
        for item in data['items']
    ]
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'ORDER_CREATED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': data['items'][0]['product_id'],
        'zone_id': None,
        'target_zone_id': None,
        'quantity': 0,
        'order_id': data['order_id'],
        'order_items': order_items,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/order-completed', methods=['POST'])
def order_completed():
    data = request.json
    
    event_data = {
        'event_id': str(uuid.uuid4()),
        'event_type': 'ORDER_COMPLETED',
        'timestamp': int(time.time() * 1000),
        'version': get_next_version(),
        'product_id': 'N/A',
        'zone_id': None,
        'target_zone_id': None,
        'quantity': 0,
        'order_id': data['order_id'],
        'order_items': None,
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

@app.route('/api/events/custom', methods=['POST'])
def custom_event():
    data = request.json
    
    event_data = {
        'event_id': data.get('event_id', str(uuid.uuid4())),
        'event_type': data['event_type'],
        'timestamp': data.get('timestamp', int(time.time() * 1000)),
        'version': data.get('version', get_next_version()),
        'product_id': data['product_id'],
        'zone_id': data.get('zone_id'),
        'target_zone_id': data.get('target_zone_id'),
        'quantity': data['quantity'],
        'order_id': data.get('order_id'),
        'order_items': data.get('order_items'),
        'supplier_id': data.get('supplier_id')
    }
    
    use_v2 = 'supplier_id' in data
    success, result = publish_event(event_data, use_v2_schema=use_v2)
    
    if success:
        return jsonify({'status': 'success', 'event_id': result, 'schema_version': 'v2' if use_v2 else 'v1'}), 201
    else:
        return jsonify({'status': 'error', 'message': result}), 500

if __name__ == '__main__':
    print(f"Starting WMS Producer Service...")
    print(f"Kafka Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Schema Registry URL: {SCHEMA_REGISTRY_URL}")
    print(f"Topic: {TOPIC_NAME}")
    app.run(host='0.0.0.0', port=8080, debug=True)
