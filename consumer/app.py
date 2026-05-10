import os
import sys
import json
import time
import logging
import threading
from datetime import datetime
from typing import Dict, Any, Optional, List

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from confluent_kafka.avro import AvroConsumer
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import ConsistencyLevel, BatchStatement, BatchType
from cassandra.auth import PlainTextAuthProvider
from flask import Flask, jsonify
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://localhost:8081')
CASSANDRA_CONTACT_POINTS = os.getenv('CASSANDRA_CONTACT_POINTS', 'localhost').split(',')
CASSANDRA_KEYSPACE = os.getenv('CASSANDRA_KEYSPACE', 'warehouse')
CASSANDRA_DC = os.getenv('CASSANDRA_DC', 'dc1')
CONSUMER_GROUP_ID = os.getenv('CONSUMER_GROUP_ID', 'warehouse-state-consumer')
TOPIC_NAME = 'warehouse-events'
DLQ_TOPIC_NAME = 'warehouse-events-dlq'

events_processed_total = Counter(
    'events_processed_total',
    'Total number of events processed',
    ['event_type', 'status']
)

event_processing_duration = Histogram(
    'event_processing_duration_seconds',
    'Time spent processing events',
    ['event_type']
)

cassandra_write_errors = Counter(
    'cassandra_write_errors_total',
    'Total number of Cassandra write errors'
)

consumer_lag = Gauge(
    'consumer_lag',
    'Consumer lag per partition',
    ['partition']
)

dlq_events_total = Counter(
    'dlq_events_total',
    'Total number of events sent to DLQ',
    ['reason']
)

app = Flask(__name__)

class WarehouseConsumer:
    def __init__(self):
        self.running = False
        self.cassandra_session = None
        self.kafka_consumer = None
        self.dlq_producer = None
        self.prepared_statements = {}
        
    def connect_cassandra(self):
        logger.info(f"Connecting to Cassandra: {CASSANDRA_CONTACT_POINTS}")
        
        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(
                DCAwareRoundRobinPolicy(local_dc=CASSANDRA_DC)
            ),
            consistency_level=ConsistencyLevel.QUORUM,
            request_timeout=15
        )
        
        cluster = Cluster(
            contact_points=CASSANDRA_CONTACT_POINTS,
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            protocol_version=4
        )
        
        self.cassandra_session = cluster.connect(CASSANDRA_KEYSPACE)
        logger.info("Connected to Cassandra successfully")
        
        self._prepare_statements()
        
    def _prepare_statements(self):
        self.prepared_statements['check_processed'] = self.cassandra_session.prepare(
            "SELECT event_id FROM processed_events WHERE event_id = ?"
        )
        
        self.prepared_statements['insert_processed'] = self.cassandra_session.prepare(
            "INSERT INTO processed_events (event_id, event_type, processed_at, partition, offset) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        
        self.prepared_statements['get_inventory'] = self.cassandra_session.prepare(
            "SELECT available_quantity, reserved_quantity, last_event_version "
            "FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
        )
        
        self.prepared_statements['update_inventory_pz'] = self.cassandra_session.prepare(
            "UPDATE inventory_by_product_zone "
            "SET available_quantity = ?, reserved_quantity = ?, last_updated = ?, "
            "last_event_id = ?, last_event_version = ?, supplier_id = ? "
            "WHERE product_id = ? AND zone_id = ?"
        )
        
        self.prepared_statements['update_inventory_p'] = self.cassandra_session.prepare(
            "UPDATE inventory_by_product "
            "SET available_quantity = ?, reserved_quantity = ?, last_updated = ?, supplier_id = ? "
            "WHERE product_id = ? AND zone_id = ?"
        )
        
        self.prepared_statements['update_inventory_z'] = self.cassandra_session.prepare(
            "UPDATE inventory_by_zone "
            "SET available_quantity = ?, reserved_quantity = ?, last_updated = ?, supplier_id = ? "
            "WHERE zone_id = ? AND product_id = ?"
        )
        
        self.prepared_statements['insert_history'] = self.cassandra_session.prepare(
            "INSERT INTO event_history "
            "(product_id, event_timestamp, event_id, event_type, zone_id, quantity, event_version) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        
        self.prepared_statements['insert_order'] = self.cassandra_session.prepare(
            "INSERT INTO orders (order_id, status, created_at, last_updated) VALUES (?, ?, ?, ?)"
        )
        
        self.prepared_statements['update_order'] = self.cassandra_session.prepare(
            "UPDATE orders SET status = ?, completed_at = ?, last_updated = ? WHERE order_id = ?"
        )
        
        self.prepared_statements['insert_order_item'] = self.cassandra_session.prepare(
            "INSERT INTO order_items (order_id, product_id, zone_id, quantity) VALUES (?, ?, ?, ?)"
        )
        
        logger.info("Prepared statements created")
        
    def connect_kafka(self):
        logger.info(f"Connecting to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        
        consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'schema.registry.url': SCHEMA_REGISTRY_URL,
            'group.id': CONSUMER_GROUP_ID,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'max.poll.interval.ms': 300000,
            'session.timeout.ms': 60000
        }
        
        self.kafka_consumer = AvroConsumer(consumer_config)
        self.kafka_consumer.subscribe([TOPIC_NAME])
        logger.info(f"Subscribed to topic: {TOPIC_NAME}")
        
        dlq_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'consumer-dlq-producer'
        }
        self.dlq_producer = Producer(dlq_config)
        logger.info("DLQ producer created")
        
    def is_event_processed(self, event_id: str) -> bool:
        try:
            result = self.cassandra_session.execute(
                self.prepared_statements['check_processed'],
                [event_id]
            )
            return result.one() is not None
        except Exception as e:
            logger.error(f"Error checking processed event: {e}")
            return False
            
    def mark_event_processed(self, event_id: str, event_type: str, partition: int, offset: int):
        try:
            self.cassandra_session.execute(
                self.prepared_statements['insert_processed'],
                [event_id, event_type, datetime.now(), partition, offset]
            )
        except Exception as e:
            logger.error(f"Error marking event as processed: {e}")
            
    def should_process_event(self, product_id: str, zone_id: str, event_version: int) -> bool:
        try:
            result = self.cassandra_session.execute(
                self.prepared_statements['get_inventory'],
                [product_id, zone_id]
            )
            row = result.one()
            
            if row is None:
                return True
                
            last_version = row.last_event_version or 0
            
            if event_version <= last_version:
                logger.warning(
                    f"Skipping out-of-order event: product={product_id}, zone={zone_id}, "
                    f"event_version={event_version}, last_version={last_version}"
                )
                return False
                
            return True
        except Exception as e:
            logger.error(f"Error checking event version: {e}")
            return True
            
    def send_to_dlq(self, event: Dict[str, Any], error_reason: str, partition: int, offset: int):
        try:
            dlq_message = {
                'original_event': event,
                'error_reason': error_reason,
                'error_code': 'PROCESSING_ERROR',
                'failed_at': datetime.now().isoformat(),
                'kafka_metadata': {
                    'partition': partition,
                    'offset': offset,
                    'topic': TOPIC_NAME
                }
            }
            
            self.dlq_producer.produce(
                topic=DLQ_TOPIC_NAME,
                value=json.dumps(dlq_message).encode('utf-8')
            )
            self.dlq_producer.flush()
            
            dlq_events_total.labels(reason=error_reason).inc()
            logger.info(f"Event sent to DLQ: {event.get('event_id')} - {error_reason}")
        except Exception as e:
            logger.error(f"Error sending to DLQ: {e}")
            
    def process_product_received(self, event: Dict[str, Any]):
        product_id = event['product_id']
        zone_id = event['zone_id']
        quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if quantity < 0:
            raise ValueError(f"Invalid quantity: {quantity} (must be positive)")
            
        if not self.should_process_event(product_id, zone_id, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, zone_id]
        )
        row = result.one()
        
        if row:
            new_available = row.available_quantity + quantity
            new_reserved = row.reserved_quantity
        else:
            new_available = quantity
            new_reserved = 0
            
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [new_available, new_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, zone_id]
        )
        
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [new_available, new_reserved, datetime.now(), supplier_id, product_id, zone_id]
        )
        
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [new_available, new_reserved, datetime.now(), supplier_id, zone_id, product_id]
        )
        
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], zone_id, quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"PRODUCT_RECEIVED: {product_id} in {zone_id}, qty={quantity}, new_available={new_available}")
        
    def process_product_shipped(self, event: Dict[str, Any]):
        product_id = event['product_id']
        zone_id = event['zone_id']
        quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if quantity < 0:
            raise ValueError(f"Invalid quantity: {quantity} (must be positive)")
            
        if not self.should_process_event(product_id, zone_id, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, zone_id]
        )
        row = result.one()
        
        if not row:
            raise ValueError(f"Product {product_id} not found in zone {zone_id}")
            
        new_available = row.available_quantity - quantity
        new_reserved = row.reserved_quantity
        
        if new_available < 0:
            raise ValueError(f"Insufficient inventory: available={row.available_quantity}, requested={quantity}")
            
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [new_available, new_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, zone_id]
        )
        
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [new_available, new_reserved, datetime.now(), supplier_id, product_id, zone_id]
        )
        
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [new_available, new_reserved, datetime.now(), supplier_id, zone_id, product_id]
        )
        
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], zone_id, quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"PRODUCT_SHIPPED: {product_id} from {zone_id}, qty={quantity}, new_available={new_available}")
        
    def process_product_moved(self, event: Dict[str, Any]):
        product_id = event['product_id']
        from_zone = event['zone_id']
        to_zone = event['target_zone_id']
        quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if not self.should_process_event(product_id, from_zone, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, from_zone]
        )
        from_row = result.one()
        
        if not from_row:
            raise ValueError(f"Product {product_id} not found in zone {from_zone}")
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, to_zone]
        )
        to_row = result.one()
        
        from_available = from_row.available_quantity - quantity
        from_reserved = from_row.reserved_quantity
        
        if from_available < 0:
            raise ValueError(f"Insufficient inventory in {from_zone}")
            
        if to_row:
            to_available = to_row.available_quantity + quantity
            to_reserved = to_row.reserved_quantity
        else:
            to_available = quantity
            to_reserved = 0
            
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [from_available, from_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, from_zone]
        )
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [from_available, from_reserved, datetime.now(), supplier_id, product_id, from_zone]
        )
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [from_available, from_reserved, datetime.now(), supplier_id, from_zone, product_id]
        )
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [to_available, to_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, to_zone]
        )
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [to_available, to_reserved, datetime.now(), supplier_id, product_id, to_zone]
        )
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [to_available, to_reserved, datetime.now(), supplier_id, to_zone, product_id]
        )
        
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], from_zone, quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"PRODUCT_MOVED: {product_id} from {from_zone} to {to_zone}, qty={quantity}")
        
    def process_product_reserved(self, event: Dict[str, Any]):
        product_id = event['product_id']
        zone_id = event['zone_id']
        quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if not self.should_process_event(product_id, zone_id, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, zone_id]
        )
        row = result.one()
        
        if not row:
            raise ValueError(f"Product {product_id} not found in zone {zone_id}")
            
        new_available = row.available_quantity - quantity
        new_reserved = row.reserved_quantity + quantity
        
        if new_available < 0:
            raise ValueError(f"Insufficient available inventory")
            
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [new_available, new_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [new_available, new_reserved, datetime.now(), supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [new_available, new_reserved, datetime.now(), supplier_id, zone_id, product_id]
        )
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], zone_id, quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"PRODUCT_RESERVED: {product_id} in {zone_id}, qty={quantity}")
        
    def process_product_released(self, event: Dict[str, Any]):
        product_id = event['product_id']
        zone_id = event['zone_id']
        quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if not self.should_process_event(product_id, zone_id, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, zone_id]
        )
        row = result.one()
        
        if not row:
            raise ValueError(f"Product {product_id} not found in zone {zone_id}")
            
        new_available = row.available_quantity + quantity
        new_reserved = row.reserved_quantity - quantity
        
        if new_reserved < 0:
            raise ValueError(f"Insufficient reserved inventory")
            
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [new_available, new_reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [new_available, new_reserved, datetime.now(), supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [new_available, new_reserved, datetime.now(), supplier_id, zone_id, product_id]
        )
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], zone_id, quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"PRODUCT_RELEASED: {product_id} in {zone_id}, qty={quantity}")
        
    def process_inventory_counted(self, event: Dict[str, Any]):
        product_id = event['product_id']
        zone_id = event['zone_id']
        counted_quantity = event['quantity']
        event_version = event['version']
        supplier_id = event.get('supplier_id')
        
        if not self.should_process_event(product_id, zone_id, event_version):
            return
            
        result = self.cassandra_session.execute(
            self.prepared_statements['get_inventory'],
            [product_id, zone_id]
        )
        row = result.one()
        reserved = row.reserved_quantity if row else 0
        
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_inventory_pz'],
            [counted_quantity, reserved, datetime.now(), event['event_id'], 
             event_version, supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_p'],
            [counted_quantity, reserved, datetime.now(), supplier_id, product_id, zone_id]
        )
        batch.add(
            self.prepared_statements['update_inventory_z'],
            [counted_quantity, reserved, datetime.now(), supplier_id, zone_id, product_id]
        )
        batch.add(
            self.prepared_statements['insert_history'],
            [product_id, datetime.fromtimestamp(event['timestamp'] / 1000), 
             event['event_id'], event['event_type'], zone_id, counted_quantity, event_version]
        )
        
        self.cassandra_session.execute(batch)
        logger.info(f"INVENTORY_COUNTED: {product_id} in {zone_id}, counted={counted_quantity}")
        
    def process_order_created(self, event: Dict[str, Any]):
        order_id = event['order_id']
        order_items = event.get('order_items', [])
        
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['insert_order'],
            [order_id, 'CREATED', datetime.now(), datetime.now()]
        )
        
        for item in order_items:
            product_id = item['product_id']
            zone_id = item['zone_id']
            quantity = item['quantity']
            
            batch.add(
                self.prepared_statements['insert_order_item'],
                [order_id, product_id, zone_id, quantity]
            )
            
            result = self.cassandra_session.execute(
                self.prepared_statements['get_inventory'],
                [product_id, zone_id]
            )
            row = result.one()
            
            if not row:
                raise ValueError(f"Product {product_id} not found in zone {zone_id}")
                
            new_available = row.available_quantity - quantity
            new_reserved = row.reserved_quantity + quantity
            
            if new_available < 0:
                raise ValueError(f"Insufficient inventory for {product_id}")
                
            batch.add(
                self.prepared_statements['update_inventory_pz'],
                [new_available, new_reserved, datetime.now(), event['event_id'], 
                 event['version'], event.get('supplier_id'), product_id, zone_id]
            )
            batch.add(
                self.prepared_statements['update_inventory_p'],
                [new_available, new_reserved, datetime.now(), event.get('supplier_id'), product_id, zone_id]
            )
            batch.add(
                self.prepared_statements['update_inventory_z'],
                [new_available, new_reserved, datetime.now(), event.get('supplier_id'), zone_id, product_id]
            )
        
        self.cassandra_session.execute(batch)
        logger.info(f"ORDER_CREATED: {order_id} with {len(order_items)} items")
        
    def process_order_completed(self, event: Dict[str, Any]):
        order_id = event['order_id']
        
        query = "SELECT product_id, zone_id, quantity FROM order_items WHERE order_id = ?"
        result = self.cassandra_session.execute(query, [order_id])
        
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        
        batch.add(
            self.prepared_statements['update_order'],
            ['COMPLETED', datetime.now(), datetime.now(), order_id]
        )
        
        for row in result:
            product_id = row.product_id
            zone_id = row.zone_id
            quantity = row.quantity
            
            inv_result = self.cassandra_session.execute(
                self.prepared_statements['get_inventory'],
                [product_id, zone_id]
            )
            inv_row = inv_result.one()
            
            if inv_row:
                new_reserved = inv_row.reserved_quantity - quantity
                
                batch.add(
                    self.prepared_statements['update_inventory_pz'],
                    [inv_row.available_quantity, new_reserved, datetime.now(), event['event_id'], 
                     event['version'], event.get('supplier_id'), product_id, zone_id]
                )
                batch.add(
                    self.prepared_statements['update_inventory_p'],
                    [inv_row.available_quantity, new_reserved, datetime.now(), event.get('supplier_id'), product_id, zone_id]
                )
                batch.add(
                    self.prepared_statements['update_inventory_z'],
                    [inv_row.available_quantity, new_reserved, datetime.now(), event.get('supplier_id'), zone_id, product_id]
                )
        
        self.cassandra_session.execute(batch)
        logger.info(f"ORDER_COMPLETED: {order_id}")
        
    def process_event(self, event: Dict[str, Any], partition: int, offset: int):
        event_id = event['event_id']
        event_type = event['event_type']
        
        start_time = time.time()
        
        try:
            if self.is_event_processed(event_id):
                logger.info(f"Event {event_id} already processed, skipping (idempotency)")
                events_processed_total.labels(event_type=event_type, status='duplicate').inc()
                return
                
            if event.get('quantity', 0) < 0 and event_type in ['PRODUCT_SHIPPED', 'PRODUCT_RECEIVED']:
                raise ValueError(f"Invalid quantity: {event['quantity']} (must be positive)")
                
            if event_type == 'PRODUCT_RECEIVED':
                self.process_product_received(event)
            elif event_type == 'PRODUCT_SHIPPED':
                self.process_product_shipped(event)
            elif event_type == 'PRODUCT_MOVED':
                self.process_product_moved(event)
            elif event_type == 'PRODUCT_RESERVED':
                self.process_product_reserved(event)
            elif event_type == 'PRODUCT_RELEASED':
                self.process_product_released(event)
            elif event_type == 'INVENTORY_COUNTED':
                self.process_inventory_counted(event)
            elif event_type == 'ORDER_CREATED':
                self.process_order_created(event)
            elif event_type == 'ORDER_COMPLETED':
                self.process_order_completed(event)
            else:
                raise ValueError(f"Unknown event type: {event_type}")
                
            self.mark_event_processed(event_id, event_type, partition, offset)
            
            duration = time.time() - start_time
            event_processing_duration.labels(event_type=event_type).observe(duration)
            events_processed_total.labels(event_type=event_type, status='success').inc()
            
            logger.info(
                f"Event processed: event_id={event_id}, event_type={event_type}, "
                f"partition={partition}, offset={offset}, duration={duration:.3f}s"
            )
            
        except Exception as e:
            logger.error(f"Error processing event {event_id}: {e}", exc_info=True)
            events_processed_total.labels(event_type=event_type, status='error').inc()
            cassandra_write_errors.inc()
            
            self.send_to_dlq(event, str(e), partition, offset)
            
            self.mark_event_processed(event_id, event_type, partition, offset)
            
    def update_consumer_lag(self):
        try:
            partitions = self.kafka_consumer.assignment()
            
            for partition in partitions:
                committed = self.kafka_consumer.committed([partition])
                if committed and committed[0]:
                    committed_offset = committed[0].offset
                else:
                    committed_offset = 0
                    
                low, high = self.kafka_consumer.get_watermark_offsets(partition)
                
                lag = high - committed_offset
                consumer_lag.labels(partition=str(partition.partition)).set(lag)
                
        except Exception as e:
            logger.error(f"Error updating consumer lag: {e}")
            
    def run(self):
        self.running = True
        logger.info("Starting consumer loop...")
        
        try:
            while self.running:
                msg = self.kafka_consumer.poll(timeout=1.0)
                
                if msg is None:
                    self.update_consumer_lag()
                    continue
                    
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Reached end of partition {msg.partition()}")
                    else:
                        logger.error(f"Kafka error: {msg.error()}")
                    continue
                    
                event = msg.value()
                partition = msg.partition()
                offset = msg.offset()
                
                logger.debug(f"Received event: partition={partition}, offset={offset}")
                
                self.process_event(event, partition, offset)
                
                self.kafka_consumer.commit(message=msg)
                
                self.update_consumer_lag()
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as e:
            logger.error(f"Fatal error in consumer loop: {e}", exc_info=True)
        finally:
            self.shutdown()
            
    def shutdown(self):
        logger.info("Shutting down consumer...")
        self.running = False
        
        if self.kafka_consumer:
            self.kafka_consumer.close()
            
        if self.dlq_producer:
            self.dlq_producer.flush()
            
        logger.info("Consumer shutdown complete")


consumer_instance = None

@app.route('/health', methods=['GET'])
def health():
    try:
        if consumer_instance is None or consumer_instance.kafka_consumer is None:
            return jsonify({'status': 'unhealthy', 'reason': 'Kafka not connected'}), 503
            
        if consumer_instance.cassandra_session is None:
            return jsonify({'status': 'unhealthy', 'reason': 'Cassandra not connected'}), 503
            
        consumer_instance.cassandra_session.execute("SELECT now() FROM system.local")
        
        return jsonify({
            'status': 'healthy',
            'service': 'warehouse-consumer',
            'kafka_connected': True,
            'cassandra_connected': True
        }), 200
        
    except Exception as e:
        return jsonify({
            'status': 'unhealthy',
            'reason': str(e)
        }), 503

@app.route('/metrics', methods=['GET'])
def metrics():
    return generate_latest(), 200, {'Content-Type': CONTENT_TYPE_LATEST}

def run_flask():
    app.run(host='0.0.0.0', port=8082, debug=False, use_reloader=False)

def main():
    global consumer_instance
    
    logger.info("=== Warehouse Consumer Service ===")
    logger.info(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Schema Registry: {SCHEMA_REGISTRY_URL}")
    logger.info(f"Cassandra: {CASSANDRA_CONTACT_POINTS}")
    logger.info(f"Consumer Group: {CONSUMER_GROUP_ID}")
    
    consumer_instance = WarehouseConsumer()
    
    logger.info("Connecting to Cassandra...")
    consumer_instance.connect_cassandra()
    
    logger.info("Connecting to Kafka...")
    consumer_instance.connect_kafka()
    
    logger.info("Starting health/metrics server on port 8082...")
    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()
    
    time.sleep(2)
    
    logger.info("Starting event processing...")
    consumer_instance.run()

if __name__ == '__main__':
    main()