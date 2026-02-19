"""
Order Service - Demo application for observability platform
Emits logs, metrics, and traces via OpenTelemetry
Uses AWS DynamoDB (LocalStack) for order storage
"""

import logging
import random
import time
import uuid
from contextlib import asynccontextmanager
from typing import Optional
from decimal import Decimal

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
from opentelemetry import trace, metrics
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.semconv.resource import ResourceAttributes
from pythonjsonlogger import jsonlogger
import boto3
from botocore.config import Config
import os

# Configuration
SERVICE_NAME = "order-service"
SERVICE_VERSION = "1.0.0"
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
ENVIRONMENT = os.getenv("DEPLOYMENT_ENVIRONMENT", "demo")
AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

# Latency and error injection settings
MIN_LATENCY_MS = int(os.getenv("MIN_LATENCY_MS", "50"))
MAX_LATENCY_MS = int(os.getenv("MAX_LATENCY_MS", "500"))
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.07"))  # 7% error rate

# DynamoDB table name
ORDERS_TABLE = "orders"

# Setup structured JSON logging
def setup_logging():
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    
    handler = logging.StreamHandler()
    formatter = jsonlogger.JsonFormatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        rename_fields={"asctime": "timestamp", "levelname": "level"}
    )
    handler.setFormatter(formatter)
    logger.handlers = [handler]
    
    return logging.getLogger(SERVICE_NAME)

logger = setup_logging()

# Setup OpenTelemetry
def setup_telemetry():
    resource = Resource.create({
        ResourceAttributes.SERVICE_NAME: SERVICE_NAME,
        ResourceAttributes.SERVICE_VERSION: SERVICE_VERSION,
        ResourceAttributes.DEPLOYMENT_ENVIRONMENT: ENVIRONMENT,
        "application": "observability-app",
    })
    
    # Traces
    trace_provider = TracerProvider(resource=resource)
    trace_provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=OTEL_ENDPOINT, insecure=True))
    )
    trace.set_tracer_provider(trace_provider)
    
    # Metrics
    metric_reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(endpoint=OTEL_ENDPOINT, insecure=True),
        export_interval_millis=5000
    )
    meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
    metrics.set_meter_provider(meter_provider)
    
    # Instrument logging
    LoggingInstrumentor().instrument()
    
    return trace.get_tracer(SERVICE_NAME), metrics.get_meter(SERVICE_NAME)

tracer, meter = setup_telemetry()

# Custom metrics
order_counter = meter.create_counter(
    name="orders_created_total",
    description="Total number of orders created",
    unit="1"
)

order_errors = meter.create_counter(
    name="order_errors_total",
    description="Total number of order processing errors",
    unit="1"
)

processing_time = meter.create_histogram(
    name="order_processing_duration_seconds",
    description="Time taken to process an order",
    unit="s"
)

# DynamoDB metrics
dynamodb_ops = meter.create_counter(
    name="dynamodb_operations_total",
    description="Total DynamoDB operations",
    unit="1"
)

dynamodb_latency = meter.create_histogram(
    name="dynamodb_operation_duration_seconds",
    description="DynamoDB operation duration",
    unit="s"
)

# Setup DynamoDB client
def get_dynamodb_client():
    config = Config(
        region_name=AWS_REGION,
        retries={'max_attempts': 3}
    )
    return boto3.client(
        'dynamodb',
        endpoint_url=AWS_ENDPOINT,
        aws_access_key_id='test',
        aws_secret_access_key='test',
        region_name=AWS_REGION,
        config=config
    )

dynamodb = get_dynamodb_client()

def ensure_table_exists():
    """Create DynamoDB table if it doesn't exist"""
    try:
        dynamodb.describe_table(TableName=ORDERS_TABLE)
        logger.info(f"DynamoDB table '{ORDERS_TABLE}' exists")
    except dynamodb.exceptions.ResourceNotFoundException:
        logger.info(f"Creating DynamoDB table '{ORDERS_TABLE}'")
        dynamodb.create_table(
            TableName=ORDERS_TABLE,
            KeySchema=[
                {'AttributeName': 'id', 'KeyType': 'HASH'}
            ],
            AttributeDefinitions=[
                {'AttributeName': 'id', 'AttributeType': 'S'}
            ],
            BillingMode='PAY_PER_REQUEST'
        )
        dynamodb.get_waiter('table_exists').wait(TableName=ORDERS_TABLE)
        logger.info(f"DynamoDB table '{ORDERS_TABLE}' created")
    except Exception as e:
        logger.warning(f"Could not check/create table: {e}")

# Models
class OrderCreate(BaseModel):
    item: str
    quantity: int = 1
    customer_id: Optional[str] = None

class Order(BaseModel):
    id: str
    item: str
    quantity: int
    customer_id: str
    status: str
    created_at: float

# Lifespan context manager
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting order-service", extra={"service": SERVICE_NAME, "version": SERVICE_VERSION, "dynamodb_endpoint": AWS_ENDPOINT})
    ensure_table_exists()
    yield
    logger.info("Shutting down order-service")

# FastAPI app
app = FastAPI(
    title="Order Service",
    version=SERVICE_VERSION,
    lifespan=lifespan
)

# Instrument FastAPI
FastAPIInstrumentor.instrument_app(app)

def inject_latency():
    """Inject random latency to simulate real-world conditions"""
    latency_ms = random.randint(MIN_LATENCY_MS, MAX_LATENCY_MS)
    time.sleep(latency_ms / 1000.0)
    return latency_ms

def should_fail():
    """Determine if this request should fail based on error rate"""
    return random.random() < ERROR_RATE

def save_order_to_dynamodb(order: Order):
    """Save order to DynamoDB"""
    start = time.time()
    try:
        dynamodb.put_item(
            TableName=ORDERS_TABLE,
            Item={
                'id': {'S': order.id},
                'item': {'S': order.item},
                'quantity': {'N': str(order.quantity)},
                'customer_id': {'S': order.customer_id},
                'status': {'S': order.status},
                'created_at': {'N': str(order.created_at)}
            }
        )
        dynamodb_ops.add(1, {"operation": "put_item", "status": "success"})
        duration = time.time() - start
        dynamodb_latency.record(duration, {"operation": "put_item"})
        return True
    except Exception as e:
        dynamodb_ops.add(1, {"operation": "put_item", "status": "error"})
        logger.error(f"DynamoDB put_item failed: {e}")
        return False

def get_order_from_dynamodb(order_id: str):
    """Get order from DynamoDB"""
    start = time.time()
    try:
        response = dynamodb.get_item(
            TableName=ORDERS_TABLE,
            Key={'id': {'S': order_id}}
        )
        dynamodb_ops.add(1, {"operation": "get_item", "status": "success"})
        duration = time.time() - start
        dynamodb_latency.record(duration, {"operation": "get_item"})
        
        if 'Item' not in response:
            return None
        
        item = response['Item']
        return Order(
            id=item['id']['S'],
            item=item['item']['S'],
            quantity=int(item['quantity']['N']),
            customer_id=item['customer_id']['S'],
            status=item['status']['S'],
            created_at=float(item['created_at']['N'])
        )
    except Exception as e:
        dynamodb_ops.add(1, {"operation": "get_item", "status": "error"})
        logger.error(f"DynamoDB get_item failed: {e}")
        return None

def list_orders_from_dynamodb():
    """List all orders from DynamoDB"""
    start = time.time()
    try:
        response = dynamodb.scan(TableName=ORDERS_TABLE)
        dynamodb_ops.add(1, {"operation": "scan", "status": "success"})
        duration = time.time() - start
        dynamodb_latency.record(duration, {"operation": "scan"})
        
        orders = []
        for item in response.get('Items', []):
            orders.append(Order(
                id=item['id']['S'],
                item=item['item']['S'],
                quantity=int(item['quantity']['N']),
                customer_id=item['customer_id']['S'],
                status=item['status']['S'],
                created_at=float(item['created_at']['N'])
            ))
        return orders
    except Exception as e:
        dynamodb_ops.add(1, {"operation": "scan", "status": "error"})
        logger.error(f"DynamoDB scan failed: {e}")
        return []

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": SERVICE_NAME, "storage": "dynamodb"}

@app.get("/ready")
async def readiness_check():
    """Readiness check endpoint"""
    return {"status": "ready", "service": SERVICE_NAME}

@app.post("/orders", response_model=Order)
async def create_order(order: OrderCreate, request: Request):
    """Create a new order (stored in DynamoDB)"""
    start_time = time.time()
    
    with tracer.start_as_current_span("create_order") as span:
        order_id = str(uuid.uuid4())
        span.set_attribute("order.id", order_id)
        span.set_attribute("order.item", order.item)
        span.set_attribute("order.quantity", order.quantity)
        span.set_attribute("aws.service", "dynamodb")
        span.set_attribute("aws.region", AWS_REGION)
        
        logger.info(
            "Processing order",
            extra={
                "order_id": order_id,
                "item": order.item,
                "quantity": order.quantity,
                "trace_id": span.get_span_context().trace_id,
                "storage": "dynamodb"
            }
        )
        
        # Inject latency
        latency_ms = inject_latency()
        span.set_attribute("injected_latency_ms", latency_ms)
        
        # Simulate random failures
        if should_fail():
            order_errors.add(1, {"error_type": "processing_failed"})
            logger.error(
                "Order processing failed",
                extra={"order_id": order_id, "error": "simulated_failure"}
            )
            raise HTTPException(status_code=500, detail="Order processing failed")
        
        # Create order
        new_order = Order(
            id=order_id,
            item=order.item,
            quantity=order.quantity,
            customer_id=order.customer_id or f"customer-{random.randint(1000, 9999)}",
            status="created",
            created_at=time.time()
        )
        
        # Save to DynamoDB
        with tracer.start_as_current_span("dynamodb_put_item") as db_span:
            db_span.set_attribute("aws.service", "dynamodb")
            db_span.set_attribute("aws.table", ORDERS_TABLE)
            if not save_order_to_dynamodb(new_order):
                raise HTTPException(status_code=500, detail="Failed to save order to DynamoDB")
        
        # Record metrics
        duration = time.time() - start_time
        order_counter.add(1, {"status": "success"})
        processing_time.record(duration, {"operation": "create"})
        
        logger.info(
            "Order created successfully",
            extra={
                "order_id": order_id,
                "duration_ms": duration * 1000,
                "storage": "dynamodb"
            }
        )
        
        return new_order

@app.get("/orders/{order_id}", response_model=Order)
async def get_order(order_id: str):
    """Get order by ID from DynamoDB"""
    with tracer.start_as_current_span("get_order") as span:
        span.set_attribute("order.id", order_id)
        span.set_attribute("aws.service", "dynamodb")
        
        inject_latency()
        
        if should_fail():
            order_errors.add(1, {"error_type": "get_failed"})
            raise HTTPException(status_code=500, detail="Failed to retrieve order")
        
        order = get_order_from_dynamodb(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        
        return order

@app.get("/orders")
async def list_orders():
    """List all orders from DynamoDB"""
    with tracer.start_as_current_span("list_orders") as span:
        span.set_attribute("aws.service", "dynamodb")
        
        inject_latency()
        
        if should_fail():
            order_errors.add(1, {"error_type": "list_failed"})
            raise HTTPException(status_code=500, detail="Failed to list orders")
        
        return list_orders_from_dynamodb()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)
