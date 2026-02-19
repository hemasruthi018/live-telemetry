"""
Payment Service - Demo application for observability platform
Emits logs, metrics, and traces via OpenTelemetry
Calls notification-service for payment confirmations
Uses AWS S3 (LocalStack) to store payment receipts
"""

import logging
import random
import time
import uuid
import json
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
from opentelemetry import trace, metrics
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.semconv.resource import ResourceAttributes
from pythonjsonlogger import jsonlogger
import requests
import boto3
from botocore.config import Config
import os

# Configuration
SERVICE_NAME = "payment-service"
SERVICE_VERSION = "1.0.0"
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
ENVIRONMENT = os.getenv("DEPLOYMENT_ENVIRONMENT", "demo")
NOTIFICATION_SERVICE_URL = os.getenv("NOTIFICATION_SERVICE_URL", "http://notification-service:8003")
AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

# Latency and error injection settings
MIN_LATENCY_MS = int(os.getenv("MIN_LATENCY_MS", "100"))
MAX_LATENCY_MS = int(os.getenv("MAX_LATENCY_MS", "800"))
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.05"))  # 5% error rate

# S3 bucket name
RECEIPTS_BUCKET = "payment-receipts"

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
    
    # Instrument logging and requests
    LoggingInstrumentor().instrument()
    RequestsInstrumentor().instrument()
    
    return trace.get_tracer(SERVICE_NAME), metrics.get_meter(SERVICE_NAME)

tracer, meter = setup_telemetry()

# Custom metrics
payment_counter = meter.create_counter(
    name="payments_processed_total",
    description="Total number of payments processed",
    unit="1"
)

payment_errors = meter.create_counter(
    name="payment_errors_total",
    description="Total number of payment processing errors",
    unit="1"
)

payment_amount = meter.create_histogram(
    name="payment_amount_dollars",
    description="Payment amounts in dollars",
    unit="$"
)

processing_time = meter.create_histogram(
    name="payment_processing_duration_seconds",
    description="Time taken to process a payment",
    unit="s"
)

# S3 metrics
s3_ops = meter.create_counter(
    name="s3_operations_total",
    description="Total S3 operations",
    unit="1"
)

s3_latency = meter.create_histogram(
    name="s3_operation_duration_seconds",
    description="S3 operation duration",
    unit="s"
)

s3_bytes = meter.create_counter(
    name="s3_bytes_total",
    description="Total bytes transferred to/from S3",
    unit="bytes"
)

# In-memory storage for demo (backup)
payments_db: dict = {}

# Setup S3 client
def get_s3_client():
    config = Config(
        region_name=AWS_REGION,
        retries={'max_attempts': 3}
    )
    return boto3.client(
        's3',
        endpoint_url=AWS_ENDPOINT,
        aws_access_key_id='test',
        aws_secret_access_key='test',
        region_name=AWS_REGION,
        config=config
    )

s3 = get_s3_client()

def ensure_bucket_exists():
    """Create S3 bucket if it doesn't exist"""
    try:
        s3.head_bucket(Bucket=RECEIPTS_BUCKET)
        logger.info(f"S3 bucket '{RECEIPTS_BUCKET}' exists")
    except:
        try:
            logger.info(f"Creating S3 bucket '{RECEIPTS_BUCKET}'")
            s3.create_bucket(Bucket=RECEIPTS_BUCKET)
            logger.info(f"S3 bucket '{RECEIPTS_BUCKET}' created")
        except Exception as e:
            logger.warning(f"Could not create bucket: {e}")

# Models
class PaymentCreate(BaseModel):
    order_id: str
    amount: float
    currency: str = "USD"
    customer_id: Optional[str] = None

class Payment(BaseModel):
    id: str
    order_id: str
    amount: float
    currency: str
    customer_id: str
    status: str
    created_at: float
    receipt_url: Optional[str] = None

# Lifespan context manager
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting payment-service", extra={"service": SERVICE_NAME, "version": SERVICE_VERSION, "s3_endpoint": AWS_ENDPOINT})
    ensure_bucket_exists()
    yield
    logger.info("Shutting down payment-service")

# FastAPI app
app = FastAPI(
    title="Payment Service",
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

def save_receipt_to_s3(payment: Payment):
    """Save payment receipt to S3"""
    start = time.time()
    try:
        receipt_data = {
            "payment_id": payment.id,
            "order_id": payment.order_id,
            "amount": payment.amount,
            "currency": payment.currency,
            "customer_id": payment.customer_id,
            "status": payment.status,
            "created_at": payment.created_at,
            "receipt_generated_at": time.time()
        }
        receipt_json = json.dumps(receipt_data, indent=2)
        receipt_bytes = receipt_json.encode('utf-8')
        
        key = f"receipts/{payment.id}.json"
        s3.put_object(
            Bucket=RECEIPTS_BUCKET,
            Key=key,
            Body=receipt_bytes,
            ContentType='application/json'
        )
        
        s3_ops.add(1, {"operation": "put_object", "status": "success"})
        s3_bytes.add(len(receipt_bytes), {"operation": "put_object"})
        duration = time.time() - start
        s3_latency.record(duration, {"operation": "put_object"})
        
        logger.info(f"Receipt saved to S3: {key}", extra={"s3_key": key, "bytes": len(receipt_bytes)})
        return f"s3://{RECEIPTS_BUCKET}/{key}"
    except Exception as e:
        s3_ops.add(1, {"operation": "put_object", "status": "error"})
        logger.error(f"S3 put_object failed: {e}")
        return None

def get_receipt_from_s3(payment_id: str):
    """Get payment receipt from S3"""
    start = time.time()
    try:
        key = f"receipts/{payment_id}.json"
        response = s3.get_object(Bucket=RECEIPTS_BUCKET, Key=key)
        body = response['Body'].read()
        
        s3_ops.add(1, {"operation": "get_object", "status": "success"})
        s3_bytes.add(len(body), {"operation": "get_object"})
        duration = time.time() - start
        s3_latency.record(duration, {"operation": "get_object"})
        
        return json.loads(body.decode('utf-8'))
    except s3.exceptions.NoSuchKey:
        return None
    except Exception as e:
        s3_ops.add(1, {"operation": "get_object", "status": "error"})
        logger.error(f"S3 get_object failed: {e}")
        return None

def send_notification(payment_id: str, customer_id: str, amount: float):
    """Send notification via notification-service"""
    try:
        response = requests.post(
            f"{NOTIFICATION_SERVICE_URL}/notify",
            json={
                "type": "payment_confirmation",
                "recipient": customer_id,
                "message": f"Payment {payment_id} of ${amount:.2f} processed successfully"
            },
            timeout=5
        )
        return response.status_code == 200
    except Exception as e:
        logger.warning(f"Failed to send notification: {e}")
        return False

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": SERVICE_NAME, "storage": "s3"}

@app.get("/ready")
async def readiness_check():
    """Readiness check endpoint"""
    return {"status": "ready", "service": SERVICE_NAME}

@app.post("/payments", response_model=Payment)
async def process_payment(payment: PaymentCreate, request: Request):
    """Process a payment and store receipt in S3"""
    start_time = time.time()
    
    with tracer.start_as_current_span("process_payment") as span:
        payment_id = str(uuid.uuid4())
        span.set_attribute("payment.id", payment_id)
        span.set_attribute("payment.order_id", payment.order_id)
        span.set_attribute("payment.amount", payment.amount)
        span.set_attribute("payment.currency", payment.currency)
        span.set_attribute("aws.service", "s3")
        span.set_attribute("aws.region", AWS_REGION)
        
        logger.info(
            "Processing payment",
            extra={
                "payment_id": payment_id,
                "order_id": payment.order_id,
                "amount": payment.amount,
                "trace_id": span.get_span_context().trace_id,
                "storage": "s3"
            }
        )
        
        # Inject latency
        latency_ms = inject_latency()
        span.set_attribute("injected_latency_ms", latency_ms)
        
        # Simulate random failures
        if should_fail():
            payment_errors.add(1, {"error_type": "processing_failed"})
            logger.error(
                "Payment processing failed",
                extra={"payment_id": payment_id, "error": "simulated_failure"}
            )
            raise HTTPException(status_code=500, detail="Payment processing failed")
        
        # Create payment
        new_payment = Payment(
            id=payment_id,
            order_id=payment.order_id,
            amount=payment.amount,
            currency=payment.currency,
            customer_id=payment.customer_id or f"customer-{random.randint(1000, 9999)}",
            status="completed",
            created_at=time.time()
        )
        
        # Save receipt to S3
        with tracer.start_as_current_span("s3_put_object") as s3_span:
            s3_span.set_attribute("aws.service", "s3")
            s3_span.set_attribute("aws.bucket", RECEIPTS_BUCKET)
            receipt_url = save_receipt_to_s3(new_payment)
            new_payment.receipt_url = receipt_url
        
        # Also keep in memory for quick access
        payments_db[payment_id] = new_payment
        
        # Send notification (distributed tracing demo)
        with tracer.start_as_current_span("send_notification"):
            send_notification(payment_id, new_payment.customer_id, payment.amount)
        
        # Record metrics
        duration = time.time() - start_time
        payment_counter.add(1, {"status": "success", "currency": payment.currency})
        payment_amount.record(payment.amount, {"currency": payment.currency})
        processing_time.record(duration, {"operation": "process"})
        
        logger.info(
            "Payment processed successfully",
            extra={
                "payment_id": payment_id,
                "duration_ms": duration * 1000,
                "receipt_url": receipt_url,
                "storage": "s3"
            }
        )
        
        return new_payment

@app.get("/payments/{payment_id}", response_model=Payment)
async def get_payment(payment_id: str):
    """Get payment by ID"""
    with tracer.start_as_current_span("get_payment") as span:
        span.set_attribute("payment.id", payment_id)
        span.set_attribute("aws.service", "s3")
        
        inject_latency()
        
        if should_fail():
            payment_errors.add(1, {"error_type": "get_failed"})
            raise HTTPException(status_code=500, detail="Failed to retrieve payment")
        
        # Try memory first, then S3
        if payment_id in payments_db:
            return payments_db[payment_id]
        
        # Try to get receipt from S3
        receipt = get_receipt_from_s3(payment_id)
        if receipt:
            return Payment(
                id=receipt['payment_id'],
                order_id=receipt['order_id'],
                amount=receipt['amount'],
                currency=receipt['currency'],
                customer_id=receipt['customer_id'],
                status=receipt['status'],
                created_at=receipt['created_at'],
                receipt_url=f"s3://{RECEIPTS_BUCKET}/receipts/{payment_id}.json"
            )
        
        raise HTTPException(status_code=404, detail="Payment not found")

@app.get("/payments")
async def list_payments():
    """List all payments"""
    with tracer.start_as_current_span("list_payments") as span:
        span.set_attribute("aws.service", "s3")
        
        inject_latency()
        
        if should_fail():
            payment_errors.add(1, {"error_type": "list_failed"})
            raise HTTPException(status_code=500, detail="Failed to list payments")
        
        return list(payments_db.values())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)
