"""
ScaleApp API Service - Main API entry point
Uses DynamoDB for data storage
"""

import logging
import random
import time
import uuid
from contextlib import asynccontextmanager
from typing import Optional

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
from opentelemetry.sdk.metrics.view import View, ExplicitBucketHistogramAggregation
from opentelemetry.sdk.resources import Resource
from opentelemetry.semconv.resource import ResourceAttributes
from pythonjsonlogger import jsonlogger
import boto3
from botocore.config import Config
import os

# Configuration
SERVICE_NAME = "scaleapp-api-service"
APPLICATION_NAME = "scaleapp"
SERVICE_VERSION = "1.0.0"
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://scaleapp-otel-collector:4317")
ENVIRONMENT = os.getenv("DEPLOYMENT_ENVIRONMENT", "aws-production")
AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

MIN_LATENCY_MS = int(os.getenv("MIN_LATENCY_MS", "30"))
MAX_LATENCY_MS = int(os.getenv("MAX_LATENCY_MS", "400"))
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.04"))

TABLE_NAME = "scaleapp_requests"

# Same histogram buckets as Observability App (in milliseconds for HTTP duration)
HTTP_DURATION_BUCKETS = (0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0, 10000.0)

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

def setup_telemetry():
    resource = Resource.create({
        ResourceAttributes.SERVICE_NAME: SERVICE_NAME,
        ResourceAttributes.SERVICE_VERSION: SERVICE_VERSION,
        ResourceAttributes.DEPLOYMENT_ENVIRONMENT: ENVIRONMENT,
        "application": APPLICATION_NAME,
    })
    
    trace_provider = TracerProvider(resource=resource)
    trace_provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=OTEL_ENDPOINT, insecure=True))
    )
    trace.set_tracer_provider(trace_provider)
    
    # Define histogram view with explicit buckets matching Observability App
    http_duration_view = View(
        instrument_name="http.server.duration",
        aggregation=ExplicitBucketHistogramAggregation(HTTP_DURATION_BUCKETS),
    )
    
    metric_reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(endpoint=OTEL_ENDPOINT, insecure=True),
        export_interval_millis=5000
    )
    meter_provider = MeterProvider(
        resource=resource, 
        metric_readers=[metric_reader],
        views=[http_duration_view]
    )
    metrics.set_meter_provider(meter_provider)
    
    LoggingInstrumentor().instrument()
    return trace.get_tracer(SERVICE_NAME), metrics.get_meter(SERVICE_NAME)

tracer, meter = setup_telemetry()

# Metrics
request_counter = meter.create_counter("api_requests_total", description="Total API requests", unit="1")
request_errors = meter.create_counter("api_errors_total", description="Total API errors", unit="1")
processing_time = meter.create_histogram("api_processing_duration_seconds", description="API processing time", unit="s")
dynamodb_ops = meter.create_counter("dynamodb_operations_total", description="DynamoDB operations", unit="1")
dynamodb_latency = meter.create_histogram("dynamodb_operation_duration_seconds", description="DynamoDB latency", unit="s")

# DynamoDB client
def get_dynamodb_client():
    return boto3.client('dynamodb', endpoint_url=AWS_ENDPOINT, aws_access_key_id='test',
                       aws_secret_access_key='test', region_name=AWS_REGION)

dynamodb = get_dynamodb_client()

def ensure_table_exists():
    try:
        dynamodb.describe_table(TableName=TABLE_NAME)
    except dynamodb.exceptions.ResourceNotFoundException:
        dynamodb.create_table(
            TableName=TABLE_NAME,
            KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        dynamodb.get_waiter('table_exists').wait(TableName=TABLE_NAME)
    except Exception as e:
        logger.warning(f"Table check failed: {e}")

class RequestCreate(BaseModel):
    action: str
    data: Optional[str] = None

class RequestResponse(BaseModel):
    id: str
    action: str
    data: str
    status: str
    created_at: float

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting scaleapp-api-service", extra={"application": APPLICATION_NAME})
    ensure_table_exists()
    yield
    logger.info("Shutting down scaleapp-api-service")

app = FastAPI(title="ScaleApp API Service", version=SERVICE_VERSION, lifespan=lifespan)
FastAPIInstrumentor.instrument_app(app)

def inject_latency():
    latency_ms = random.randint(MIN_LATENCY_MS, MAX_LATENCY_MS)
    time.sleep(latency_ms / 1000.0)
    return latency_ms

def should_fail():
    return random.random() < ERROR_RATE

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": SERVICE_NAME, "application": APPLICATION_NAME}

@app.get("/ready")
async def readiness_check():
    return {"status": "ready", "service": SERVICE_NAME}

@app.post("/api/requests", response_model=RequestResponse)
async def create_request(req: RequestCreate, request: Request):
    start_time = time.time()
    
    with tracer.start_as_current_span("create_request") as span:
        request_id = str(uuid.uuid4())
        span.set_attribute("request.id", request_id)
        span.set_attribute("application", APPLICATION_NAME)
        
        inject_latency()
        
        if should_fail():
            request_errors.add(1, {"error_type": "processing_failed"})
            raise HTTPException(status_code=500, detail="Request processing failed")
        
        new_request = RequestResponse(
            id=request_id,
            action=req.action,
            data=req.data or f"data-{random.randint(1000, 9999)}",
            status="processed",
            created_at=time.time()
        )
        
        # Save to DynamoDB
        db_start = time.time()
        try:
            dynamodb.put_item(
                TableName=TABLE_NAME,
                Item={
                    'id': {'S': new_request.id},
                    'action': {'S': new_request.action},
                    'data': {'S': new_request.data},
                    'status': {'S': new_request.status},
                    'created_at': {'N': str(new_request.created_at)}
                }
            )
            dynamodb_ops.add(1, {"operation": "put_item", "status": "success"})
            dynamodb_latency.record(time.time() - db_start, {"operation": "put_item"})
        except Exception as e:
            dynamodb_ops.add(1, {"operation": "put_item", "status": "error"})
            logger.error(f"DynamoDB error: {e}")
        
        request_counter.add(1, {"status": "success"})
        processing_time.record(time.time() - start_time, {"operation": "create"})
        
        return new_request

@app.get("/api/requests")
async def list_requests():
    with tracer.start_as_current_span("list_requests"):
        inject_latency()
        if should_fail():
            request_errors.add(1, {"error_type": "list_failed"})
            raise HTTPException(status_code=500, detail="Failed to list requests")
        
        try:
            response = dynamodb.scan(TableName=TABLE_NAME, Limit=50)
            return [{"id": item['id']['S'], "action": item['action']['S']} for item in response.get('Items', [])]
        except:
            return []

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8004)
