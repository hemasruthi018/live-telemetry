"""
ScaleApp Worker Service - Background job processor
Uses S3 for file storage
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
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.metrics.view import View, ExplicitBucketHistogramAggregation
from opentelemetry.sdk.resources import Resource
from opentelemetry.semconv.resource import ResourceAttributes
from pythonjsonlogger import jsonlogger
import boto3
import os

# Configuration
SERVICE_NAME = "scaleapp-worker-service"
APPLICATION_NAME = "scaleapp"
SERVICE_VERSION = "1.0.0"
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://scaleapp-otel-collector:4317")
ENVIRONMENT = os.getenv("DEPLOYMENT_ENVIRONMENT", "aws-production")
AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

MIN_LATENCY_MS = int(os.getenv("MIN_LATENCY_MS", "50"))
MAX_LATENCY_MS = int(os.getenv("MAX_LATENCY_MS", "600"))
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.03"))

BUCKET_NAME = "scaleapp-jobs"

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
job_counter = meter.create_counter("jobs_processed_total", description="Total jobs processed", unit="1")
job_errors = meter.create_counter("job_errors_total", description="Total job errors", unit="1")
processing_time = meter.create_histogram("job_processing_duration_seconds", description="Job processing time", unit="s")
s3_ops = meter.create_counter("s3_operations_total", description="S3 operations", unit="1")
s3_latency = meter.create_histogram("s3_operation_duration_seconds", description="S3 latency", unit="s")
s3_bytes = meter.create_counter("s3_bytes_total", description="S3 bytes transferred", unit="bytes")

# S3 client
def get_s3_client():
    return boto3.client('s3', endpoint_url=AWS_ENDPOINT, aws_access_key_id='test',
                       aws_secret_access_key='test', region_name=AWS_REGION)

s3 = get_s3_client()

def ensure_bucket_exists():
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except:
        try:
            s3.create_bucket(Bucket=BUCKET_NAME)
        except Exception as e:
            logger.warning(f"Bucket creation failed: {e}")

class JobCreate(BaseModel):
    job_type: str
    payload: Optional[str] = None

class JobResponse(BaseModel):
    id: str
    job_type: str
    payload: str
    status: str
    result_url: Optional[str] = None
    created_at: float

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting scaleapp-worker-service", extra={"application": APPLICATION_NAME})
    ensure_bucket_exists()
    yield
    logger.info("Shutting down scaleapp-worker-service")

app = FastAPI(title="ScaleApp Worker Service", version=SERVICE_VERSION, lifespan=lifespan)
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

@app.post("/jobs", response_model=JobResponse)
async def process_job(job: JobCreate, request: Request):
    start_time = time.time()
    
    with tracer.start_as_current_span("process_job") as span:
        job_id = str(uuid.uuid4())
        span.set_attribute("job.id", job_id)
        span.set_attribute("application", APPLICATION_NAME)
        
        inject_latency()
        
        if should_fail():
            job_errors.add(1, {"error_type": "processing_failed"})
            raise HTTPException(status_code=500, detail="Job processing failed")
        
        result = {
            "id": job_id,
            "job_type": job.job_type,
            "payload": job.payload or f"payload-{random.randint(1000, 9999)}",
            "status": "completed",
            "result": f"Processed at {time.time()}"
        }
        
        # Save result to S3
        s3_start = time.time()
        result_url = None
        try:
            key = f"results/{job_id}.json"
            body = json.dumps(result).encode('utf-8')
            s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=body, ContentType='application/json')
            s3_ops.add(1, {"operation": "put_object", "status": "success"})
            s3_bytes.add(len(body), {"operation": "put_object"})
            s3_latency.record(time.time() - s3_start, {"operation": "put_object"})
            result_url = f"s3://{BUCKET_NAME}/{key}"
        except Exception as e:
            s3_ops.add(1, {"operation": "put_object", "status": "error"})
            logger.error(f"S3 error: {e}")
        
        job_counter.add(1, {"status": "success", "job_type": job.job_type})
        processing_time.record(time.time() - start_time, {"operation": "process"})
        
        return JobResponse(
            id=job_id,
            job_type=job.job_type,
            payload=result["payload"],
            status="completed",
            result_url=result_url,
            created_at=time.time()
        )

@app.get("/jobs")
async def list_jobs():
    with tracer.start_as_current_span("list_jobs"):
        inject_latency()
        if should_fail():
            job_errors.add(1, {"error_type": "list_failed"})
            raise HTTPException(status_code=500, detail="Failed to list jobs")
        
        try:
            response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix="results/", MaxKeys=50)
            return [{"key": obj['Key']} for obj in response.get('Contents', [])]
        except:
            return []

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)
