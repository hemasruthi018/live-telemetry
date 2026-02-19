/**
 * ScaleApp Cache Service - Caching layer with SQS integration
 */

'use strict';

const { NodeSDK } = require('@opentelemetry/sdk-node');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-grpc');
const { OTLPMetricExporter } = require('@opentelemetry/exporter-metrics-otlp-grpc');
const { Resource } = require('@opentelemetry/resources');
const { SemanticResourceAttributes } = require('@opentelemetry/semantic-conventions');
const { PeriodicExportingMetricReader, ExplicitBucketHistogramAggregation, View } = require('@opentelemetry/sdk-metrics');
const { trace, metrics } = require('@opentelemetry/api');

const SERVICE_NAME = 'scaleapp-cache-service';
const APPLICATION_NAME = 'scaleapp';
const SERVICE_VERSION = '1.0.0';
const OTEL_ENDPOINT = process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://scaleapp-otel-collector:4317';
const ENVIRONMENT = process.env.DEPLOYMENT_ENVIRONMENT || 'aws-production';
const PORT = process.env.PORT || 8006;
const AWS_ENDPOINT = process.env.AWS_ENDPOINT_URL || 'http://localstack:4566';
const AWS_REGION = process.env.AWS_REGION || 'us-east-1';

const MIN_LATENCY_MS = parseInt(process.env.MIN_LATENCY_MS || '10');
const MAX_LATENCY_MS = parseInt(process.env.MAX_LATENCY_MS || '150');
const ERROR_RATE = parseFloat(process.env.ERROR_RATE || '0.02');

const QUEUE_NAME = 'scaleapp-cache-queue';

// Same histogram buckets as Observability App (in milliseconds for HTTP duration)
const HTTP_DURATION_BUCKETS = [0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0, 10000.0];

const sdk = new NodeSDK({
    resource: new Resource({
        [SemanticResourceAttributes.SERVICE_NAME]: SERVICE_NAME,
        [SemanticResourceAttributes.SERVICE_VERSION]: SERVICE_VERSION,
        [SemanticResourceAttributes.DEPLOYMENT_ENVIRONMENT]: ENVIRONMENT,
        'application': APPLICATION_NAME,
    }),
    traceExporter: new OTLPTraceExporter({ url: OTEL_ENDPOINT }),
    metricReader: new PeriodicExportingMetricReader({
        exporter: new OTLPMetricExporter({ url: OTEL_ENDPOINT }),
        exportIntervalMillis: 5000,
    }),
    instrumentations: [getNodeAutoInstrumentations()],
    views: [
        new View({
            instrumentName: 'http.server.duration',
            aggregation: new ExplicitBucketHistogramAggregation(HTTP_DURATION_BUCKETS),
        }),
    ],
});

sdk.start();

const pino = require('pino');
const logger = pino({ name: SERVICE_NAME, level: 'info' });

const tracer = trace.getTracer(SERVICE_NAME, SERVICE_VERSION);
const meter = metrics.getMeter(SERVICE_NAME, SERVICE_VERSION);

// Metrics
const cacheCounter = meter.createCounter('cache_operations_total', { description: 'Total cache operations', unit: '1' });
const cacheErrors = meter.createCounter('cache_errors_total', { description: 'Total cache errors', unit: '1' });
const cacheLatency = meter.createHistogram('cache_operation_duration_seconds', { description: 'Cache operation latency', unit: 's' });
const sqsOps = meter.createCounter('sqs_operations_total', { description: 'SQS operations', unit: '1' });
const sqsLatency = meter.createHistogram('sqs_operation_duration_seconds', { description: 'SQS latency', unit: 's' });

const { SQSClient, CreateQueueCommand, SendMessageCommand, GetQueueUrlCommand } = require('@aws-sdk/client-sqs');

const sqsClient = new SQSClient({
    region: AWS_REGION,
    endpoint: AWS_ENDPOINT,
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});

let queueUrl = null;
const cache = new Map();

async function ensureQueueExists() {
    try {
        const response = await sqsClient.send(new GetQueueUrlCommand({ QueueName: QUEUE_NAME }));
        queueUrl = response.QueueUrl;
    } catch {
        try {
            const response = await sqsClient.send(new CreateQueueCommand({ QueueName: QUEUE_NAME }));
            queueUrl = response.QueueUrl;
        } catch (e) {
            logger.warn({ msg: 'Queue creation failed', error: e.message });
        }
    }
}

const express = require('express');
const app = express();
app.use(express.json());

function injectLatency() {
    const latencyMs = Math.floor(Math.random() * (MAX_LATENCY_MS - MIN_LATENCY_MS + 1)) + MIN_LATENCY_MS;
    return new Promise(resolve => setTimeout(() => resolve(latencyMs), latencyMs));
}

function shouldFail() {
    return Math.random() < ERROR_RATE;
}

app.get('/health', (req, res) => {
    res.json({ status: 'healthy', service: SERVICE_NAME, application: APPLICATION_NAME });
});

app.get('/ready', (req, res) => {
    res.json({ status: 'ready', service: SERVICE_NAME });
});

app.post('/cache', async (req, res) => {
    const startTime = Date.now();
    const span = tracer.startSpan('cache_set');

    try {
        const { key, value } = req.body;
        const cacheKey = key || `key-${Math.random().toString(36).substring(7)}`;

        span.setAttribute('cache.key', cacheKey);
        span.setAttribute('application', APPLICATION_NAME);

        await injectLatency();

        if (shouldFail()) {
            cacheErrors.add(1, { error_type: 'set_failed' });
            span.end();
            return res.status(500).json({ error: 'Cache set failed' });
        }

        cache.set(cacheKey, { value: value || 'cached-data', timestamp: Date.now() });

        // Send invalidation message to SQS
        if (queueUrl) {
            const sqsStart = Date.now();
            try {
                await sqsClient.send(new SendMessageCommand({
                    QueueUrl: queueUrl,
                    MessageBody: JSON.stringify({ action: 'cache_set', key: cacheKey }),
                }));
                sqsOps.add(1, { operation: 'send_message', status: 'success' });
                sqsLatency.record((Date.now() - sqsStart) / 1000, { operation: 'send_message' });
            } catch {
                sqsOps.add(1, { operation: 'send_message', status: 'error' });
            }
        }

        cacheCounter.add(1, { operation: 'set', status: 'success' });
        cacheLatency.record((Date.now() - startTime) / 1000, { operation: 'set' });
        span.end();

        res.json({ key: cacheKey, status: 'cached' });
    } catch (error) {
        cacheErrors.add(1, { error_type: 'unexpected' });
        span.end();
        res.status(500).json({ error: 'Internal error' });
    }
});

app.get('/cache/:key', async (req, res) => {
    const startTime = Date.now();
    const span = tracer.startSpan('cache_get');

    try {
        const { key } = req.params;
        span.setAttribute('cache.key', key);

        await injectLatency();

        if (shouldFail()) {
            cacheErrors.add(1, { error_type: 'get_failed' });
            span.end();
            return res.status(500).json({ error: 'Cache get failed' });
        }

        const entry = cache.get(key);
        if (!entry) {
            cacheCounter.add(1, { operation: 'get', status: 'miss' });
            span.end();
            return res.status(404).json({ error: 'Key not found' });
        }

        cacheCounter.add(1, { operation: 'get', status: 'hit' });
        cacheLatency.record((Date.now() - startTime) / 1000, { operation: 'get' });
        span.end();

        res.json({ key, ...entry });
    } catch (error) {
        span.end();
        res.status(500).json({ error: 'Internal error' });
    }
});

app.get('/cache', async (req, res) => {
    await injectLatency();
    if (shouldFail()) {
        return res.status(500).json({ error: 'List failed' });
    }
    res.json({ keys: Array.from(cache.keys()), size: cache.size });
});

async function start() {
    await ensureQueueExists();
    app.listen(PORT, () => {
        logger.info({ msg: 'Cache service started', service: SERVICE_NAME, application: APPLICATION_NAME, port: PORT });
    });
}

start();

process.on('SIGTERM', async () => {
    await sdk.shutdown();
    process.exit(0);
});
