/**
 * Notification Service - Demo application for observability platform
 * Emits logs, metrics, and traces via OpenTelemetry
 * Uses AWS SQS (LocalStack) for notification queue
 */

'use strict';

// OpenTelemetry setup must be first
const { NodeSDK } = require('@opentelemetry/sdk-node');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-grpc');
const { OTLPMetricExporter } = require('@opentelemetry/exporter-metrics-otlp-grpc');
const { Resource } = require('@opentelemetry/resources');
const { SemanticResourceAttributes } = require('@opentelemetry/semantic-conventions');
const { PeriodicExportingMetricReader } = require('@opentelemetry/sdk-metrics');
const { trace, metrics } = require('@opentelemetry/api');

// Configuration
const SERVICE_NAME = 'notification-service';
const SERVICE_VERSION = '1.0.0';
const OTEL_ENDPOINT = process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://otel-collector:4317';
const ENVIRONMENT = process.env.DEPLOYMENT_ENVIRONMENT || 'demo';
const PORT = process.env.PORT || 8003;
const AWS_ENDPOINT = process.env.AWS_ENDPOINT_URL || 'http://localstack:4566';
const AWS_REGION = process.env.AWS_REGION || 'us-east-1';

// Latency and error injection settings
const MIN_LATENCY_MS = parseInt(process.env.MIN_LATENCY_MS || '20');
const MAX_LATENCY_MS = parseInt(process.env.MAX_LATENCY_MS || '200');
const ERROR_RATE = parseFloat(process.env.ERROR_RATE || '0.03'); // 3% error rate

// SQS queue name
const NOTIFICATION_QUEUE = 'notifications';

// Initialize OpenTelemetry SDK
const sdk = new NodeSDK({
    resource: new Resource({
        [SemanticResourceAttributes.SERVICE_NAME]: SERVICE_NAME,
        [SemanticResourceAttributes.SERVICE_VERSION]: SERVICE_VERSION,
        [SemanticResourceAttributes.DEPLOYMENT_ENVIRONMENT]: ENVIRONMENT,
        'application': 'observability-app',
    }),
    traceExporter: new OTLPTraceExporter({
        url: OTEL_ENDPOINT,
    }),
    metricReader: new PeriodicExportingMetricReader({
        exporter: new OTLPMetricExporter({
            url: OTEL_ENDPOINT,
        }),
        exportIntervalMillis: 5000,
    }),
    instrumentations: [getNodeAutoInstrumentations()],
});

sdk.start();

// Setup logging
const pino = require('pino');
const logger = pino({
    name: SERVICE_NAME,
    level: 'info',
    formatters: {
        level: (label) => ({ level: label }),
    },
});

// After SDK start, get tracer and meter
const tracer = trace.getTracer(SERVICE_NAME, SERVICE_VERSION);
const meter = metrics.getMeter(SERVICE_NAME, SERVICE_VERSION);

// Custom metrics
const notificationCounter = meter.createCounter('notifications_sent_total', {
    description: 'Total number of notifications sent',
    unit: '1',
});

const notificationErrors = meter.createCounter('notification_errors_total', {
    description: 'Total number of notification errors',
    unit: '1',
});

const processingTime = meter.createHistogram('notification_processing_duration_seconds', {
    description: 'Time taken to process a notification',
    unit: 's',
});

// SQS metrics
const sqsOps = meter.createCounter('sqs_operations_total', {
    description: 'Total SQS operations',
    unit: '1',
});

const sqsLatency = meter.createHistogram('sqs_operation_duration_seconds', {
    description: 'SQS operation duration',
    unit: 's',
});

const sqsMessages = meter.createCounter('sqs_messages_total', {
    description: 'Total SQS messages sent/received',
    unit: '1',
});

// AWS SQS Client
const { SQSClient, CreateQueueCommand, SendMessageCommand, GetQueueUrlCommand } = require('@aws-sdk/client-sqs');

const sqsClient = new SQSClient({
    region: AWS_REGION,
    endpoint: AWS_ENDPOINT,
    credentials: {
        accessKeyId: 'test',
        secretAccessKey: 'test',
    },
});

let queueUrl = null;

async function ensureQueueExists() {
    try {
        const getUrlCommand = new GetQueueUrlCommand({ QueueName: NOTIFICATION_QUEUE });
        const response = await sqsClient.send(getUrlCommand);
        queueUrl = response.QueueUrl;
        logger.info({ msg: 'SQS queue exists', queueUrl });
    } catch (error) {
        if (error.name === 'QueueDoesNotExist' || error.name === 'AWS.SimpleQueueService.NonExistentQueue') {
            try {
                logger.info({ msg: 'Creating SQS queue', queueName: NOTIFICATION_QUEUE });
                const createCommand = new CreateQueueCommand({ QueueName: NOTIFICATION_QUEUE });
                const response = await sqsClient.send(createCommand);
                queueUrl = response.QueueUrl;
                logger.info({ msg: 'SQS queue created', queueUrl });
            } catch (createError) {
                logger.warn({ msg: 'Could not create queue', error: createError.message });
            }
        } else {
            logger.warn({ msg: 'Could not check queue', error: error.message });
        }
    }
}

// Express app
const express = require('express');
const app = express();
app.use(express.json());

// Helper functions
function injectLatency() {
    const latencyMs = Math.floor(Math.random() * (MAX_LATENCY_MS - MIN_LATENCY_MS + 1)) + MIN_LATENCY_MS;
    return new Promise((resolve) => setTimeout(() => resolve(latencyMs), latencyMs));
}

function shouldFail() {
    return Math.random() < ERROR_RATE;
}

function generateNotificationId() {
    return 'notif-' + Math.random().toString(36).substring(2, 15);
}

async function sendToSQS(notification) {
    if (!queueUrl) {
        logger.warn('SQS queue URL not available');
        return false;
    }

    const startTime = Date.now();
    try {
        const command = new SendMessageCommand({
            QueueUrl: queueUrl,
            MessageBody: JSON.stringify(notification),
            MessageAttributes: {
                'NotificationType': {
                    DataType: 'String',
                    StringValue: notification.type || 'generic',
                },
                'Recipient': {
                    DataType: 'String',
                    StringValue: notification.recipient || 'unknown',
                },
            },
        });

        await sqsClient.send(command);

        const duration = (Date.now() - startTime) / 1000;
        sqsOps.add(1, { operation: 'send_message', status: 'success' });
        sqsMessages.add(1, { operation: 'sent' });
        sqsLatency.record(duration, { operation: 'send_message' });

        logger.info({
            msg: 'Message sent to SQS',
            notificationId: notification.id,
            queueUrl,
            durationMs: duration * 1000,
        });

        return true;
    } catch (error) {
        sqsOps.add(1, { operation: 'send_message', status: 'error' });
        logger.error({
            msg: 'Failed to send message to SQS',
            error: error.message,
            notificationId: notification.id,
        });
        return false;
    }
}

// In-memory storage
const notificationsDb = {};

// Routes
app.get('/health', (req, res) => {
    res.json({ status: 'healthy', service: SERVICE_NAME, storage: 'sqs' });
});

app.get('/ready', (req, res) => {
    res.json({ status: 'ready', service: SERVICE_NAME });
});

app.post('/notify', async (req, res) => {
    const startTime = Date.now();
    const span = tracer.startSpan('send_notification');

    try {
        const { type, recipient, message } = req.body;
        const notificationId = generateNotificationId();

        span.setAttribute('notification.id', notificationId);
        span.setAttribute('notification.type', type || 'generic');
        span.setAttribute('notification.recipient', recipient || 'unknown');
        span.setAttribute('aws.service', 'sqs');
        span.setAttribute('aws.region', AWS_REGION);

        logger.info({
            msg: 'Processing notification',
            notificationId,
            type,
            recipient,
            traceId: span.spanContext().traceId,
            storage: 'sqs',
        });

        // Inject latency
        const latencyMs = await injectLatency();
        span.setAttribute('injected_latency_ms', latencyMs);

        // Simulate random failures
        if (shouldFail()) {
            notificationErrors.add(1, { error_type: 'send_failed', notification_type: type || 'generic' });
            logger.error({
                msg: 'Notification sending failed',
                notificationId,
                error: 'simulated_failure',
            });
            span.setStatus({ code: 2, message: 'Notification sending failed' });
            span.end();
            return res.status(500).json({ error: 'Failed to send notification' });
        }

        // Create notification record
        const notification = {
            id: notificationId,
            type: type || 'generic',
            recipient: recipient || 'unknown',
            message: message || '',
            status: 'sent',
            createdAt: Date.now(),
        };

        // Send to SQS
        const sqsSpan = tracer.startSpan('sqs_send_message');
        sqsSpan.setAttribute('aws.service', 'sqs');
        sqsSpan.setAttribute('aws.queue', NOTIFICATION_QUEUE);
        const sqsSent = await sendToSQS(notification);
        notification.sqsSent = sqsSent;
        sqsSpan.end();

        notificationsDb[notificationId] = notification;

        // Record metrics
        const duration = (Date.now() - startTime) / 1000;
        notificationCounter.add(1, { status: 'success', notification_type: type || 'generic' });
        processingTime.record(duration, { operation: 'send' });

        logger.info({
            msg: 'Notification sent successfully',
            notificationId,
            durationMs: duration * 1000,
            sqsSent,
            storage: 'sqs',
        });

        span.setStatus({ code: 1 });
        span.end();

        res.json(notification);
    } catch (error) {
        notificationErrors.add(1, { error_type: 'unexpected_error' });
        logger.error({
            msg: 'Unexpected error processing notification',
            error: error.message,
        });
        span.setStatus({ code: 2, message: error.message });
        span.end();
        res.status(500).json({ error: 'Internal server error' });
    }
});

app.get('/notifications/:id', async (req, res) => {
    const span = tracer.startSpan('get_notification');

    try {
        const { id } = req.params;
        span.setAttribute('notification.id', id);

        await injectLatency();

        if (shouldFail()) {
            notificationErrors.add(1, { error_type: 'get_failed' });
            span.end();
            return res.status(500).json({ error: 'Failed to retrieve notification' });
        }

        const notification = notificationsDb[id];
        if (!notification) {
            span.end();
            return res.status(404).json({ error: 'Notification not found' });
        }

        span.end();
        res.json(notification);
    } catch (error) {
        span.end();
        res.status(500).json({ error: 'Internal server error' });
    }
});

app.get('/notifications', async (req, res) => {
    const span = tracer.startSpan('list_notifications');

    try {
        await injectLatency();

        if (shouldFail()) {
            notificationErrors.add(1, { error_type: 'list_failed' });
            span.end();
            return res.status(500).json({ error: 'Failed to list notifications' });
        }

        span.end();
        res.json(Object.values(notificationsDb));
    } catch (error) {
        span.end();
        res.status(500).json({ error: 'Internal server error' });
    }
});

// Start server
async function start() {
    await ensureQueueExists();

    app.listen(PORT, () => {
        logger.info({
            msg: 'Notification service started',
            service: SERVICE_NAME,
            version: SERVICE_VERSION,
            port: PORT,
            sqsEndpoint: AWS_ENDPOINT,
            sqsQueue: NOTIFICATION_QUEUE,
        });
    });
}

start();

// Graceful shutdown
process.on('SIGTERM', async () => {
    logger.info('Shutting down notification-service');
    await sdk.shutdown();
    process.exit(0);
});
