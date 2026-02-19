/**
 * k6 Load Testing Script for Observability Platform
 * Generates realistic traffic patterns including normal load, spikes, and degradation
 * 
 * Run with: docker run --rm -i --network=observability-platform_observability grafana/k6 run - < k6-script.js
 * Or install k6 locally: k6 run k6-script.js
 */

import http from 'k6/http';
import { check, sleep, group } from 'k6';
import { Rate, Counter, Trend } from 'k6/metrics';

// Custom metrics
const errorRate = new Rate('errors');
const orderSuccessCounter = new Counter('orders_success');
const paymentSuccessCounter = new Counter('payments_success');
const notificationSuccessCounter = new Counter('notifications_success');
const orderLatency = new Trend('order_latency', true);
const paymentLatency = new Trend('payment_latency', true);

// Configuration
const BASE_URL_ORDER = __ENV.ORDER_SERVICE_URL || 'http://localhost:8001';
const BASE_URL_PAYMENT = __ENV.PAYMENT_SERVICE_URL || 'http://localhost:8002';
const BASE_URL_NOTIFICATION = __ENV.NOTIFICATION_SERVICE_URL || 'http://localhost:8003';

// Scenarios - different traffic patterns
export const options = {
  scenarios: {
    // Normal baseline traffic
    normal_traffic: {
      executor: 'constant-arrival-rate',
      rate: 5,
      timeUnit: '1s',
      duration: '24h',
      preAllocatedVUs: 20,
      maxVUs: 50,
      exec: 'normalTraffic',
    },

    // Traffic spike simulation
    traffic_spike: {
      executor: 'ramping-arrival-rate',
      startRate: 5,
      timeUnit: '1s',
      stages: [
        { duration: '30s', target: 5 },   // Stay at baseline
        { duration: '30s', target: 50 },  // Spike up
        { duration: '1m', target: 50 },   // Stay high
        { duration: '30s', target: 5 },   // Return to normal
        { duration: '1m', target: 5 },    // Stay normal
      ],
      preAllocatedVUs: 50,
      maxVUs: 100,
      startTime: '5m',
      exec: 'spikeTraffic',
    },

    // Gradual ramp for stress testing
    stress_test: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: '1m', target: 10 },
        { duration: '2m', target: 30 },
        { duration: '1m', target: 50 },
        { duration: '2m', target: 30 },
        { duration: '1m', target: 10 },
      ],
      startTime: '10m',
      exec: 'stressTest',
    },
  },

  thresholds: {
    http_req_duration: ['p(95)<1000'], // 95% of requests should be under 1s
    errors: ['rate<0.2'],              // Error rate should be under 20%
    order_latency: ['p(95)<800'],      // Order service P95 under 800ms
    payment_latency: ['p(95)<1000'],   // Payment service P95 under 1s
  },
};

// Helper function to generate random data
function randomItem() {
  const items = ['laptop', 'phone', 'tablet', 'headphones', 'keyboard', 'mouse', 'monitor', 'webcam'];
  return items[Math.floor(Math.random() * items.length)];
}

function randomAmount() {
  return Math.floor(Math.random() * 500) + 10; // $10 - $510
}

function randomQuantity() {
  return Math.floor(Math.random() * 5) + 1; // 1-5
}

// Create an order
function createOrder() {
  const payload = JSON.stringify({
    item: randomItem(),
    quantity: randomQuantity(),
    customer_id: `customer-${Math.floor(Math.random() * 1000)}`,
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'CreateOrder' },
  };

  const startTime = Date.now();
  const response = http.post(`${BASE_URL_ORDER}/orders`, payload, params);
  const duration = Date.now() - startTime;

  orderLatency.add(duration);

  const success = check(response, {
    'order created': (r) => r.status === 200,
  });

  errorRate.add(!success);

  if (success) {
    orderSuccessCounter.add(1);
    return JSON.parse(response.body);
  }

  return null;
}

// Process a payment
function processPayment(orderId) {
  const payload = JSON.stringify({
    order_id: orderId || `order-${Math.random().toString(36).substring(7)}`,
    amount: randomAmount(),
    currency: 'USD',
    customer_id: `customer-${Math.floor(Math.random() * 1000)}`,
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'ProcessPayment' },
  };

  const startTime = Date.now();
  const response = http.post(`${BASE_URL_PAYMENT}/payments`, payload, params);
  const duration = Date.now() - startTime;

  paymentLatency.add(duration);

  const success = check(response, {
    'payment processed': (r) => r.status === 200,
  });

  errorRate.add(!success);

  if (success) {
    paymentSuccessCounter.add(1);
    return JSON.parse(response.body);
  }

  return null;
}

// Send a notification
function sendNotification() {
  const payload = JSON.stringify({
    type: 'test_notification',
    recipient: `user-${Math.floor(Math.random() * 1000)}`,
    message: `Test notification at ${new Date().toISOString()}`,
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'SendNotification' },
  };

  const response = http.post(`${BASE_URL_NOTIFICATION}/notify`, payload, params);

  const success = check(response, {
    'notification sent': (r) => r.status === 200,
  });

  errorRate.add(!success);

  if (success) {
    notificationSuccessCounter.add(1);
  }
}

// Health checks
function healthChecks() {
  const responses = http.batch([
    ['GET', `${BASE_URL_ORDER}/health`, null, { tags: { name: 'HealthCheck' } }],
    ['GET', `${BASE_URL_PAYMENT}/health`, null, { tags: { name: 'HealthCheck' } }],
    ['GET', `${BASE_URL_NOTIFICATION}/health`, null, { tags: { name: 'HealthCheck' } }],
  ]);

  check(responses[0], { 'order-service healthy': (r) => r.status === 200 });
  check(responses[1], { 'payment-service healthy': (r) => r.status === 200 });
  check(responses[2], { 'notification-service healthy': (r) => r.status === 200 });
}

// Normal traffic scenario
export function normalTraffic() {
  group('Normal E2E Flow', function () {
    // Create order
    const order = createOrder();
    sleep(0.5);

    // Process payment for order
    if (order) {
      processPayment(order.id);
    }
    sleep(0.5);

    // Random notification
    if (Math.random() < 0.3) {
      sendNotification();
    }
  });

  sleep(Math.random() * 2 + 0.5); // 0.5-2.5s between iterations
}

// Spike traffic scenario (higher frequency)
export function spikeTraffic() {
  group('Spike Load', function () {
    // Rapid fire requests
    createOrder();
    processPayment();

    if (Math.random() < 0.5) {
      sendNotification();
    }
  });

  sleep(Math.random() * 0.5 + 0.1); // 0.1-0.6s between iterations
}

// Stress test scenario
export function stressTest() {
  group('Stress Test', function () {
    // Health checks first
    healthChecks();

    // Mixed operations
    const order = createOrder();
    if (order && Math.random() < 0.8) {
      processPayment(order.id);
    }

    sendNotification();
  });

  sleep(Math.random() + 0.5); // 0.5-1.5s between iterations
}

// Setup function - runs once before the test
export function setup() {
  console.log('Starting load test against:');
  console.log(`  Order Service: ${BASE_URL_ORDER}`);
  console.log(`  Payment Service: ${BASE_URL_PAYMENT}`);
  console.log(`  Notification Service: ${BASE_URL_NOTIFICATION}`);

  // Verify services are up
  healthChecks();

  return { startTime: Date.now() };
}

// Teardown function - runs once after the test
export function teardown(data) {
  const duration = (Date.now() - data.startTime) / 1000;
  console.log(`Load test completed in ${duration.toFixed(2)} seconds`);
}
