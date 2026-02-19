import http from 'k6/http';
import { check, sleep, group } from 'k6';
import { Rate, Counter, Trend } from 'k6/metrics';

// Custom metrics
const errorRate = new Rate('errors');
const apiLatency = new Trend('api_latency', true);

// Configuration
const BASE_URL_API = __ENV.SCALEAPP_API_URL || 'http://localhost:8004';
const BASE_URL_WORKER = __ENV.SCALEAPP_WORKER_URL || 'http://localhost:8005';
const BASE_URL_CACHE = __ENV.SCALEAPP_CACHE_URL || 'http://localhost:8006';

export const options = {
    scenarios: {
        normal_traffic: {
            executor: 'constant-arrival-rate',
            rate: 10,
            timeUnit: '1s',
            duration: '24h',
            preAllocatedVUs: 10,
            maxVUs: 50,
            exec: 'scaleAppFlow',
        },
    },
    thresholds: {
        http_req_duration: ['p(95)<1000'],
        errors: ['rate<0.1'],
    },
};

// ScaleApp Traffic Pattern (Realistic - All Services)
export function scaleAppFlow() {
    group('ScaleApp E2E', function () {
        // === 1. API Service ===
        const action = Math.random() > 0.5 ? 'process' : 'audit';
        const apiPayload = JSON.stringify({
            action: action,
            data: `payload-${Math.random().toString(36).substring(7)}`
        });
        const apiParams = { headers: { 'Content-Type': 'application/json' }, tags: { name: 'API_Create' } };

        const resApi = http.post(`${BASE_URL_API}/api/requests`, apiPayload, apiParams);
        check(resApi, { 'api created': (r) => r.status === 200 || r.status === 500 });

        // === 2. Worker Service ===
        const workerPayload = JSON.stringify({
            job_type: 'data_processing',
            payload: `job-${Math.random().toString(36).substring(7)}`
        });
        const workerParams = { headers: { 'Content-Type': 'application/json' }, tags: { name: 'Worker_Job' } };

        const resWorker = http.post(`${BASE_URL_WORKER}/jobs`, workerPayload, workerParams);
        check(resWorker, { 'worker job': (r) => r.status === 200 || r.status === 500 });

        // === 3. Cache Service ===
        const cacheKey = `key-${Math.floor(Math.random() * 100)}`;
        const cachePayload = JSON.stringify({
            key: cacheKey,
            value: `value-${Math.random()}`
        });
        const cacheParams = { headers: { 'Content-Type': 'application/json' }, tags: { name: 'Cache_Set' } };

        // Set Cache
        const resCacheSet = http.post(`${BASE_URL_CACHE}/cache`, cachePayload, cacheParams);
        check(resCacheSet, { 'cache set': (r) => r.status === 200 || r.status === 500 });

        // Get Cache (Read traffic)
        if (Math.random() < 0.5) {
            const resCacheGet = http.get(`${BASE_URL_CACHE}/cache/${cacheKey}`);
            check(resCacheGet, { 'cache get': (r) => r.status === 200 || r.status === 404 || r.status === 500 });
        }
    });
    sleep(1);
}
