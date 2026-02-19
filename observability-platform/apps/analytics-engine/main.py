import asyncio
import os
import logging
import httpx
import asyncpg
import math
from datetime import datetime, timedelta
from fastapi import FastAPI
from contextlib import asynccontextmanager
from jira_client import create_jira_incident

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("analytics-engine")

# Configuration
DB_URL = os.getenv("DATABASE_URL", "postgresql://admin:password@analytics-db:5432/analytics")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
ALERTMANAGER_URL = os.getenv("ALERTMANAGER_URL", "http://alertmanager:9093")

# Learning Window Configuration
SYSTEM_START_TIME = datetime.now()
BASELINE_WINDOW = timedelta(hours=1)
LEARNING_WINDOW = timedelta(hours=3)

# Services to monitor
SERVICES = [
    "order-service", "payment-service", "notification-service",
    "scaleapp-api-service", "scaleapp-worker-service", "scaleapp-cache-service"
]

# Service-Specific Thresholds (Critical, Warning) - Preserved for backward compatibility
THRESHOLDS = {
    "default": {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
    "order-service":        {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
    "payment-service":      {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
    "notification-service": {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
    "scaleapp-api-service":    {"latency": (500.0, 200.0),   "error": (3.0, 1.0)},
    "scaleapp-cache-service":  {"latency": (100.0, 20.0),    "error": (3.0, 1.0)}, 
    "scaleapp-worker-service": {"latency": (2000.0, 1000.0), "error": (3.0, 1.0)},
}

async def get_db_connection():
    return await asyncpg.connect(DB_URL)

async def fetch_prometheus_metric(client, query):
    try:
        resp = await client.get(f"{PROMETHEUS_URL}/api/v1/query", params={"query": query})
        data = resp.json()
        if data["status"] == "success" and data["data"]["result"]:
            results = {}
            for r in data["data"]["result"]:
                svc = r["metric"].get("service_name")
                if svc:
                    results[svc] = float(r["value"][1])
            return results
        return {}
    except Exception as e:
        logger.error(f"Prometheus query failed: {query} Error: {e}")
        return {}

# ============================================================
# PHASE 1 & 3: EVENT TRACKING & STATISTICS MANAGEMENT
# ============================================================

class StatisticsManager:
    def __init__(self):
        self.cursor_conn = None
        self.stats_cache = {} # (service, scenario) -> dict
        self.frozen_status = False

    async def initialize(self):
        """Load existing stats from DB and check data age"""
        conn = await get_db_connection()
        try:
            # 1. Load Stats Cache
            rows = await conn.fetch("SELECT * FROM event_statistics")
            for r in rows:
                key = (r['service_name'], r['scenario'])
                self.stats_cache[key] = dict(r)
            
            # 2. Check Data Age for Persistence
            # If we have > LEARNING_WINDOW of data, we should be frozen regardless of restart
            row = await conn.fetchrow('''
                SELECT MIN(start_time) as first_event, MAX(end_time) as last_event 
                FROM historical_events
            ''')
            
            if row and row['first_event'] and row['last_event']:
                data_duration = row['last_event'] - row['first_event']
                if data_duration > LEARNING_WINDOW:
                    self.frozen_status = True
                    logger.info(f"System loaded with {data_duration} of historical data. FORCE FREEZING model.")
                else:
                    logger.info(f"System loaded with {data_duration} of historical data. Resuming learning.")
            
            # 3. Fallback to existing fused status if DB says so
            if rows and rows[0]['frozen']:
                self.frozen_status = True
                logger.info("System loaded in FROZEN state (flag set in stats). Using static model.")
                
        finally:
            await conn.close()

    def is_learning_active(self):
        # If explicitly frozen (due to DB age check), stop learning
        if self.frozen_status:
            return False

        now = datetime.now()
        age = now - SYSTEM_START_TIME
        
        # 0-1h: Baseline (Active learning, no prediction)
        # 1-4h: Active Learning (Active learning + prediction)
        # >4h: Frozen (No learning, static prediction)
        
        if age > LEARNING_WINDOW:
            if not self.frozen_status:
                logger.info("Learning window finished. Freezing model.")
                self.frozen_status = True
            return False
        return True

    def is_prediction_active(self):
        # If frozen, prediction acts as active (it's the mature state)
        if self.frozen_status:
            return True

        now = datetime.now()
        age = now - SYSTEM_START_TIME
        return age > BASELINE_WINDOW

    async def update_transition(self, service_name, from_scenario, to_scenario):
        """Phase 3: Update Event Transitions"""
        if not self.is_learning_active():
            return

        # Simple increment and probability recalc
        conn = await get_db_connection()
        try:
            # 1. Upsert Count
            await conn.execute('''
                INSERT INTO event_transitions (service_name, from_event, to_event, transition_count, probability)
                VALUES ($1, $2, $3, 1, 0.0)
                ON CONFLICT (service_name, from_event, to_event) 
                DO UPDATE SET 
                    transition_count = event_transitions.transition_count + 1,
                    updated_at = NOW()
            ''', service_name, from_scenario, to_scenario)
            
            # 2. Recalculate Probabilities for this 'from_event'
            # Get total
            total = await conn.fetchval('''
                SELECT SUM(transition_count) FROM event_transitions 
                WHERE service_name = $1 AND from_event = $2
            ''', service_name, from_scenario)
            
            if total and total > 0:
                await conn.execute('''
                    UPDATE event_transitions 
                    SET probability = transition_count::float / $3
                    WHERE service_name = $1 AND from_event = $2
                ''', service_name, from_scenario, total)
                
        except Exception as e:
            logger.error(f"Error updating transition: {e}")
        finally:
            await conn.close()

    async def update_statistics(self, event_data: dict):
        if not self.is_learning_active():
            return

        svc = event_data['service_name']
        scenario = event_data['scenario']
        key = (svc, scenario)
        
        # Get current stats or initialize
        stats = self.stats_cache.get(key, {
            'avg_duration': 0.0, 'std_duration': 0.0,
            'avg_traffic': 0.0, 'avg_peak_latency': 0.0,
            'avg_variance': 0.0, 'avg_slope': 0.0,
            'sample_count': 0
        })

        n = stats['sample_count']
        new_n = n + 1
        
        # Welford's Algorithm for Online Mean and Variance
        # M_new = M_old + (x - M_old) / k
        # S_new = S_old + (x - M_old) * (x - M_new)
        # Variance = S_new / (k - 1)
        
        old_avg_dur = stats['avg_duration']
        new_avg_dur = old_avg_dur + (event_data['duration_seconds'] - old_avg_dur) / new_n
        stats['avg_duration'] = new_avg_dur
        
        # We need to track 'sum_squares_diff' in cache to use Welford's properly across restarts
        # but since schema only has std_duration, we have to approximate or reverse engineer S
        # Reverse engineer S_old from std_dev and n
        # Var = S / n -> S = Var * n = (std * std) * n
        
        old_variance = stats['std_duration'] ** 2
        old_S = old_variance * n
        
        new_S = old_S + (event_data['duration_seconds'] - old_avg_dur) * (event_data['duration_seconds'] - new_avg_dur)
        
        # Standard Deviation
        # Use population variance (divide by n) or sample (n-1)? 
        # For duration prediction, sample variance (n-1) is statistically better but requires n > 1
        if new_n > 1:
            new_variance = new_S / (new_n - 1)
        else:
            new_variance = 0.0
            
        stats['std_duration'] = math.sqrt(new_variance)

        # Simple averages for other metrics
        stats['avg_traffic'] = (stats['avg_traffic'] * n + event_data['mean_traffic_rpm']) / new_n
        stats['avg_peak_latency'] = (stats['avg_peak_latency'] * n + event_data['peak_latency_ms']) / new_n
        stats['avg_variance'] = (stats['avg_variance'] * n + event_data['traffic_variance']) / new_n
        stats['avg_slope'] = (stats['avg_slope'] * n + event_data['traffic_slope']) / new_n

        stats['sample_count'] = new_n
        self.stats_cache[key] = stats

        # Persist to DB
        conn = await get_db_connection()
        try:
            await conn.execute('''
                INSERT INTO event_statistics (
                    service_name, scenario, avg_duration, std_duration, 
                    avg_traffic, avg_peak_latency, avg_variance, avg_slope, 
                    sample_count, frozen, last_updated
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
                ON CONFLICT (service_name, scenario) DO UPDATE SET
                    avg_duration = EXCLUDED.avg_duration,
                    std_duration = EXCLUDED.std_duration,
                    avg_traffic = EXCLUDED.avg_traffic,
                    avg_peak_latency = EXCLUDED.avg_peak_latency,
                    avg_variance = EXCLUDED.avg_variance,
                    avg_slope = EXCLUDED.avg_slope,
                    sample_count = EXCLUDED.sample_count,
                    frozen = EXCLUDED.frozen,
                    last_updated = NOW()
            ''', svc, scenario, stats['avg_duration'], stats['std_duration'],
                 stats['avg_traffic'], stats['avg_peak_latency'], stats['avg_variance'], stats['avg_slope'],
                 stats['sample_count'], self.frozen_status)
        finally:
            await conn.close()

class RollingStats:
    def __init__(self, window_size=20):
        self.window_size = window_size
        self.values = []
        
    def update(self, value):
        self.values.append(value)
        if len(self.values) > self.window_size:
            self.values.pop(0)
            
    def get_stats(self):
        if not self.values:
            return 0.0, 0.0, 0.0
            
        n = len(self.values)
        mean = sum(self.values) / n
        
        # Std Dev
        variance = sum((x - mean) ** 2 for x in self.values) / n
        std_dev = math.sqrt(variance)
        
        # Slope (Linear Regression)
        if n < 2:
            slope = 0.0
        else:
            x = range(n)
            sum_x = sum(x)
            sum_y = sum(self.values)
            sum_xy = sum(i * j for i, j in zip(x, self.values))
            sum_xx = sum(i * i for i in x)
            
            numerator = n * sum_xy - sum_x * sum_y
            denominator = n * sum_xx - sum_x ** 2
            
            slope = numerator / denominator if denominator != 0 else 0.0
            
        return mean, std_dev, slope

class EventTracker:
    def __init__(self, stats_manager: StatisticsManager):
        self.active_events = {} # service_name -> { start_time, metrics_buffer, current_scenario }
        self.stats_manager = stats_manager
        # Rolling stats for each service
        self.traffic_stats = {} # service_name -> RollingStats

    def get_service_stats(self, service):
        if service not in self.traffic_stats:
            self.traffic_stats[service] = RollingStats(window_size=20)
        return self.traffic_stats[service]

    def detect_scenario(self, service, traffic_rpm):
        stats = self.get_service_stats(service)
        stats.update(traffic_rpm)
        
        mean_rps, std_rps, slope = stats.get_stats()
        
        # Dynamic Thresholds
        # If std_slope is not tracked yet, use heuristic minimums to start
        # but the goal is to be statistical.
        # Let's use a small adaptive threshold based on current noise
        
        slope_threshold = max(0.5, 0.1 * std_rps) # Adaptive noise floor
        
        # 1. Ramp Up
        if slope > slope_threshold:
            return "ramp_up", slope, std_rps
            
        # 2. Ramp Down
        if slope < -slope_threshold:
            return "ramp_down", slope, std_rps
            
        # 3. Peak or Steady (Flat slope)
        # Distinguish based on traffic level relative to history?
        # For now, without historical baseline in this function, we can use relative check
        # But per requirements: "If |slope| < small_threshold AND mean_rps high → peak"
        
        # We need a concept of "high" vs "low". 
        # For the learned model, we can use the stats_manager's known "steady" average if available.
        
        steady_stats = self.stats_manager.stats_cache.get((service, 'steady'))
        avg_steady_rps = steady_stats['avg_traffic'] if steady_stats else 50.0 # Default fallback
        
        if mean_rps > avg_steady_rps * 2.0: # Heuristic: >2x steady state
             return "peak", slope, std_rps
        else:
             return "steady", slope, std_rps



    async def process_metrics(self, timestamp, service, traffic, latency):
        # Initialize if not present
        if service not in self.active_events:
            self.active_events[service] = {
                'start_time': timestamp,
                'metrics_buffer': [], # list of (traffic, latency) tuples
                'current_scenario': 'steady' # Default start
            }
        
        event = self.active_events[service]
        event['metrics_buffer'].append((traffic, latency))
        
        # Analyze Buffer Stats for Scenario Detection
        # (Variance calculation moved to RollingStats inside detect_scenario)
        
        # Detect Scenario
        detected_scenario, slope, variance = self.detect_scenario(service, traffic)
        
        # Transition Logic
        if detected_scenario != event['current_scenario']:
            # SCENARIO CHANGED -> Finalize Start Event -> Start New Event
            await self.finalize_event(service, event, timestamp, 
                                      variance, slope)
            
            # Start New
            self.active_events[service] = {
                'start_time': timestamp,
                'metrics_buffer': [(traffic, latency)],
                'current_scenario': detected_scenario
            }
            logger.info(f"Transition for {service}: {event['current_scenario']} -> {detected_scenario}")
            
            # Trigger Transition Learning (Async)
            await self.stats_manager.update_transition(service, event['current_scenario'], detected_scenario)

    async def finalize_event(self, service, event_data, end_time, final_variance, final_slope):
        start_time = event_data['start_time']
        duration = (end_time - start_time).total_seconds()
        scenario = event_data['current_scenario']
        
        buffer = event_data['metrics_buffer']
        if not buffer: return

        traffics = [x[0] for x in buffer]
        latencies = [x[1] for x in buffer]
        
        mean_traffic = sum(traffics) / len(traffics)
        peak_latency = max(latencies)
        
        # Prepare Record
        record = {
            'service_name': service,
            'environment': 'production',
            'scenario': scenario,
            'start_time': start_time,
            'end_time': end_time,
            'duration_seconds': duration,
            'mean_traffic_rpm': mean_traffic,
            'peak_latency_ms': peak_latency,
            'traffic_variance': final_variance,
            'traffic_slope': final_slope
        }
        
        # 1. Insert into Historical Events
        conn = await get_db_connection()
        try:
            # 1. Historical Event (Raw Data)
            await conn.execute('''
                INSERT INTO historical_events 
                (service_name, environment, scenario, start_time, end_time, duration_seconds, 
                 mean_traffic_rpm, peak_latency_ms, traffic_variance, traffic_slope)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ''', service, 'production', scenario, start_time, end_time, duration,
                 mean_traffic, peak_latency, final_variance, final_slope)

            # 2. Generate Semantic Observation (For AI Logs)
            # Map Scenario to Semantic Summary
            direction = "neutral"
            if scenario == "ramp_up" or scenario == "spike": direction = "increase"
            elif scenario == "ramp_down": direction = "decrease"
            
            severity = 0.1 # Info level default
            if scenario == "spike": severity = 0.6
            elif scenario == "burst": severity = 0.4
            
            summary = f"Transitioned to {scenario} state. Traffic: {mean_traffic:.1f} RPM, Latency: {peak_latency:.0f}ms."
            
            await conn.execute('''
                INSERT INTO observation
                (service_name, environment, signal_type, direction, severity, summary, window_start, window_end)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ''', service, 'production', 'traffic_pattern', direction, severity, summary, start_time, end_time)

        finally:
            await conn.close()
            
        # 2. Update Statistics (Learn)
        await self.stats_manager.update_statistics(record)
        
        # 3. Predict/Analyze (Logic moved to PredictionEngine, but triggered here or in loop)
        return record

# ============================================================
# PHASE 4: PREDICTION LOGIC
# ============================================================

class PredictionEngine:
    def __init__(self, stats_manager: StatisticsManager):
        self.stats_manager = stats_manager

    def analyze_risk(self, service, current_scenario, current_duration, current_metrics):
        if not self.stats_manager.is_prediction_active():
            return "LEARNING", "System in baseline learning phase"
            
        key = (service, current_scenario)
        stats = self.stats_manager.stats_cache.get(key)
        
        if not stats or stats['sample_count'] < 3:
            return "INSUFFICIENT_DATA", "Not enough history for prediction"

        # Z-Score Analysis for Duration
        avg_dur = stats['avg_duration']
        std_dur = stats['std_duration']
        
        if std_dur > 0:
            z_score = (current_duration - avg_dur) / std_dur
        else:
            z_score = 0
            
        # Analysis based on Scenario
        risk_level = "LOW"
        reasoning = f"Normal behavior. Duration Z: {z_score:.2f}"
        prediction = f"Likely to switch scenario soon (Avg Dur: {avg_dur:.0f}s)"
        
        if current_scenario == 'spike':
            if z_score > 2.0:
                risk_level = "HIGH"
                reasoning = "Spike persisting longer than 95% of historical spikes."
                prediction = "Potential runaway process or DDOS."
        
        elif current_scenario == 'ramp':
            if current_metrics['traffic'] > stats['avg_traffic'] * 1.5:
                risk_level = "MEDIUM"
                reasoning = "Ramp traffic exceeding historical averages."
                
        elif current_scenario == 'steady':
            if current_metrics['latency'] > stats['avg_peak_latency'] + 100: # 100ms buffer
                risk_level = "MEDIUM"
                reasoning = "Latency drift detected in steady state."
        
        return risk_level, f"{reasoning} | {prediction}"

# ============================================================
# MAIN APPLICATION LOOP
# ============================================================

stats_manager = StatisticsManager()
event_tracker = EventTracker(stats_manager)
prediction_engine = PredictionEngine(stats_manager)

# New Config
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")

async def fetch_prometheus_metric_from_url(client, url, query):
    try:
        resp = await client.get(f"{url}/api/v1/query", params={"query": query})
        data = resp.json()
        if data["status"] == "success" and data["data"]["result"]:
            results = {}
            for r in data["data"]["result"]:
                svc = r["metric"].get("service_name")
                if svc:
                    val = float(r["value"][1])
                    if math.isnan(val): val = 0.0
                    results[svc] = val
            return results
        return {}
    except Exception as e:
        logger.error(f"Prometheus query failed for {url}: {query} Error: {e}")
        return {}

async def collect_metrics():
    """Fetch 'Golden Signals' for all services (Single Prometheus)"""
    async with httpx.AsyncClient(timeout=10.0) as client:
        
        # === UNIFIED METRIC QUERIES ===
        # 1. Traffic (RPM) - 1m window
        traffic_query = 'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[1m])) * 60'
        
        # 2. Latency (p95 ms) - 5m window
        latency_query = 'histogram_quantile(0.95, sum by (service_name, le) (rate(otel_http_server_duration_milliseconds_bucket[5m])))'
        
        # 3. Error Rate (%) - 2m window
        error_query = 'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count{http_status_code=~"5.."}[2m])) / sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[2m])) * 100'

        # Execute Parallel Queries on single Prometheus
        results = await asyncio.gather(
            fetch_prometheus_metric_from_url(client, PROMETHEUS_URL, traffic_query),
            fetch_prometheus_metric_from_url(client, PROMETHEUS_URL, latency_query),
            fetch_prometheus_metric_from_url(client, PROMETHEUS_URL, error_query)
        )
        
        traffic = results[0]
        latency = results[1]
        error = results[2]

    return traffic, latency, error


async def run_analytics_loop():
    logger.info("Starting Analytics Engine Loop (Event-Based Learning Mode)...")
    await asyncio.sleep(5) 
    
    # Initialize Stats
    await stats_manager.initialize()
    logger.info("Statistics initialized.")
    
    while True:
        try:
            start_time = datetime.now()
            
            # 1. Collect Metrics
            traffic_map, latency_map, error_map = await collect_metrics()
            
            # 2. Process Events
            for service in SERVICES:
                t = traffic_map.get(service, 0.0)
                l = latency_map.get(service, 0.0)
                
                # Analyze Event State
                await event_tracker.process_metrics(start_time, service, t, l)
                
                # 3. Real-time Prediction (for active event)
                cur_dur = 0
                scenario = "steady"
                scen_start = start_time
                
                if service in event_tracker.active_events:
                    evt = event_tracker.active_events[service]
                    scen_start = evt['start_time']
                    cur_dur = (start_time - scen_start).total_seconds()
                    scenario = evt['current_scenario']
                    
                    risk, msg = prediction_engine.analyze_risk(
                        service, evt['current_scenario'], cur_dur, {'traffic': t, 'latency': l}
                    )
                    
                    if risk != "LOW" and risk != "LEARNING":
                         logger.info(f"[{service}] {risk}: {msg}")

                # 4. Update Source of Truth (Phase 2 Requirement)
                # Calculate status
                l_thresh = THRESHOLDS.get(service, THRESHOLDS['default'])['latency']
                lat_status = "CRITICAL" if l > l_thresh[0] else ("WARNING" if l > l_thresh[1] else "HEALTHY")
                
                # We need error rate too for complete state. 
                # For now, let's just use 0.0 or fetch it? 
                # Better to fetch it in collect_metrics.
                e = error_map.get(service, 0.0)
                e_thresh = THRESHOLDS.get(service, THRESHOLDS['default'])['error']
                err_status = "CRITICAL" if e > e_thresh[0] else ("WARNING" if e > e_thresh[1] else "HEALTHY")
                
                # Persist to DB
                # logger.info(f"Persisting state for {service}: {scenario}, dur={cur_dur:.1f}s")
                conn = await get_db_connection()
                try:
                    await conn.execute('''
                        INSERT INTO service_current_state (
                            service_name, environment, 
                            error_rate, p95_latency, traffic_rpm,
                            error_rate_status, latency_status,
                            current_scenario, scenario_start_time, scenario_duration_seconds,
                            computed_at
                        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                        ON CONFLICT (service_name) DO UPDATE SET
                            error_rate = EXCLUDED.error_rate,
                            p95_latency = EXCLUDED.p95_latency,
                            traffic_rpm = EXCLUDED.traffic_rpm,
                            error_rate_status = EXCLUDED.error_rate_status,
                            latency_status = EXCLUDED.latency_status,
                            
                            current_scenario = EXCLUDED.current_scenario,
                            scenario_start_time = EXCLUDED.scenario_start_time,
                            scenario_duration_seconds = EXCLUDED.scenario_duration_seconds,
                            
                            computed_at = EXCLUDED.computed_at
                    ''', service, 'production', e, l, t, err_status, lat_status,
                         scenario, scen_start, cur_dur, start_time)
                except Exception as db_err:
                     logger.error(f"DB Update Failed for {service}: {db_err}")
                finally:
                    await conn.close()
            
            # Heartbeat Log
            age = (datetime.now() - SYSTEM_START_TIME).total_seconds() / 3600
            if stats_manager.is_learning_active():
                 status = f"LEARNING (Age: {age:.1f}h)"
            else:
                 status = "FROZEN (Prediction Mode)"
            
            # logger.info(f"Cycle completed. System Status: {status}")
            
            await asyncio.sleep(5) # 5s cycle to match Prometheus scrape
        except Exception as e:
            logger.error(f"Error in analytics loop: {e}")
            await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    loop_task = asyncio.create_task(run_analytics_loop())
    yield
    loop_task.cancel()
    try:
        await loop_task
    except asyncio.CancelledError:
        pass

app = FastAPI(title="Analytics Engine", lifespan=lifespan)

@app.get("/health")
def health():
    return {
        "status": "running", 
        "mode": "event-learning-v1",
        "frozen": stats_manager.frozen_status,
        "uptime_hours": (datetime.now() - SYSTEM_START_TIME).total_seconds() / 3600
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
