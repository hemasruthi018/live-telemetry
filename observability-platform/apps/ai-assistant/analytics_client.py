import os
import asyncio
import asyncpg
import httpx
import logging
import math
from typing import List, Dict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

logger = logging.getLogger("ai-assistant")

class AnalyticsClient:
    # Service-specific thresholds (same as analytics-engine)
    THRESHOLDS = {
        "order-service":        {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
        "payment-service":      {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
        "notification-service": {"latency": (800.0, 400.0), "error": (5.0, 1.0)},
        "scaleapp-api-service":    {"latency": (500.0, 200.0), "error": (3.0, 1.0)},
        "scaleapp-cache-service":  {"latency": (100.0, 20.0),  "error": (3.0, 1.0)},
        "scaleapp-worker-service": {"latency": (2000.0, 1000.0), "error": (3.0, 1.0)},
    }

    def __init__(self):
        self.db_url = os.getenv("DATABASE_URL", "postgresql://admin:password@analytics-db:5432/analytics")
        self.pool = None
        self.prometheus_url = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
        self.scaleapp_prometheus_url = os.getenv("SCALEAPP_PROMETHEUS_URL", "http://scaleapp-prometheus:9090")

    async def connect(self):
        if not self.pool:
            try:
                self.pool = await asyncpg.create_pool(self.db_url)
                logger.info("Connected to Analytics DB")
            except Exception as e:
                logger.error(f"Failed to connect to Analytics DB: {e}")

    async def close(self):
        if self.pool:
            await self.pool.close()

    def _normalize_anchor(self, anchor_time: datetime) -> datetime:
        """Centralize time normalization: UTC, naive, immutable"""
        if not anchor_time:
            raise ValueError("Analysis queries REQUIRE an explicit anchor_time. Silent fallback to NOW() is forbidden.")
        
        # Convert to UTC
        if anchor_time.tzinfo:
            anchor = anchor_time.astimezone(ZoneInfo("UTC"))
        else:
            # Assume UTC if naive (though main.py should pass aware)
            anchor = anchor_time.replace(tzinfo=ZoneInfo("UTC"))
            
        # Strip tzinfo for asyncpg compatibility with timestamp columns
        return anchor.replace(tzinfo=None)

    async def get_recent_observations(self, minutes: int, anchor_time: datetime) -> List[Dict]:
        """Fetch Recent Semantic Observations (Analysis Path)"""
        # NOTE: This touches 'observation' table ONLY. No current state.
        if not self.pool: await self.connect()
        
        anchor = self._normalize_anchor(anchor_time)
        start_bound = anchor - timedelta(minutes=minutes)
        
        try:
            # Overlap Logic: Event spans into the window [Start, Anchor]
            query = '''
                SELECT 
                    service_name,
                    signal_type,
                    direction,
                    severity,
                    summary,
                    window_start,
                    window_end
                FROM observation
                WHERE window_start <= $1  -- Started before/at Anchor
                AND window_end >= $2      -- Ended after/at Start
                ORDER BY window_start DESC, service_name
                LIMIT 50
            '''
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query, anchor, start_bound)
                return [dict(r) for r in rows]
        except Exception as e:
            logger.error(f"Error fetching observations: {e}")
            return []

    async def get_comparative_window_observations(self, service_name: str, minutes: int, anchor_time: datetime) -> Dict[str, List[Dict]]:
        """Fetch observations for CURRENT and PREVIOUS windows for comparison"""
        # NOTE: This touches 'observation' table ONLY. No current state.
        if not self.pool: await self.connect()
        
        anchor = self._normalize_anchor(anchor_time)
        
        # Define Windows (Backward Only)
        current_end = anchor
        current_start = anchor - timedelta(minutes=minutes)
        previous_end = current_start
        previous_start = current_start - timedelta(minutes=minutes)
        
        try:
            query = '''
                SELECT 
                    service_name,
                    summary,
                    severity,
                    window_start,
                    window_end,
                    CASE 
                       -- Overlap with Current Window
                       WHEN window_start <= $2 AND window_end >= $3 THEN 'current'
                       -- Overlap with Previous Window
                       WHEN window_start <= $3 AND window_end >= $4 THEN 'previous'
                       ELSE 'other'
                    END as window_type
                FROM observation
                WHERE service_name = $1
                AND window_start <= $2 -- No future starts
                AND window_end >= $4   -- No events ending before previous start
                ORDER BY window_start ASC
            '''
            
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query, service_name, current_end, current_start, previous_start)
                
                result = {"current": [], "previous": []}
                for r in rows:
                    d = dict(r)
                    w_type = d.pop('window_type') 
                    if w_type in result:
                        result[w_type].append(d)
                    
                return result
                
        except Exception as e:
            logger.error(f"Error fetching comparative observations: {e}")
            return {"current": [], "previous": []}

    # REMOVED: get_window_observations (Deprecated/Redundant - Use comparative)


    async def get_current_state(self) -> List[Dict]:
        """Fetch the Live State of all services (Source of Truth)"""
        if not self.pool: await self.connect()
        try:
            query = 'SELECT * FROM service_current_state ORDER BY service_name'
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query)
                return [dict(r) for r in rows]
        except Exception as e:
            logger.error(f"Error fetching state: {e}")
            return []

    async def get_transition_matrix(self) -> Dict[str, Dict[str, float]]:
        """Fetch learned transition probabilities from DB"""
        if not self.pool: await self.connect()
        try:
            query = 'SELECT service_name, from_event, to_event, probability FROM event_transitions WHERE probability > 0.05'
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query)
                
                # Structure: {service: {from: {to: prob, to2: prob}}}
                matrix = {}
                for r in rows:
                    svc = r['service_name']
                    if svc not in matrix: matrix[svc] = {}
                    
                    frm = r['from_event']
                    if frm not in matrix[svc]: matrix[svc][frm] = {}
                    
                    matrix[svc][frm][r['to_event']] = r['probability']
                    
                return matrix
        except Exception as e:
            logger.error(f"Error fetching transition matrix: {e}")
            return {}

    async def get_duration_stats(self) -> Dict[str, Dict]:
        """Fetch learned duration statistics (avg, std)"""
        if not self.pool: await self.connect()
        try:
            query = 'SELECT service_name, scenario, avg_duration, std_duration, avg_peak_latency FROM event_statistics'
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query)
                
                stats = {}
                for r in rows:
                    svc = r['service_name']
                    if svc not in stats: stats[svc] = {}
                    
                    stats[svc][r['scenario']] = {
                        "avg": r['avg_duration'],
                        "std": r['std_duration'],
                        "avg_latency": r['avg_peak_latency']
                    }
                return stats
        except Exception as e:
            logger.error(f"Error fetching duration stats: {e}")
            return {}

    async def get_system_status(self) -> Dict:
        """Fetch latest status for all services using State Table"""
        if not self.pool: await self.connect()
        
        status_map = {
            "observability_app": {"services": {}, "alerts": []},
            "scaleapp": {"services": {}, "alerts": []}
        }
        
        try:
            query = 'SELECT service_name, error_rate_status, latency_status, computed_at FROM service_current_state'
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query)
                
                for r in rows:
                    svc = r['service_name']
                    # Determine overall status (Worst of Error vs Latency)
                    state = "active"
                    if r['error_rate_status'] == 'CRITICAL' or r['latency_status'] == 'CRITICAL':
                        state = "critical"
                    elif r['error_rate_status'] == 'WARNING' or r['latency_status'] == 'WARNING':
                        state = "degraded"
                    
                    # Sort into categories
                    if "scaleapp" in svc:
                        short = svc.replace("scaleapp-", "").replace("-service", "")
                        status_map["scaleapp"]["services"][short] = state
                    else:
                        status_map["observability_app"]["services"][svc] = state
                        
            return status_map
            
        except Exception as e:
            logger.error(f"Error fetching system status: {e}")
            return status_map

    # ========================================================
    # LIVE PROMETHEUS QUERIES
    # ========================================================

    async def _query_prometheus(self, prom_url: str, query: str, eval_time: float = None) -> dict:
        """Execute a PromQL instant query. Returns {service_name: (value, epoch_timestamp)}.
        eval_time: Unix epoch to evaluate at (aligned to 15s grid by caller)."""
        try:
            params = {"query": query}
            if eval_time:
                params["time"] = eval_time
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(f"{prom_url}/api/v1/query", params=params)
                data = resp.json()
                if data.get("status") == "success" and data.get("data", {}).get("result"):
                    results = {}
                    for r in data["data"]["result"]:
                        svc = r["metric"].get("service_name")
                        if svc:
                            epoch = float(r["value"][0])
                            val = float(r["value"][1])
                            if math.isnan(val):
                                val = 0.0
                            results[svc] = (val, epoch)
                    return results
                return {}
        except Exception as e:
            logger.error(f"Prometheus query failed ({prom_url}): {e}")
            return {}

    async def _query_range_prometheus(self, prom_url: str, query: str, start: int, end: int, step: str = "15s") -> dict:
        """Execute a PromQL Range Query. Returns {service_name: (value, epoch)} matching END time closest."""
        try:
            params = {
                "query": query,
                "start": start,
                "end": end,
                "step": step
            }
            
            # Parse step to float seconds for tolerance
            step_seconds = float(step.replace("s", "")) if step.endswith("s") else 15.0
            
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(f"{prom_url}/api/v1/query_range", params=params)
                data = resp.json()
                if data.get("status") == "success" and data.get("data", {}).get("result"):
                    results = {}
                    for r in data["data"]["result"]:
                        svc = r["metric"].get("service_name")
                        values = r.get("values", [])
                        if svc and values:
                            # User Requirement: "Select element whose timestamp equals aligned_now exactly."
                            # Relaxed Requirement: Find CLOSEST timestamp to 'end' within 'step' window.
                            # Because exact float match < 0.1s is too strict for real scrape intervals.
                            
                            closest_val = None
                            closest_epoch = 0.0
                            min_diff = float('inf')
                            
                            for v in values:
                                ts = float(v[0])
                                val = float(v[1])
                                diff = abs(ts - end)
                                
                                if diff < min_diff:
                                    min_diff = diff
                                    closest_val = val
                                    closest_epoch = ts
                            
                            # Only accept if within 1 step distance (15s)
                            if min_diff <= step_seconds and closest_val is not None:
                                if math.isnan(closest_val): 
                                    closest_val = None
                                results[svc] = (closest_val, closest_epoch)
                            else:
                                logger.warning(f"SYNC MISS: Closest point for {svc} is {min_diff}s away (limit {step_seconds}s).")
                                # Return None (Missing)
                    return results
                return {}
        except Exception as e:
            logger.error(f"Prometheus range query failed ({prom_url}): {e}")
            return {}

    # Authoritative Prometheus source per service
    ALL_SERVICES = {"order-service", "payment-service", "notification-service",
                    "scaleapp-api-service", "scaleapp-cache-service", "scaleapp-worker-service"}

    async def _get_scenario_state(self) -> Dict[str, Dict]:
        """Fetch just the authoritative scenario state for merging"""
        if not self.pool: await self.connect()
        try:
            # We only need scenario fields
            query = 'SELECT service_name, current_scenario, scenario_start_time, scenario_duration_seconds FROM service_current_state'
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query)
                return {r['service_name']: dict(r) for r in rows}
        except Exception as e:
            logger.error(f"Error fetching scenario state: {e}")
            return {}

    async def _query_instant_prometheus(self, base_url: str, query: str, time_ts: int) -> dict:
        """
        Execute an INSTANT query (/api/v1/query) at a specific timestamp.
        Returns: {service_name: value}
        """
        url = f"{base_url}/api/v1/query"
        params = {"query": query, "time": str(time_ts)}
        
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(url, params=params, timeout=5.0)
                data = resp.json()
                
                if data["status"] == "success" and data["data"]["result"]:
                    results = {}
                    for r in data["data"]["result"]:
                        svc = r["metric"].get("service_name")
                        if svc:
                            # Instant Query Value: [timestamp, "value"]
                            val = float(r["value"][1])
                            if math.isnan(val): val = 0.0
                            results[svc] = val
                    return results
                return {}
        except Exception as e:
            logging.error(f"Prometheus Instant Query failed: {e}")
            return {}

    async def _query_instant_single(self, query: str, time_ts: int) -> dict:
        """
        Execute INSTANT query on single Prometheus instance.
        Returns: {service_name: value}
        """
        return await self._query_instant_prometheus(self.prometheus_url, query, time_ts)

    async def _query_instant_both(self, query: str, time_ts: int) -> dict:
        """
        Execute INSTANT query on BOTH Prometheus instances and merge results.
        Returns: {service_name: value} with data from both instances.
        """
        main_data, scale_data = await asyncio.gather(
            self._query_instant_prometheus(self.prometheus_url, query, time_ts),
            self._query_instant_prometheus(self.scaleapp_prometheus_url, query, time_ts),
            return_exceptions=True
        )

        # Merge results (prefer scaleapp data if available, fallback to main)
        results = {}
        if isinstance(main_data, dict):
            results.update(main_data)
            logger.debug(f"Got {len(main_data)} results from main Prometheus")
        elif isinstance(main_data, Exception):
            logger.warning(f"Main Prometheus query failed: {main_data}")

        if isinstance(scale_data, dict):
            results.update(scale_data)
            logger.debug(f"Got {len(scale_data)} results from scaleapp Prometheus")
        elif isinstance(scale_data, Exception):
            logger.warning(f"ScaleApp Prometheus query failed: {scale_data}")

        return results

    async def _query_range_single(self, query: str, start: int, end: int, step: str = "15s") -> dict:
        """
        Execute RANGE query on single Prometheus instance.
        Returns: {service_name: (value, epoch)}
        """
        return await self._query_range_prometheus(self.prometheus_url, query, start, end, step)

    async def get_live_metrics(self, eval_time: float = None) -> List[Dict]:
        """
        Query each Prometheus for its authoritative services only.
        Updated: Queries BOTH instances for ALL metrics and merges.
        """
        import time as _time
        
        # User Requirement: 5s Alignment (Scrape Interval)
        now_raw = _time.time()
        # Snap to nearest 5s, then go back 5s to ensure both OTel collectors
        # have had time to be scraped (they start on different phase offsets)
        aligned_now = int(now_raw) - (int(now_raw) % 5) - 5
        
        # === REAL-TIME QUERIES (Instant Mode) ===
        # 1. Traffic: rate(...[1m]) - Aligns with Grafana dashboards
        traffic_query = 'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[1m]))'

        # 2. Latency: rate bucket + histogram_quantile
        latency_query = 'histogram_quantile(0.95, sum by (service_name, le) (rate(otel_http_server_duration_milliseconds_bucket[1m])))'

        # 3. Error Rate: rate numerator / rate denominator
        error_query = 'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count{http_status_code=~"5.."}[1m])) / sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[1m])) * 100'

        # Execute INSTANT Queries on main Prometheus instance
        (error_data,
         latency_data,
         traffic_data,
         scenario_map) = await asyncio.gather(
            # Error Rates
            self._query_instant_single(error_query, aligned_now),

            # Latency
            self._query_instant_single(latency_query, aligned_now),

            # Traffic
            self._query_instant_single(traffic_query, aligned_now),

            self._get_scenario_state()
        )

        results = []
        
        for svc in self.ALL_SERVICES:
            err_val = error_data.get(svc)
            lat_val = latency_data.get(svc)
            traf_val = traffic_data.get(svc)
            
            computed_at = datetime.fromtimestamp(aligned_now)

            config = self.THRESHOLDS.get(svc, {"latency": (800.0, 400.0), "error": (5.0, 1.0)})
            err_crit, err_warn = config["error"]
            lat_crit, lat_warn = config["latency"]

            err_status = "UNKNOWN"
            if err_val is not None:
                if err_val >= err_crit: err_status = "CRITICAL"
                elif err_val >= err_warn: err_status = "WARNING"
                else: err_status = "HEALTHY"

            lat_status = "UNKNOWN"
            if lat_val is not None:
                if lat_val >= lat_crit: lat_status = "CRITICAL"
                elif lat_val >= lat_warn: lat_status = "WARNING"
                else: lat_status = "HEALTHY"

            # Determine source label
            prom_source = "prometheus"
            
            results.append({
                "service_name": svc,
                "scenarios": [scenario_map.get(svc, {})],
                "metrics": {
                    "error_rate": err_val, 
                    "latency": lat_val,    
                    "traffic": traf_val    
                },
                "status": {
                    "error_status": err_status,
                    "latency_status": lat_status
                },
                "computed_at": computed_at.isoformat(),
                "source": prom_source,
                "traffic_rps": traf_val 
            })
        
        return results


    # ========================================================
    # HISTORICAL TRENDS & PREDICTIONS
    # ========================================================

    async def get_next_likely_scenarios(self, service_name: str, current_scenario: str) -> List[Dict]:
        """
        Fetch learned transition probabilities for the current state.
        Returns list of {to_event, probability, transition_count} ordered by probability DESC.
        """
        if not self.pool: await self.connect()
        try:
            query = '''
                SELECT to_event, probability, transition_count
                FROM event_transitions
                WHERE service_name = $1 AND from_event = $2
                ORDER BY probability DESC
                LIMIT 3
            '''
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query, service_name, current_scenario)
                return [dict(r) for r in rows]
        except Exception as e:
            logger.error(f"Error fetching transitions: {e}")
            return []

    async def get_historical_metric_trends(self, minutes: int = 60, window_size_minutes: int = 5) -> Dict[str, List[Dict]]:
        """
        Fetch historical observations grouped into fixed-size windows for trend analysis.
        Returns: {service_name: [{bucket_start, signal_type, avg_severity, max_severity, dominant_direction, observation_count}]}
        """
        if not self.pool: await self.connect()

        anchor = datetime.utcnow()
        start_bound = anchor - timedelta(minutes=minutes)

        try:
            query = '''
                SELECT
                    service_name,
                    signal_type,
                    date_trunc('minute', window_start)
                        - (EXTRACT(MINUTE FROM window_start)::int % $3) * interval '1 minute'
                        AS bucket_start,
                    AVG(severity) as avg_severity,
                    MAX(severity) as max_severity,
                    MODE() WITHIN GROUP (ORDER BY direction) as dominant_direction,
                    COUNT(*) as observation_count
                FROM observation
                WHERE window_start >= $1
                AND window_start <= $2
                GROUP BY service_name, signal_type, bucket_start
                ORDER BY service_name, signal_type, bucket_start ASC
            '''
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query, start_bound, anchor, window_size_minutes)

                result = {}
                for r in rows:
                    svc = r['service_name']
                    if svc not in result:
                        result[svc] = []
                    result[svc].append({
                        "bucket_start": r['bucket_start'],
                        "signal_type": r['signal_type'],
                        "avg_severity": float(r['avg_severity']),
                        "max_severity": float(r['max_severity']),
                        "dominant_direction": r['dominant_direction'],
                        "observation_count": r['observation_count']
                    })

                return result
        except Exception as e:
            logger.error(f"Error fetching historical trends: {e}")
            return {}

    @staticmethod
    def _linear_regression(values: List[float]):
        """
        Simple linear regression over evenly-spaced points.
        Returns (slope, r_squared) where:
          - slope > 0 means increasing, slope < 0 means decreasing
          - r_squared (0-1) measures how well a line fits the data
            High r² = strong trend, Low r² = noisy/no trend
        """
        n = len(values)
        if n < 2:
            return 0.0, 0.0

        # x = 0, 1, 2, ... (evenly spaced time indices)
        x_mean = (n - 1) / 2.0
        y_mean = sum(values) / n

        numerator = 0.0
        denominator = 0.0
        for i, y in enumerate(values):
            numerator += (i - x_mean) * (y - y_mean)
            denominator += (i - x_mean) ** 2

        if denominator == 0:
            return 0.0, 0.0

        slope = numerator / denominator

        # R² calculation
        ss_res = sum((y - (y_mean + slope * (i - x_mean))) ** 2 for i, y in enumerate(values))
        ss_tot = sum((y - y_mean) ** 2 for y in values)

        r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 0 else 0.0

        return slope, max(0.0, r_squared)

    def compute_predictions(self, trends: Dict[str, List[Dict]]) -> Dict[str, Dict]:
        """
        Compute trend-based predictions using linear regression over all
        available windows (not just last 3). Uses slope direction + R² for
        confidence instead of naive monotonic comparison.

        How it works with scenario-driven traffic:
        - gradual_ramp_up → slope positive, R² high → "continued_increase" (high confidence)
        - spike_and_recover → slope depends on where we are in the scenario
        - steady_state → slope ~0, R² low → "stable" (medium confidence)
        - gradual_decline → slope negative, R² high → "continued_decrease" (high confidence)
        """
        predictions = {}

        for svc, windows in trends.items():
            predictions[svc] = {}

            by_signal = {}
            for w in windows:
                sig = w["signal_type"]
                if sig not in by_signal:
                    by_signal[sig] = []
                by_signal[sig].append(w)

            for signal_type in ["error_rate", "latency"]:
                signal_windows = by_signal.get(signal_type, [])

                if len(signal_windows) < 2:
                    predictions[svc][signal_type] = {
                        "trend": "unknown",
                        "prediction": "insufficient_data",
                        "confidence": "low",
                        "recent_severity": signal_windows[-1]["avg_severity"] if signal_windows else 0.0,
                        "description": f"Not enough data points for {signal_type} prediction."
                    }
                    continue

                severities = [w["avg_severity"] for w in signal_windows]
                recent_sev = severities[-1]
                avg_sev = sum(severities) / len(severities)

                # Linear regression over ALL available windows
                slope, r_squared = self._linear_regression(severities)

                # Slope thresholds (per 5-min window):
                #   |slope| < 0.02 → essentially flat
                #   |slope| >= 0.02 → meaningful trend
                #   |slope| >= 0.05 → strong trend
                FLAT_THRESHOLD = 0.02
                STRONG_THRESHOLD = 0.05

                # Determine confidence from R² and number of points
                # R² > 0.7 with 4+ points = high confidence
                # R² > 0.4 with 3+ points = medium
                # Otherwise = low
                n_points = len(severities)
                if r_squared >= 0.7 and n_points >= 4:
                    confidence = "high"
                elif r_squared >= 0.4 and n_points >= 3:
                    confidence = "medium"
                else:
                    confidence = "low"

                sustained_high = avg_sev >= 0.5 and recent_sev >= 0.5

                if abs(slope) < FLAT_THRESHOLD:
                    # No meaningful trend
                    trend = "stable"
                    if sustained_high:
                        prediction = "sustained_degradation"
                        desc = f"{signal_type} remains elevated (avg severity {avg_sev:.2f}) with no improvement trend. Persistent issue likely."
                    else:
                        prediction = "stable"
                        desc = f"{signal_type} is stable (severity {recent_sev:.2f}). No action needed."
                elif slope > 0:
                    trend = "increasing"
                    rate_label = "rapidly" if slope >= STRONG_THRESHOLD else "gradually"
                    if sustained_high:
                        prediction = "sustained_degradation"
                        desc = f"{signal_type} is {rate_label} worsening from an already degraded state. Immediate attention recommended."
                    elif recent_sev > 0.3:
                        prediction = "approaching_threshold"
                        desc = f"{signal_type} is {rate_label} increasing (severity {recent_sev:.2f}). May breach warning threshold soon."
                    else:
                        prediction = "continued_increase"
                        desc = f"{signal_type} is {rate_label} trending upward but still within normal range."
                else:
                    trend = "decreasing"
                    rate_label = "rapidly" if abs(slope) >= STRONG_THRESHOLD else "gradually"
                    if recent_sev > 0.5:
                        prediction = "slow_recovery"
                        desc = f"{signal_type} is {rate_label} improving but still elevated (severity {recent_sev:.2f}). Monitor recovery."
                    else:
                        prediction = "continued_decrease"
                        desc = f"{signal_type} is {rate_label} improving. Recovery on track."

                predictions[svc][signal_type] = {
                    "trend": trend,
                    "prediction": prediction,
                    "confidence": confidence,
                    "recent_severity": round(recent_sev, 3),
                    "slope": round(slope, 4),
                    "r_squared": round(r_squared, 3),
                    "data_points": n_points,
                    "description": desc
                }

        return predictions

    # ========================================================
    # PHASE 1: INTENT-BASED ROUTING METHODS
    # ========================================================

    async def get_live_metrics_from_prometheus(self) -> List[Dict]:
        """
        Phase 1: Fetch LIVE metrics directly from Prometheus.
        Wrapper for get_live_metrics.
        """
        return await self.get_live_metrics()

    async def get_analytics_insights_from_db(self, anchor_time: datetime) -> Dict:
        """
        Phase 1: Fetch historical/predictive insights from Analytics DB.
        Aggregates State, Trends, Predictions, and Observations.
        """
        # Parallel fetch for performance
        current_state, trends, observations = await asyncio.gather(
            self.get_current_state(),
            self.get_historical_metric_trends(minutes=60, window_size_minutes=5),
            self.get_recent_observations(minutes=30, anchor_time=anchor_time)
        )
        
        # Compute predictions strictly in code (no DB call needed)
        predictions = self.compute_predictions(trends)
        
        return {
            "current_state": current_state,
            "trends": trends,
            "predictions": predictions,
            "observations": observations
        }
