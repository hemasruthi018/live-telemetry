import logging
import math
from typing import List, Dict, Tuple
from datetime import datetime, timedelta, timezone
from collections import defaultdict

from analytics_client import AnalyticsClient

logger = logging.getLogger("ai-assistant.validator")

FLAT_THRESHOLD = 0.02
STRONG_THRESHOLD = 0.05


class PredictionValidator:
    """Backtesting engine for the trend-based prediction system.

    Slides a (train_window, test_window) pair across 24 hours of historical
    observations, makes predictions from the train window using the same
    linear-regression logic as AnalyticsClient.compute_predictions, then
    compares against what actually happened in the test window.
    """

    def __init__(self, db_pool):
        self.pool = db_pool

    # ------------------------------------------------------------------
    # Data fetching
    # ------------------------------------------------------------------

    async def _fetch_all_observations(self, hours: int = 24) -> List[Dict]:
        """Single bulk query — all observations for the last `hours` hours."""
        query = """
            SELECT service_name, signal_type, severity, direction, window_start
            FROM observation
            WHERE window_start >= NOW() - $1 * interval '1 hour'
            ORDER BY window_start ASC
        """
        try:
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(query, hours)
                return [dict(r) for r in rows]
        except Exception as e:
            logger.error(f"Failed to fetch observations: {e}")
            return []

    # ------------------------------------------------------------------
    # Window slicing (pure Python over pre-fetched data)
    # ------------------------------------------------------------------

    @staticmethod
    def _slice_windows(
        observations: List[Dict],
        train_start: datetime,
        train_end: datetime,
        test_start: datetime,
        test_end: datetime,
    ) -> Tuple[List[Dict], List[Dict]]:
        train = [
            o for o in observations
            if train_start <= o["window_start"] < train_end
        ]
        test = [
            o for o in observations
            if test_start <= o["window_start"] < test_end
        ]
        return train, test

    # ------------------------------------------------------------------
    # Prediction (mirrors AnalyticsClient.compute_predictions)
    # ------------------------------------------------------------------

    @staticmethod
    def _bucket_severities(
        obs: List[Dict], service: str, signal_type: str, bucket_minutes: int = 5
    ) -> List[float]:
        """Group observations into fixed-size time buckets, return avg severity per bucket."""
        filtered = [
            o for o in obs
            if o["service_name"] == service and o["signal_type"] == signal_type
        ]
        if not filtered:
            return []

        buckets: Dict[datetime, List[float]] = defaultdict(list)
        for o in filtered:
            ws = o["window_start"]
            bucket_key = ws.replace(
                minute=(ws.minute // bucket_minutes) * bucket_minutes,
                second=0, microsecond=0,
            )
            buckets[bucket_key].append(float(o["severity"]))

        return [
            sum(vals) / len(vals)
            for _, vals in sorted(buckets.items())
        ]

    def _make_prediction(
        self, train_obs: List[Dict], service: str, signal_type: str
    ) -> Dict:
        severities = self._bucket_severities(train_obs, service, signal_type)

        if len(severities) < 2:
            return {
                "predicted_direction": "unknown",
                "predicted_severity": severities[-1] if severities else 0.0,
                "slope": 0.0,
                "r_squared": 0.0,
                "confidence": "low",
                "data_points": len(severities),
            }

        slope, r_squared = AnalyticsClient._linear_regression(severities)
        recent_sev = severities[-1]
        avg_sev = sum(severities) / len(severities)
        n_points = len(severities)

        # Confidence (same rules as compute_predictions)
        if r_squared >= 0.7 and n_points >= 4:
            confidence = "high"
        elif r_squared >= 0.4 and n_points >= 3:
            confidence = "medium"
        else:
            confidence = "low"

        sustained_high = avg_sev >= 0.5 and recent_sev >= 0.5

        if abs(slope) < FLAT_THRESHOLD:
            direction = "stable"
        elif slope > 0:
            direction = "increasing"
        else:
            direction = "decreasing"

        # Predicted next-window severity = last severity + slope
        predicted_severity = max(0.0, min(1.0, recent_sev + slope))

        return {
            "predicted_direction": direction,
            "predicted_severity": round(predicted_severity, 4),
            "slope": round(slope, 4),
            "r_squared": round(r_squared, 3),
            "confidence": confidence,
            "data_points": n_points,
            "sustained_high": sustained_high,
        }

    # ------------------------------------------------------------------
    # Actual outcome measurement
    # ------------------------------------------------------------------

    def _measure_actual(
        self,
        test_obs: List[Dict],
        train_obs: List[Dict],
        service: str,
        signal_type: str,
    ) -> Dict:
        test_sevs = self._bucket_severities(test_obs, service, signal_type)
        train_sevs = self._bucket_severities(train_obs, service, signal_type)

        if not test_sevs:
            return {
                "actual_direction": "unknown",
                "actual_avg_severity": 0.0,
                "actual_max_severity": 0.0,
                "spike_detected": False,
            }

        actual_avg = sum(test_sevs) / len(test_sevs)
        actual_max = max(test_sevs)

        # Direction: compare last vs first bucket in test window
        if len(test_sevs) >= 2:
            diff = test_sevs[-1] - test_sevs[0]
            if abs(diff) < FLAT_THRESHOLD:
                actual_dir = "stable"
            elif diff > 0:
                actual_dir = "increasing"
            else:
                actual_dir = "decreasing"
        else:
            # Single point — compare against train average
            train_avg = sum(train_sevs) / len(train_sevs) if train_sevs else 0.0
            diff = test_sevs[0] - train_avg
            if abs(diff) < FLAT_THRESHOLD:
                actual_dir = "stable"
            elif diff > 0:
                actual_dir = "increasing"
            else:
                actual_dir = "decreasing"

        # Spike: test max > 2× train average
        train_avg = sum(train_sevs) / len(train_sevs) if train_sevs else 0.0
        spike = actual_max > 2 * train_avg if train_avg > 0.05 else False

        return {
            "actual_direction": actual_dir,
            "actual_avg_severity": round(actual_avg, 4),
            "actual_max_severity": round(actual_max, 4),
            "spike_detected": spike,
        }

    # ------------------------------------------------------------------
    # Backtesting engine
    # ------------------------------------------------------------------

    async def run_backtest(
        self,
        train_minutes: int = 60,
        test_minutes: int = 15,
        slide_minutes: int = 5,
        lookback_hours: int = 24,
    ) -> List[Dict]:
        observations = await self._fetch_all_observations(lookback_hours)
        if not observations:
            return []

        # Determine time range from actual data
        earliest = min(o["window_start"] for o in observations)
        latest = max(o["window_start"] for o in observations)

        # Collect all service×signal combinations present
        combos = set()
        for o in observations:
            combos.add((o["service_name"], o["signal_type"]))

        total_span = (latest - earliest).total_seconds() / 60
        required = train_minutes + test_minutes
        if total_span < required:
            logger.warning(
                f"Only {total_span:.0f}min of data, need {required}min. "
                "Report will be sparse."
            )

        results = []
        cursor = earliest

        while cursor + timedelta(minutes=required) <= latest:
            train_start = cursor
            train_end = cursor + timedelta(minutes=train_minutes)
            test_start = train_end
            test_end = test_start + timedelta(minutes=test_minutes)

            train_obs, test_obs = self._slice_windows(
                observations, train_start, train_end, test_start, test_end
            )

            for service, signal_type in combos:
                # Skip if no train data for this combo
                has_train = any(
                    o["service_name"] == service and o["signal_type"] == signal_type
                    for o in train_obs
                )
                has_test = any(
                    o["service_name"] == service and o["signal_type"] == signal_type
                    for o in test_obs
                )
                if not has_train or not has_test:
                    continue

                pred = self._make_prediction(train_obs, service, signal_type)
                actual = self._measure_actual(test_obs, train_obs, service, signal_type)

                if actual["actual_direction"] == "unknown":
                    continue

                direction_correct = pred["predicted_direction"] == actual["actual_direction"]
                severity_error = abs(pred["predicted_severity"] - actual["actual_avg_severity"])

                results.append({
                    "timestamp": train_end.isoformat(),
                    "service": service,
                    "signal": signal_type,
                    "predicted_direction": pred["predicted_direction"],
                    "actual_direction": actual["actual_direction"],
                    "predicted_severity": pred["predicted_severity"],
                    "actual_avg_severity": actual["actual_avg_severity"],
                    "actual_max_severity": actual["actual_max_severity"],
                    "slope": pred["slope"],
                    "r_squared": pred["r_squared"],
                    "confidence": pred["confidence"],
                    "data_points": pred["data_points"],
                    "direction_correct": direction_correct,
                    "severity_error": round(severity_error, 4),
                    "spike_detected": actual["spike_detected"],
                    "spike_predicted": pred.get("sustained_high", False),
                })

            cursor += timedelta(minutes=slide_minutes)

        return results

    # ------------------------------------------------------------------
    # Accuracy metrics
    # ------------------------------------------------------------------

    @staticmethod
    def _safe_float(value, default=0.0):
        """Convert value to JSON-safe float (no NaN/Inf)."""
        if value is None or math.isnan(value) or math.isinf(value):
            return default
        return round(value, 4)

    @staticmethod
    def compute_accuracy_metrics(backtest_results: List[Dict]) -> Dict:
        if not backtest_results:
            return {
                "total_predictions": 0,
                "message": "No backtest results. Need at least 75 minutes of observation data.",
            }

        total = len(backtest_results)

        # --- Directional accuracy (overall) ---
        correct = sum(1 for r in backtest_results if r["direction_correct"])
        directional_accuracy = PredictionValidator._safe_float(correct / total if total > 0 else 0)

        # --- MAE & RMSE ---
        errors = [r["severity_error"] for r in backtest_results]
        mae = PredictionValidator._safe_float(sum(errors) / len(errors) if errors else 0)
        rmse_val = math.sqrt(sum(e ** 2 for e in errors) / len(errors)) if errors else 0
        rmse = PredictionValidator._safe_float(rmse_val)

        # --- Per-service breakdown ---
        per_service: Dict[str, Dict] = {}
        by_svc = defaultdict(list)
        for r in backtest_results:
            by_svc[r["service"]].append(r)
        for svc, items in sorted(by_svc.items()):
            svc_correct = sum(1 for r in items if r["direction_correct"])
            svc_errors = [r["severity_error"] for r in items]
            svc_rmse = math.sqrt(sum(e ** 2 for e in svc_errors) / len(svc_errors)) if svc_errors else 0
            per_service[svc] = {
                "predictions": len(items),
                "directional_accuracy": PredictionValidator._safe_float(svc_correct / len(items) if items else 0),
                "mae": PredictionValidator._safe_float(sum(svc_errors) / len(svc_errors) if svc_errors else 0),
                "rmse": PredictionValidator._safe_float(svc_rmse),
            }

        # --- R² validation (does high R² correlate with better accuracy?) ---
        r2_ranges = {"low_r2 (0-0.3)": [], "mid_r2 (0.3-0.7)": [], "high_r2 (0.7-1.0)": []}
        for r in backtest_results:
            r2 = r["r_squared"]
            if r2 < 0.3:
                r2_ranges["low_r2 (0-0.3)"].append(r)
            elif r2 < 0.7:
                r2_ranges["mid_r2 (0.3-0.7)"].append(r)
            else:
                r2_ranges["high_r2 (0.7-1.0)"].append(r)

        r2_validation = {}
        for label, items in r2_ranges.items():
            if items:
                acc = sum(1 for r in items if r["direction_correct"]) / len(items)
                r2_validation[label] = {
                    "count": len(items),
                    "directional_accuracy": PredictionValidator._safe_float(acc),
                }
            else:
                r2_validation[label] = {"count": 0, "directional_accuracy": None}

        # --- Confidence calibration ---
        conf_groups = defaultdict(list)
        for r in backtest_results:
            conf_groups[r["confidence"]].append(r)
        confidence_calibration = {}
        for level in ["low", "medium", "high"]:
            items = conf_groups.get(level, [])
            if items:
                acc = sum(1 for r in items if r["direction_correct"]) / len(items)
                confidence_calibration[level] = {
                    "count": len(items),
                    "directional_accuracy": PredictionValidator._safe_float(acc),
                }
            else:
                confidence_calibration[level] = {"count": 0, "directional_accuracy": None}

        # --- Spike detection ---
        actual_spikes = [r for r in backtest_results if r["spike_detected"]]
        predicted_spikes = [r for r in backtest_results if r["spike_predicted"]]
        true_positives = [
            r for r in backtest_results
            if r["spike_detected"] and r["spike_predicted"]
        ]

        spike_precision = (
            PredictionValidator._safe_float(len(true_positives) / len(predicted_spikes))
            if predicted_spikes else None
        )
        spike_recall = (
            PredictionValidator._safe_float(len(true_positives) / len(actual_spikes))
            if actual_spikes else None
        )
        if spike_precision is not None and spike_recall is not None and (spike_precision + spike_recall) > 0:
            spike_f1 = PredictionValidator._safe_float(
                2 * spike_precision * spike_recall / (spike_precision + spike_recall)
            )
        else:
            spike_f1 = None

        return {
            "total_predictions": total,
            "directional_accuracy": directional_accuracy,
            "mae": mae,
            "rmse": rmse,
            "per_service": per_service,
            "r_squared_validation": r2_validation,
            "confidence_calibration": confidence_calibration,
            "spike_detection": {
                "actual_spikes": len(actual_spikes),
                "predicted_spikes": len(predicted_spikes),
                "true_positives": len(true_positives),
                "precision": spike_precision,
                "recall": spike_recall,
                "f1": spike_f1,
            },
        }

    # ------------------------------------------------------------------
    # Report generation
    # ------------------------------------------------------------------

    async def generate_report(self) -> Dict:
        backtest_results = await self.run_backtest()
        metrics = self.compute_accuracy_metrics(backtest_results)

        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "backtest_config": {
                "train_minutes": 60,
                "test_minutes": 15,
                "slide_minutes": 5,
                "lookback_hours": 24,
            },
            "summary": {
                "total_predictions": metrics["total_predictions"],
                "directional_accuracy": metrics.get("directional_accuracy"),
                "mae": metrics.get("mae"),
                "rmse": metrics.get("rmse"),
            },
            "per_service": metrics.get("per_service", {}),
            "r_squared_validation": metrics.get("r_squared_validation", {}),
            "confidence_calibration": metrics.get("confidence_calibration", {}),
            "spike_detection": metrics.get("spike_detection", {}),
            "manual_verification_guide": self._build_verification_guide(),
        }

        if metrics.get("message"):
            report["summary"]["message"] = metrics["message"]

        return report

    @staticmethod
    def _build_verification_guide() -> Dict:
        return {
            "steps": [
                "1. Pick any entry from the backtest results (note the timestamp, service, signal).",
                "2. The timestamp marks the boundary between train and test windows.",
                "3. Train window: [timestamp - 60min, timestamp]. Test window: [timestamp, timestamp + 15min].",
                "4. Query PostgreSQL to verify the raw observations used:",
                "   SELECT service_name, signal_type, severity, window_start",
                "   FROM observation",
                "   WHERE service_name = '<service>' AND signal_type = '<signal>'",
                "   AND window_start BETWEEN '<train_start>' AND '<test_end>'",
                "   ORDER BY window_start;",
                "5. Verify in Prometheus — the severity values correspond to normalized metrics.",
                "6. Check Grafana 'Four Golden Signals' dashboard at the same time range.",
            ],
            "sample_promql_queries": {
                "error_rate": "sum by (service_name) (rate(otel_http_server_duration_milliseconds_count{http_status_code=~\"5..\"}[5m])) / sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[5m])) * 100",
                "latency_p95": "histogram_quantile(0.95, sum by (service_name, le) (rate(otel_http_server_duration_milliseconds_bucket[5m])))",
            },
            "severity_normalization": {
                "description": "Severity is normalized to 0.0-1.0 using service-specific thresholds.",
                "formula": "severity = min(1.0, raw_value / critical_threshold)",
                "thresholds": {
                    "order-service": {"latency_critical": 800, "error_critical": 5.0},
                    "payment-service": {"latency_critical": 800, "error_critical": 5.0},
                    "notification-service": {"latency_critical": 800, "error_critical": 5.0},
                    "scaleapp-api-service": {"latency_critical": 500, "error_critical": 3.0},
                    "scaleapp-cache-service": {"latency_critical": 100, "error_critical": 3.0},
                    "scaleapp-worker-service": {"latency_critical": 2000, "error_critical": 3.0},
                },
            },
        }
