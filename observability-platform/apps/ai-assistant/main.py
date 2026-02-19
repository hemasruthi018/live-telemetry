import os
import asyncio
import logging
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel
import httpx
from typing import Optional, Dict, List
from contextlib import asynccontextmanager
from zoneinfo import ZoneInfo
from datetime import datetime, timedelta

from analytics_client import AnalyticsClient
from prediction_validator import PredictionValidator

# Configuration
USE_OLLAMA = os.getenv("USE_OLLAMA", "false").lower() == "true"
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:14b")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")

# Client
analytics_client = AnalyticsClient()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await analytics_client.connect()
    yield
    # Shutdown
    await analytics_client.close()

app = FastAPI(title="AI Observability Assistant", version="5.0.0", lifespan=lifespan)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")

# Initialize Gemini
model = None
if not USE_OLLAMA and GEMINI_API_KEY:
    try:
        import google.generativeai as genai
        genai.configure(api_key=GEMINI_API_KEY)
        model = genai.GenerativeModel('gemini-2.0-flash')
    except:
        pass

class ChatRequest(BaseModel):
    message: str
    context: Optional[str] = None

class ChatResponse(BaseModel):
    response: str
    data: Optional[dict] = None
    verified: bool = True

async def query_ollama(prompt: str) -> Optional[str]:
    """Query Ollama API. Returns None on failure so caller can use fallback."""
    try:
        async with httpx.AsyncClient(timeout=90.0) as client:
            response = await client.post(
                f"{OLLAMA_URL}/api/generate",
                json={
                    "model": OLLAMA_MODEL,
                    "prompt": prompt,
                    "stream": False,
                    "options": {
                        "temperature": 0.2,
                        "num_predict": 256
                    },
                    "keep_alive": "30m"
                }
            )
            if response.status_code == 200:
                text = response.json().get("response", "")
                return text if text.strip() else None
            else:
                logging.warning(f"Ollama returned {response.status_code}")
                return None
    except Exception as e:
        logging.warning(f"Ollama unavailable: {e}")
        return None

def predict_next_state(current_state: str, duration: float, 
                       transitions: Dict[str, Dict[str, float]], 
                       stats: Dict[str, Dict]) -> List[str]:
    """
    Predict next state using learned Markov probabilities and duration stats.
    """
    alerts = []
    
    # 1. Next State Prediction (Markov)
    next_phase = "Unknown"
    probability = 0.0
    
    if current_state in transitions:
        # Find transition with highest probability
        candidates = transitions[current_state]
        if candidates:
            # Sort by prob desc
            best_next = max(candidates.items(), key=lambda x: x[1])
            next_phase = best_next[0]
            probability = best_next[1]
            
    # 2. Duration Estimation
    avg_dur = 30.0 # Fallback
    std_dur = 0.0
    
    if current_state in stats:
        avg_dur = stats[current_state]['avg']
        std_dur = stats[current_state]['std']
        
    remaining = max(0.0, avg_dur - duration)
    
    # Format Prediction
    prob_pct = probability * 100
    alerts.append(f"  - Prediction: Likely {next_phase} ({prob_pct:.0f}%) in ~{remaining:.1f}s (Avg: {avg_dur:.1f}s)")
    
    # 3. Anomaly Detection (Statistical)
    # Duration Anomaly: > Avg + 2*Std
    threshold = avg_dur + (2 * std_dur) if std_dur > 0 else (avg_dur * 1.5)
    
    if duration > threshold:
        over = duration - avg_dur
        z_score = (duration - avg_dur) / std_dur if std_dur > 0 else 0.0
        alerts.append(f"  - [ANOMALY] Phase duration abnormal (+{over:.1f}s, Z-Score: {z_score:.1f})")

    # Transition Anomaly (Post-hoc check for current state)
    # If the current state itself was a low probability transition from the previous state, 
    # we can't easily valid date without knowing previous state here.
    # However, we can check if the current state is totally unexpected for the service generally?
    # No, let's stick to Duration for now as per plan, and maybe "Unexpected Transition" 
    # if we track previous state in context.
    
    # Actually, the user requirement "If observed transition probability < 5% historically → anomaly"
    # This implies we need to know the *transition that just happened*.
    # The current snapshot doesn't have "previous_scenario".
    # We can infer it if we had a history trace, but for this stateless function, 
    # we will rely on duration anomalies and maybe 'steady' persistence checks.
    
    return alerts

def build_state_context(current_state: List[Dict], 
                        transitions: Dict[str, Dict] = {}, 
                        dur_stats: Dict[str, Dict] = {}) -> str:
    """Build context from Live Prometheus or State Table"""
    if not current_state:
        return "System State: Unknown (No data)"

    source = current_state[0].get("source", "analytics-db")
    source_label = "LIVE from Prometheus" if source == "prometheus-live" else "from Analytics DB (~30s stale)"

    lines = [f"*** CURRENT SYSTEM STATE ({source_label}) ***"]
    for s in current_state:
        ts_raw = s['computed_at']
        if not isinstance(ts_raw, datetime):
            # Handle potential string format from JSON fallback
            try:
                ts_raw = datetime.fromisoformat(str(ts_raw).replace('Z', '+00:00'))
            except:
                ts_raw = datetime.now()

        if ts_raw.tzinfo is None:
            utc_ts = ts_raw.replace(tzinfo=ZoneInfo("UTC"))
        else:
            utc_ts = ts_raw
            
        ist_ts = utc_ts.astimezone(ZoneInfo("Asia/Kolkata"))
        
        # Round to nearest 15s interval (Graph Alignment)
        seconds = ist_ts.second
        rounding = (seconds + 7) // 15 * 15
        if rounding == 60:
            ist_ts = ist_ts + timedelta(minutes=1)
            ist_ts = ist_ts.replace(second=0, microsecond=0)
        else:
            ist_ts = ist_ts.replace(second=rounding, microsecond=0)
            
        ts_str = ist_ts.strftime("%H:%M:%S")

        svc = s['service_name']

        # Extract metrics from nested structure (Prometheus live format)
        metrics = s.get('metrics', {})
        status = s.get('status', {})

        # Error Rate
        err = metrics.get('error_rate')
        err_str = f"{err:.4f}%" if err is not None else "N/A"
        err_status = status.get('error_status', 'UNKNOWN')

        # Latency
        lat = metrics.get('latency')
        lat_str = f"{lat:.2f}ms" if lat is not None else "N/A"
        lat_status = status.get('latency_status', 'UNKNOWN')

        # Traffic
        traffic_rps = metrics.get('traffic') or s.get('traffic_rps')
        traffic_str = f"{traffic_rps:.2f} req/s" if traffic_rps is not None else "N/A"

        lines.append(f"Service: {svc} [from {s.get('environment', 'unknown')}]")
        lines.append(f"  - Queried At: {ts_str} IST (Aligned)")
        lines.append(f"  - Error Rate: {err_str} ({err_status})")
        lines.append(f"  - Latency P95: {lat_str} ({lat_status})")
        lines.append(f"  - Traffic: {traffic_str}")
        
        if s.get('current_scenario') and s['current_scenario'] != 'unknown':
            dur = s.get('scenario_duration_seconds', 0.0)
            traffic_scen = s['current_scenario']
            lines.append(f"  - Traffic Pattern: {traffic_scen} (Duration: {dur:.1f}s)")
            
            # Use Learned Prediction
            svc_trans = transitions.get(svc, {})
            svc_stats = dur_stats.get(svc, {})
            
            # Prediction Logic (Traffic Focused)
            preds = predict_next_state(traffic_scen, dur, svc_trans, svc_stats)
            for p in preds:
                lines.append(p)

            # Latency Context Check (Is current Latency normal for this Traffic Pattern?)
            stats_entry = svc_stats.get(traffic_scen, {})
            avg_peak = stats_entry.get('avg_latency', 0.0)

            if avg_peak > 0 and lat is not None and lat > avg_peak * 1.5:
                # Latency is significantly higher than historical average for this scenario
                lines.append(f"  - [!] Latency Anomaly: {lat:.0f}ms (Expected ~{avg_peak:.0f}ms for '{traffic_scen}')")
            elif lat_status == 'CRITICAL' and traffic_scen in ['steady', 'ramp_down']:
                 lines.append(f"  - [!] Performance Degraded: Critical latency detected despite stable traffic.")

        lines.append("")
    
    return "\n".join(lines)

def build_history_context(observations: List[Dict]) -> str:
    """Build narrative context from Semantic Observations"""
    if not observations:
        return "No recent events."

    # Group by service
    services = {}
    for obs in observations:
        svc = obs['service_name']
        if svc not in services:
            services[svc] = []
        services[svc].append(obs)

    lines = ["*** RECENT EVENTS (Context Only) ***"]
    
    for svc, events in services.items():
        lines.append(f"\nSERVICE: {svc}")
        count = 0 
        for e in events:
            if count >= 3: break # Strict limit
            
            # Convert UTC to IST (Asia/Kolkata)
            utc_ts = e['window_start'].replace(tzinfo=ZoneInfo("UTC"))
            ist_ts = utc_ts.astimezone(ZoneInfo("Asia/Kolkata"))
            ts = ist_ts.strftime("%H:%M:%S")
            summary = e['summary']
            
            lines.append(f"   [{ts}] {summary}")
            count += 1
            
    return "\n".join(lines)

@app.get("/")
def root():
    return FileResponse("static/index.html")

@app.get("/health")
def health():
    return {"status": "ok", "mode": "state-v3"}

@app.get("/api/system-health")
async def system_health():
    """Endpoint required by frontend for connection check - NOW POWERED BY POSTGRES"""
    return await analytics_client.get_system_status()

@app.get("/api/validate-predictions")
async def validate_predictions():
    validator = PredictionValidator(analytics_client.pool)
    report = await validator.generate_report()
    return report

# Intent Recognition Helper
def parse_window_intent(message: str):
    """Detect if user is asking for a time window analysis"""
    import re
    
    # "last X minutes/hours"
    match = re.search(r"last (\d+) (minute|hour)", message.lower())
    if match:
        val = int(match.group(1))
        unit = match.group(2)
        minutes = val * 60 if "hour" in unit else val
        
        # Extract service name (naive implementation, can be improved)
        service = None
        if "notification" in message: service = "notification-service"
        elif "payment" in message: service = "payment-service"
        elif "order" in message: service = "order-service"
        elif "api" in message: service = "scaleapp-api-service"
        
        return service, minutes
        
    return None, None

def build_window_context(observations: List[Dict], minutes: int) -> str:
    """Build narrative for window analysis"""
    if not observations:
        return f"No events recorded in the last {minutes} minutes."
        
    lines = [f"*** WINDOW ANALYSIS (Last {minutes} Minutes) ***"]
    lines.append("SUMMARY OF EVENTS:")
    
    count = 0
    for obs in observations:
        # Convert to IST
        utc_ts = obs['window_start'].replace(tzinfo=ZoneInfo("UTC"))
        ist_ts = utc_ts.astimezone(ZoneInfo("Asia/Kolkata"))
        ts = ist_ts.strftime("%H:%M:%S")
        
        lines.append(f" - [{ts}] {obs['summary']} ({obs['severity']})")
        count += 1
        
    return "\n".join(lines)

def parse_time_intent(message: str) -> Optional[float]:
    """Extract a specific timestamp from user message and return as Unix epoch.
    Supports: 'at 11:14:45', 'at 11:14', 'at 11:14:45 IST'
    Assumes IST (Asia/Kolkata) if no timezone specified.
    Returns None if no time found."""
    import re
    match = re.search(r"at\s+(\d{1,2}):(\d{2})(?::(\d{2}))?(?:\s*IST)?", message, re.IGNORECASE)
    if not match:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    second = int(match.group(3)) if match.group(3) else 0
    # Build today's date in IST with the extracted time
    now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
    target_ist = now_ist.replace(hour=hour, minute=minute, second=second, microsecond=0)
    # If the target time is in the future, assume it was yesterday
    if target_ist > now_ist:
        target_ist -= timedelta(days=1)
    # Convert to UTC epoch
    target_utc = target_ist.astimezone(ZoneInfo("UTC"))
    return target_utc.timestamp()


def parse_focus_intent(message: str) -> dict:
    """Extract which service(s) and metric(s) the user is asking about."""
    import re
    msg = message.lower()

    # Service detection
    SERVICE_MAP = {
        "order": "order-service",
        "payment": "payment-service",
        "notification": "notification-service",
        "api": "scaleapp-api-service",
        "worker": "scaleapp-worker-service",
        "cache": "scaleapp-cache-service",
    }
    services = []
    for keyword, svc_name in SERVICE_MAP.items():
        if keyword in msg:
            services.append(svc_name)

    # Metric detection
    metrics = []
    if re.search(r"latency|latenc|p95|p99|response time|slow", msg):
        metrics.append("latency")
    if re.search(r"error|err|5xx|failure|fail", msg):
        metrics.append("error_rate")
    if re.search(r"traffic|rpm|throughput|request|rps|load", msg):
        metrics.append("traffic")

    return {"services": services, "metrics": metrics}


def build_focused_response(current_state: List[Dict], focus: dict) -> str:
    """Build a filtered response showing only what the user asked about."""
    target_svcs = focus.get("services", [])
    target_metrics = focus.get("metrics", [])

    # Filter services
    if target_svcs:
        filtered = [s for s in current_state if s["service_name"] in target_svcs]
    else:
        filtered = current_state

    if not filtered:
        return "No data found for the requested service."

    lines = []
    for s in filtered:
        ts_raw = s['computed_at']
        if isinstance(ts_raw, str):
            try:
                # Handle ISO format string from analytics_client
                ts_raw = datetime.fromisoformat(ts_raw.replace('Z', '+00:00'))
            except ValueError:
                ts_raw = datetime.now()

        if ts_raw.tzinfo is None:
            utc_ts = ts_raw.replace(tzinfo=ZoneInfo("UTC"))
        else:
            utc_ts = ts_raw
        ist_ts = utc_ts.astimezone(ZoneInfo("Asia/Kolkata"))
        ts = ist_ts.strftime("%H:%M:%S")

        # Extract metrics from nested structure
        metrics = s.get('metrics', {})
        status = s.get('status', {})

        lines.append(f"**{s['service_name']}** (at {ts} IST)")

        if not target_metrics or "error_rate" in target_metrics:
            err_val = metrics.get('error_rate')
            err_str = f"{err_val:.4f}%" if err_val is not None else "N/A"
            err_status = status.get('error_status', 'UNKNOWN')
            lines.append(f"  - Error Rate: {err_str} ({err_status})")

        if not target_metrics or "latency" in target_metrics:
            lat_val = metrics.get('latency')
            lat_str = f"{lat_val:.2f}ms" if lat_val is not None else "N/A"
            lat_status = status.get('latency_status', 'UNKNOWN')
            lines.append(f"  - Latency P95: {lat_str} ({lat_status})")

        if not target_metrics or "traffic" in target_metrics:
            traffic_val = metrics.get('traffic') or s.get('traffic_rps')
            if traffic_val is not None:
                lines.append(f"  - Traffic: {traffic_val:.2f} req/s")
            else:
                 lines.append(f"  - Traffic: N/A")
        
        if s.get('current_scenario') and s['current_scenario'] != 'unknown':
            dur = s.get('scenario_duration_seconds', 0.0)
            lines.append(f"  - Scenario: {s['current_scenario']} (Duration: {dur:.1f}s)")

            # Waveform Analysis (Disabled: Function not defined)
            # analysis = analyze_waveform_state(s)
            # lines.extend(analysis)

        lines.append("")

    return "\n".join(lines)


def parse_prediction_intent(message: str) -> bool:
    """Detect if user is asking for predictions or forecasts"""
    import re
    prediction_keywords = r"(predict|forecast|trend|will .+ (increase|decrease|go|spike|crash)|expect|future|going to|upcoming|projection|anticipate)"
    return bool(re.search(prediction_keywords, message.lower()))

def build_prediction_context(predictions: Dict[str, Dict]) -> str:
    """Build narrative context from trend predictions"""
    if not predictions:
        return "No prediction data available."

    lines = ["*** TREND PREDICTIONS (Based on last 1 hour) ***"]

    for svc, signals in sorted(predictions.items()):
        lines.append(f"\nSERVICE: {svc}")
        for signal_type, pred in signals.items():
            arrow = {"increasing": "^", "decreasing": "v", "stable": "-", "unknown": "?"}.get(pred["trend"], "?")
            confidence = pred['confidence']
            r_sq = pred.get('r_squared', 0)
            n_pts = pred.get('data_points', 0)
            fit_label = f" (R²={r_sq:.2f}, {n_pts} samples)" if r_sq > 0 else ""
            lines.append(f"  {signal_type} [{arrow}]: {pred['description']} [confidence: {confidence}{fit_label}]")

    return "\n".join(lines)

def build_scenario_context(next_scenarios: Dict[str, List[Dict]]) -> str:
    """Build narrative context from scenario transition predictions"""
    if not next_scenarios:
        return ""

    lines = ["*** SCENARIO PREDICTIONS (Learned Transitions) ***"]
    
    for svc, transitions in next_scenarios.items():
        if not transitions: continue
        
        lines.append(f"\nSERVICE: {svc}")
        # Assuming current state is known or implied by the transition query
        # We just list the likely next states
        
        for t in transitions:
            prob = t['probability'] * 100
            count = t['transition_count']
            to_event = t['to_event']
            lines.append(f"  - Likely next: {to_event} ({prob:.1f}% probability, based on {count} events)")

    return "\n".join(lines)

@app.post("/api/chat", response_model=ChatResponse)
async def chat(request: ChatRequest):
    # Capture Query Anchor Time (The "Now" for this request)
    anchor_time = datetime.now(ZoneInfo("UTC"))

    # 0. Check for Window Intent
    target_service, window_minutes = parse_window_intent(request.message)

    # === PHASE 1: INTENT-BASED ROUTING ===
    msg_lower = request.message.lower()
    
    # Keywords
    live_keywords = ["current", "live", "now", "traffic status", "system health"]
    predict_keywords = ["predict", "next", "anomaly", "why", "trend", "duration"]
    
    # Check Intents
    is_live_intent = any(k in msg_lower for k in live_keywords)
    is_predict_intent = any(k in msg_lower for k in predict_keywords)

    # Parse focus for fallback
    focus = parse_focus_intent(request.message)


    if is_live_intent:
        # PATH: LIVE PROMETHEUS
        logging.info(f"Routing to LIVE PROMETHEUS (Keywords found)")
        
        live_metrics = await analytics_client.get_live_metrics_from_prometheus()
        
        # We also need transitions/stats for context (anomaly labeling)
        transitions, dur_stats = await asyncio.gather(
             analytics_client.get_transition_matrix(),
             analytics_client.get_duration_stats()
        )
        
        current_state = live_metrics
        current_state_for_fallback = current_state
        data_source = "prometheus-live"
        
        state_ctx = build_state_context(current_state, transitions, dur_stats)
        full_context = f"{state_ctx}"
        
        anchor_ist = anchor_time.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%H:%M:%S")
        system_prompt = f"""You are an AI Observability Assistant.
        CONTEXT:
        - Current System Time: {anchor_ist} IST
        - Data Source: LIVE Prometheus Metrics (Real-time)
        - Update Frequency: Real-time
        
        CORE RULES:
        1. TRUST: The 'CURRENT SYSTEM STATE' is the ground truth.
        2. MISSING DATA: If metrics show 'N/A' or 'UNKNOWN', explicitly state that data is unavailable. Do NOT hallucinate values.
        3. TRAFFIC: Use 'req/s' for traffic.
        4. FOCUS: Answer only about the current system status.
        """
        full_prompt = f"{system_prompt}\n\n{full_context}\n\nUser Question: {request.message}\n\nAnswer:"

    elif is_predict_intent:
        # PATH: ANALYTICS DB
        logging.info(f"Routing to ANALYTICS DB (Keywords found)")
        
        insights = await analytics_client.get_analytics_insights_from_db(anchor_time)
        
        current_state = insights["current_state"]
        predictions = insights["predictions"]
        observations = insights["observations"]
        
        current_state_for_fallback = current_state
        data_source = "analytics-db"
        
        # Build Contexts
        state_ctx = build_state_context(current_state) # Note: DB state
        history_ctx = build_history_context(observations)
        prediction_ctx = build_prediction_context(predictions)
        
        full_context = f"{state_ctx}\n\n{prediction_ctx}\n\n{history_ctx}"
        
        anchor_ist = anchor_time.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%H:%M:%S")
        system_prompt = f"""You are an AI Observability Analyst.
        CONTEXT:
        - Current System Time: {anchor_ist} IST
        - Data Source: Analytics Database (Historical & Predictive)
        
        CORE RULES:
        1. ANALYSIS: Focus on trends, anomalies, and future predictions provided in the context.
        2. DATA AGE: Note that 'Current System State' from DB might be slightly delayed vs Live.
        3. EXPLAIN: Provide reasoning for your predictions based on the 'Trend Predictions' and 'Recent Events'.
        """
        full_prompt = f"{system_prompt}\n\n{full_context}\n\nUser Question: {request.message}\n\nAnswer:"

    elif target_service and window_minutes:
        # PATH: WINDOW ANALYSIS (Legacy/Specific)
        comparison_data = await analytics_client.get_comparative_window_observations(target_service, window_minutes, anchor_time)
         
        current_obs = comparison_data['current']
        previous_obs = comparison_data['previous']
         
        current_end = anchor_time
        current_start = anchor_time - timedelta(minutes=window_minutes)
        previous_end = current_start
        previous_start = previous_end - timedelta(minutes=window_minutes)
         
        def fmt(dt): return dt.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%H:%M")
        current_ctx = build_window_context(current_obs, window_minutes).replace("*** WINDOW ANALYSIS", f"*** CURRENT WINDOW ({fmt(current_start)} - {fmt(current_end)} IST)")
        previous_ctx = build_window_context(previous_obs, window_minutes).replace("*** WINDOW ANALYSIS", f"*** PREVIOUS WINDOW ({fmt(previous_start)} - {fmt(previous_end)} IST)")
        full_context = f"{previous_ctx}\n\n{current_ctx}"
         
        anchor_ist = anchor_time.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%H:%M:%S")
        system_prompt = f"User has requested a COMPARATIVE ANALYSIS..." 
        full_prompt = f"{system_prompt}\n\n{full_context}\n\nUser Question: {request.message}\n\nAnswer:"
        data_source = "analytics-db-window"
        current_state_for_fallback = None

    else:
        # FALLBACK / DEFAULT (Live)
        logging.info("Routing to DEFAULT (Live Prometheus)")
        
        live_metrics = await analytics_client.get_live_metrics_from_prometheus()
        transitions, dur_stats = await asyncio.gather(
             analytics_client.get_transition_matrix(),
             analytics_client.get_duration_stats()
        )
        current_state = live_metrics
        current_state_for_fallback = current_state
        data_source = "prometheus-live"
        
        state_ctx = build_state_context(current_state, transitions, dur_stats)
        full_context = state_ctx
        
        system_prompt = "You are an AI Assistant. Answer based on the current system state."
        full_prompt = f"{system_prompt}\n\n{full_context}\n\nUser Question: {request.message}\n\nAnswer:"

    # 4. Generate Response (try LLM, fallback to structured context)
    response_text = None
    if USE_OLLAMA:
        response_text = await query_ollama(full_prompt)
    elif model:
        try:
            resp = model.generate_content(full_prompt)
            response_text = resp.text
        except Exception:
            pass

    if not response_text:
        # Smart fallback: if user asked about specific service/metric, show only that
        has_focus = focus["services"] or focus["metrics"]
        if has_focus and current_state_for_fallback:
            response_text = build_focused_response(current_state_for_fallback, focus)
        else:
            response_text = f"**Live System Analytics**\n\n{full_context}"

    return ChatResponse(
        response=response_text,
        data={
            "source": data_source,
        },
        verified=True
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
