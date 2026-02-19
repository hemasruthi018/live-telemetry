import asyncio
import math
import random
import logging
import httpx
from datetime import datetime
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger("traffic-generator")

# ============================================================
# CONFIGURATION & DETERMINISTIC LOGIC
# ============================================================

TRAFFIC_MODE = "waveform_validation"


TRANSITIONS = {
    "steady": {
        "ramp": 0.9,
        "burst": 0.1
    },
    "ramp": {
        "spike": 0.9,
        "steady": 0.1
    },
    "spike": {
        "steady": 0.9,
        "burst": 0.1
    },
    "burst": {
        "steady": 0.8,
        "ramp": 0.2
    }
}

DURATION_RANGES = {
    "steady": (60, 90),
    "ramp": (60, 120),
    "spike": (20, 40),
    "burst": (30, 60)
}

# ============================================================
# SERVICE DEFINITIONS
# ============================================================

SERVICES = [
    {
        "name": "order-service",
        "url": "http://order-service:8001/orders",
        "payload": lambda: {
            "item": random.choice(["laptop", "phone", "tablet", "headphones", "keyboard", "mouse", "monitor", "webcam"]),
            "quantity": random.randint(1, 5),
            "customer_id": f"customer-{random.randint(1000, 9999)}"
        }
    },
    {
        "name": "payment-service",
        "url": "http://payment-service:8002/payments",
        "payload": lambda: {
            "order_id": f"order-{random.randint(10000, 99999)}",
            "amount": round(random.uniform(10.0, 500.0), 2),
            "currency": random.choice(["USD", "EUR", "GBP"]),
            "customer_id": f"customer-{random.randint(1000, 9999)}"
        }
    },
    {
        "name": "notification-service",
        "url": "http://notification-service:8003/notify",
        "payload": lambda: {
            "type": random.choice(["payment_confirmation", "order_update", "alert", "reminder"]),
            "recipient": f"user-{random.randint(1000, 9999)}",
            "message": f"Automated notification at {datetime.now().isoformat()}"
        }
    },
    {
        "name": "scaleapp-api-service",
        "url": "http://scaleapp-api-service:8004/api/requests",
        "payload": lambda: {
            "action": random.choice(["process", "audit", "validate", "transform"]),
            "data": f"payload-{random.randint(10000, 99999)}"
        }
    },
    {
        "name": "scaleapp-worker-service",
        "url": "http://scaleapp-worker-service:8005/jobs",
        "payload": lambda: {
            "job_type": random.choice(["data_processing", "report_generation", "cleanup", "sync"]),
            "payload": f"job-{random.randint(10000, 99999)}"
        }
    },
    {
        "name": "scaleapp-cache-service",
        "url": "http://scaleapp-cache-service:8006/cache",
        "payload": lambda: {
            "key": f"key-{random.randint(1, 200)}",
            "value": f"value-{random.random():.6f}"
        }
    },
]

# ============================================================
# SCENARIO ENGINE
# Each scenario defines a traffic shape over time that creates
# detectable trends for the prediction system to pick up.
# ============================================================

# A scenario is a list of phases. Each phase has:
#   duration_s: how long it lasts
#   rps: requests per second (across all services)
#   target_services: which services to hit (None = all)
#   label: human-readable name

SCENARIOS = [
    {
        "name": "ramp",
        "description": "Traffic slowly increases over time, creating an upward trend",
        "phases": [
            {"duration_s": 120, "rps": 1.0, "target_services": None, "label": "baseline"},
            {"duration_s": 120, "rps": 2.0, "target_services": None, "label": "warming_up"},
            {"duration_s": 120, "rps": 4.0, "target_services": None, "label": "increasing"},
            {"duration_s": 120, "rps": 6.0, "target_services": None, "label": "high_load"},
            {"duration_s": 120, "rps": 8.0, "target_services": None, "label": "peak"},
        ]
    },
    {
        "name": "spike",
        "description": "Normal traffic -> sudden spike -> gradual recovery",
        "phases": [
            {"duration_s": 180, "rps": 2.0, "target_services": None, "label": "normal"},
            {"duration_s": 60,  "rps": 12.0, "target_services": None, "label": "SPIKE"},
            {"duration_s": 60,  "rps": 8.0, "target_services": None, "label": "cooling_down"},
            {"duration_s": 120, "rps": 4.0, "target_services": None, "label": "recovering"},
            {"duration_s": 180, "rps": 2.0, "target_services": None, "label": "recovered"},
        ]
    },
    {
        "name": "burst",
        "description": "Payment service gets hammered while others stay normal",
        "phases": [
            {"duration_s": 120, "rps": 2.0, "target_services": None, "label": "normal_all"},
            {"duration_s": 60,  "rps": 3.0, "target_services": ["payment-service"], "label": "payment_pressure_1"},
            {"duration_s": 60,  "rps": 5.0, "target_services": ["payment-service"], "label": "payment_pressure_2"},
            {"duration_s": 60,  "rps": 8.0, "target_services": ["payment-service"], "label": "payment_overload"},
            {"duration_s": 60,  "rps": 10.0, "target_services": ["payment-service"], "label": "payment_critical"},
            {"duration_s": 120, "rps": 3.0, "target_services": ["payment-service"], "label": "payment_recovering"},
            {"duration_s": 120, "rps": 2.0, "target_services": None, "label": "back_to_normal"},
        ]
    },
    {
        "name": "cascade_failure",
        "description": "API overload cascades to worker then cache",
        "phases": [
            {"duration_s": 120, "rps": 2.0, "target_services": None, "label": "stable"},
            {"duration_s": 90,  "rps": 6.0, "target_services": ["scaleapp-api-service"], "label": "api_pressure"},
            {"duration_s": 90,  "rps": 8.0, "target_services": ["scaleapp-api-service", "scaleapp-worker-service"], "label": "api+worker_pressure"},
            {"duration_s": 90,  "rps": 10.0, "target_services": ["scaleapp-api-service", "scaleapp-worker-service", "scaleapp-cache-service"], "label": "full_cascade"},
            {"duration_s": 120, "rps": 4.0, "target_services": None, "label": "recovery_phase"},
            {"duration_s": 90,  "rps": 2.0, "target_services": None, "label": "stabilized"},
        ]
    },
    {
        "name": "steady",
        "description": "Consistent medium traffic - establishes a stable baseline",
        "phases": [
            {"duration_s": 300, "rps": 3.0, "target_services": None, "label": "steady"},
            {"duration_s": 300, "rps": 3.5, "target_services": None, "label": "steady_slight_increase"},
        ]
    },
    {
        "name": "wave_pattern",
        "description": "Sinusoidal traffic creating repeating peaks and valleys",
        "phases": [
            {"duration_s": 90, "rps": 2.0, "target_services": None, "label": "valley_1"},
            {"duration_s": 90, "rps": 5.0, "target_services": None, "label": "rising_1"},
            {"duration_s": 90, "rps": 8.0, "target_services": None, "label": "peak_1"},
            {"duration_s": 90, "rps": 5.0, "target_services": None, "label": "falling_1"},
            {"duration_s": 90, "rps": 2.0, "target_services": None, "label": "valley_2"},
            {"duration_s": 90, "rps": 5.0, "target_services": None, "label": "rising_2"},
            {"duration_s": 90, "rps": 8.0, "target_services": None, "label": "peak_2"},
            {"duration_s": 90, "rps": 5.0, "target_services": None, "label": "falling_2"},
        ]
    },
]

# Weighted selection: favor scenarios that create clear trends
SCENARIO_WEIGHTS = [
    20,  # gradual_ramp_up — common, creates clear upward trend
    15,  # spike_and_recover — creates spike + recovery pattern
    15,  # payment_degradation — single-service degradation
    10,  # cascade_failure — multi-service cascade
    15,  # steady_state — baseline for "stable" predictions
    15,  # gradual_decline — clear downward trend
    10,  # wave_pattern — cyclical pattern
]


async def send_request(client: httpx.AsyncClient, service: dict):
    try:
        payload = service["payload"]()
        resp = await client.post(service["url"], json=payload, timeout=10.0)
        logger.debug(f"{service['name']} -> {resp.status_code}")
    except Exception as e:
        logger.warning(f"{service['name']} -> ERROR: {e}")


def get_services_for_phase(phase: dict) -> list:
    """Get the list of service configs to target for this phase."""
    target_names = phase.get("target_services")
    if target_names is None:
        return SERVICES
    return [s for s in SERVICES if s["name"] in target_names]


async def run_phase(client: httpx.AsyncClient, phase: dict, scenario_name: str):
    """
    Run a single phase: send requests at the specified RPS for the duration.
    Adds +-20% jitter to RPS to avoid perfectly uniform traffic.
    """
    duration = phase["duration_s"]
    base_rps = phase["rps"]
    label = phase["label"]
    targets = get_services_for_phase(phase)

    if not targets:
        logger.warning(f"Phase '{label}' has no matching services, skipping")
        await asyncio.sleep(duration)
        return

    logger.info(f"[{scenario_name}] Phase: {label} | RPS: {base_rps} | Duration: {duration}s | Targets: {[t['name'] for t in targets]}")

    elapsed = 0.0
    cycle = 0
    while elapsed < duration:
        # Add jitter: +-20% variation around base RPS
        jitter = random.uniform(0.8, 1.2)
        current_rps = base_rps * jitter

        # Calculate how many requests to send and sleep time
        # At low RPS, send 1 request with longer sleep
        # At high RPS, send batch with shorter sleep
        if current_rps <= 1.0:
            batch_size = 1
            sleep_time = 1.0 / max(current_rps, 0.1)
        else:
            batch_size = max(1, int(current_rps))
            sleep_time = 1.0

        # Pick targets for this batch (round-robin with some randomness)
        batch_targets = []
        for _ in range(batch_size):
            batch_targets.append(random.choice(targets))

        # Also send a low baseline to non-targeted services (1 req per cycle)
        # so they still show up in metrics
        if phase.get("target_services") is not None:
            non_targets = [s for s in SERVICES if s["name"] not in phase["target_services"]]
            if non_targets and random.random() < 0.3:  # 30% chance each cycle
                batch_targets.append(random.choice(non_targets))

        tasks = [send_request(client, svc) for svc in batch_targets]
        await asyncio.gather(*tasks)

        await asyncio.sleep(sleep_time)
        elapsed += sleep_time
        cycle += 1

        if cycle % 30 == 0:
            logger.info(f"  [{label}] {elapsed:.0f}s / {duration}s | effective_rps={current_rps:.1f}")


async def run_deterministic_phase(client: httpx.AsyncClient, duration: int, start_rps: float, end_rps: float, label: str):
    """
    Run a deterministic phase with optional linear ramp.
    No randomness in target selection (Round Robin).
    No jitter in RPS.
    """
    logger.info(f"[Waveform] Phase: {label} | RPS: {start_rps} -> {end_rps} | Duration: {duration}s")
    
    start_time = datetime.now()
    start_time_epoch = start_time.timestamp()
    elapsed = 0.0
    
    # Deterministic service iterator
    import itertools
    service_cycle = itertools.cycle(SERVICES)
    
    while elapsed < duration:
        now = datetime.now().timestamp()
        elapsed = now - start_time_epoch
        if elapsed >= duration: 
            break
        
        # Calculate current instantaneous RPS
        if duration > 0:
            progress = elapsed / duration
            current_rps = start_rps + (end_rps - start_rps) * progress
        else:
            current_rps = start_rps
            
        if current_rps < 0.1: current_rps = 0.1
        
        # Calculate Sleep Time (1 cycle = 1 batch)
        # We process request emission in small time slices (e.g. 100ms) or per-request sleep?
        # Per-request sleep is simpler for maintaining rate.
        
        sleep_time = 1.0 / current_rps
        
        # Select next service deterministically
        svc = next(service_cycle)
        
        # Fire request
        asyncio.create_task(send_request(client, svc))
        
        await asyncio.sleep(sleep_time)

async def run_waveform_cycle(client: httpx.AsyncClient):
    """
    Execute one full 120s waveform cycle:
    0-30s:   STEADY (2 req/s)
    30-60s:  RAMP UP (2 -> 20 req/s)
    60-70s:  PEAK (20 req/s)
    70-100s: RAMP DOWN (20 -> 2 req/s)
    100-120s: STEADY (2 req/s)
    """
    logger.info("="*60)
    logger.info("STARTING WAVEFORM CYCLE (120s)")
    logger.info("="*60)
    
    # 1. STEADY: 0-30s (30s)
    await run_deterministic_phase(client, 30, 2.0, 2.0, "STEADY (0-30s)")
    
    # 2. RAMP UP: 30-60s (30s)
    await run_deterministic_phase(client, 30, 2.0, 20.0, "RAMP_UP (30-60s)")
    
    # 3. PEAK: 60-70s (10s)
    await run_deterministic_phase(client, 10, 20.0, 20.0, "PEAK (60-70s)")
    
    # 4. RAMP DOWN: 70-100s (30s)
    await run_deterministic_phase(client, 30, 20.0, 2.0, "RAMP_DOWN (70-100s)")
    
    # 5. STEADY: 100-120s (20s)
    await run_deterministic_phase(client, 20, 2.0, 2.0, "STEADY (100-120s)")
    
    logger.info("Cycle Complete.")

async def traffic_loop():
    logger.info("Traffic generator starting. Waiting 20s for services to be ready...")
    await asyncio.sleep(20)

    # Allow overriding mode via env var, default to deterministic as requested
    mode = "waveform_validation"

    logger.info(f"Traffic Mode: {mode}")
    
    # Validation Mode Check
    if mode == "waveform_validation":
        logger.info("ENTERING WAVEFORM VALIDATION MODE")
        logger.info("Pattern: Steady -> Ramp -> Peak -> RampDown -> Steady")
        logger.info("Cycle: 120s | No Randomness")
        async with httpx.AsyncClient(timeout=5.0) as client:
            while True:
                await run_waveform_cycle(client)
        return

    # EXISTING MODES (Deterministic / Random)
    current_scenario_name = "steady"
    # Ensure starting in a valid state for deterministic loop
    if mode == "deterministic" and current_scenario_name not in TRANSITIONS:
        current_scenario_name = "steady"

    async with httpx.AsyncClient() as client:
        while True:
            scenario = None

            if mode == "deterministic":
                # 1. Determine next scenario based on transition matrix
                probs = TRANSITIONS.get(current_scenario_name, {})
                if not probs:
                     # Fallback if state not found
                     logger.warning(f"State '{current_scenario_name}' not found in TRANSITIONS. Resetting to 'steady'.")
                     current_scenario_name = "steady"
                     probs = TRANSITIONS.get("steady")

                candidates = list(probs.keys())
                weights = list(probs.values())
                
                next_scenario_name = random.choices(candidates, weights=weights, k=1)[0]
                
                logger.info(f"Switching from {current_scenario_name} -> {next_scenario_name} (90% deterministic path)")
                current_scenario_name = next_scenario_name

                # 2. Find config and adjust duration
                base_config = next((s for s in SCENARIOS if s["name"] == current_scenario_name), None)
                if not base_config:
                    logger.error(f"Scenario configuration for '{current_scenario_name}' not found!")
                    continue

                # Clone to avoid mutating global state endlessly
                scenario = {
                    "name": base_config["name"],
                    "description": base_config["description"],
                    "phases": [p.copy() for p in base_config["phases"]]
                }
                
                # 3. Apply duration range
                min_d, max_d = DURATION_RANGES.get(current_scenario_name, (60, 120))
                target_duration = random.randint(min_d, max_d)
                logger.info(f"Duration: {target_duration} seconds")

                # Scale phases to fit total duration
                original_total = sum(p["duration_s"] for p in scenario["phases"])
                if original_total > 0:
                    scale_factor = target_duration / original_total
                    for p in scenario["phases"]:
                        p["duration_s"] = max(1, int(p["duration_s"] * scale_factor))
                
            else:
                # Random mode (original behavior)
                scenario = random.choices(SCENARIOS, weights=SCENARIO_WEIGHTS, k=1)[0]
                
            # Execute
            total_duration = sum(p["duration_s"] for p in scenario["phases"])
            logger.info(f"")
            logger.info(f"{'='*60}")
            logger.info(f"SCENARIO: {scenario['name']}")
            logger.info(f"  {scenario['description']}")
            logger.info(f"  Total duration: {total_duration}s ({total_duration/60:.1f} min)")
            logger.info(f"  Phases: {len(scenario['phases'])}")
            logger.info(f"{'='*60}")

            for phase in scenario["phases"]:
                await run_phase(client, phase, scenario["name"])

            logger.info(f"Scenario '{scenario['name']}' completed.")

            # Brief pause between scenarios
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(traffic_loop())
