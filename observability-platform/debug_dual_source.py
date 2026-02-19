import asyncio
import os
import sys
from datetime import datetime

# Adjust path to import analytics_client
sys.path.append(os.path.join(os.getcwd(), 'apps/ai-assistant'))
from analytics_client import AnalyticsClient

# Mock Environment for local execution (pointing to localhost ports)
# Using single Prometheus at port 9090 (consolidated)
# Docker Compose:
# prometheus: 9090:9090

# Let's assume I run this via `docker exec`.

async def debug_dual_source():
    print("--- Debugging Single-Prometheus Querying ---")
    
    # Initialize Client (Env vars will be set by docker exec)
    client = AnalyticsClient()
    
    print(f"Prometheus: {client.prometheus_url}")
    
    print("\n--- Fetching Live Metrics (Single Source) ---")
    results = await client.get_live_metrics()
    
    print(f"\nTotal Services Found: {len(results)}")
    
    for res in results:
        svc = res['service_name']
        metrics = res['metrics']
        source = res.get('source', 'unknown')
        print(f"\nService: {svc}")
        print(f"  Source: {source}")
        print(f"  Traffic: {metrics.get('traffic')} req/s")
        print(f"  Latency: {metrics.get('latency')} ms")
        print(f"  Error Rate: {metrics.get('error_rate')} %")
        
        # Validation checks
        if metrics.get('traffic') is None:
             print("  [WARN] Traffic is None (Missing data?)")
        else:
             print(f"  [OK] Valid Traffic: {metrics.get('traffic')}")

        if metrics.get('latency') is not None:
             print(f"  [OK] Valid Latency: {metrics.get('latency')}")
        
        if "scaleapp" in svc:
             if metrics.get('traffic', 0) > 0:
                 print("  [PASS] ScaleApp Service has traffic with NEW Metric!")
             else:
                 print("  [FAIL] ScaleApp Service has NO traffic.")

if __name__ == "__main__":
    asyncio.run(debug_dual_source())
