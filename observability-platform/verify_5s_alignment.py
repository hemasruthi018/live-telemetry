import asyncio
import time
import httpx
from analytics_client import AnalyticsClient
from datetime import datetime

# Configuration
PROMETHEUS_URL = "http://prometheus:9090"

async def get_prometheus_irate(url, query, time_ts):
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{url}/api/v1/query", params={"query": query, "time": str(time_ts)})
        data = resp.json()
        if data["status"] != "success":
             print(f"Error form Prom {url}: {data}")
             return {}
        result = data["data"]["result"]
        if not result:
             print(f"Empty from {url} at {time_ts}")
             # print(f"Raw: {data}") 
        return {r["metric"]["service_name"]: float(r["value"][1]) for r in result if "service_name" in r["metric"]}

async def main():
    print("--- Verifying 5s Metric Alignment ---")
    
    # 1. Initialize AnalyticsClient
    client = AnalyticsClient()
    
    # 2. Pick a timestamp aligned to 5s
    now = time.time()
    aligned_now = int(now) - (int(now) % 5)
    print(f"Timestamp: {aligned_now} ({datetime.fromtimestamp(aligned_now)})")
    
    # 3. Get AI Assistant Metrics
    print("Fetching AI Metrics...")
    # Mocking MAIN_PROM_SERVICES and SCALE_PROM_SERVICES for the test if needed, 
    # but the client should auto-discover or have them hardcoded.
    # We'll just call get_live_metrics passing the aligned time (simulating 'current' intent)
    # The client.get_live_metrics now accepts eval_time.
    
    # Wait! The updated analytics_client.py splits logic:
    # "if eval_time: aligned_now = int(eval_time)"
    # PRO TIP: The client is designed to snap to 5s if we don't pass eval_time?
    # Let's pass eval_time to be sure we are comparing exact same second.
    
    ai_metrics = await client.get_live_metrics(eval_time=aligned_now)
    
    # 4. Get Direct Prometheus Metrics (Golden Truth)
    print("Fetching Prometheus Direct Metrics...")
    traffic_query_Traffic = 'sum by (service_name) (irate(otel_http_server_duration_milliseconds_count[15s]))'
    
    # Analyze AI results
    # ai_metrics is a list of dicts: [{service_name, traffic, ...}, ...]
    ai_traffic_map = {}
    ai_timestamp = None
    
    for m in ai_metrics:
        # Handle None explicitly
        val = m.get('traffic_rps')
        if val is None: val = 0.0
        ai_traffic_map[m['service_name']] = val
        ai_timestamp = m.get('computed_at')

    print(f"AI used timestamp: {ai_timestamp}")
    
    # Parse AI timestamp back to unix for direct query
    if ai_timestamp:
        # ISO format: 2026-02-18T10:14:00
        dt = datetime.fromisoformat(ai_timestamp)
        query_ts = int(dt.timestamp())
        print(f"Using timestamp {query_ts} for direct query")
    else:
        query_ts = aligned_now
        
    direct_traffic = await get_prometheus_irate(PROMETHEUS_URL, traffic_query_Traffic, query_ts)
    
    if not direct_traffic:
        print("DEBUG: Direct query returned empty results. Response check needed inside get_prometheus_irate.")
    
    all_services = set(ai_traffic_map.keys()) | set(direct_traffic.keys())
    
    for svc in sorted(all_services):
        ai_val = ai_traffic_map.get(svc, 0.0)
        prom_val = direct_traffic.get(svc, 0.0)
        
        # Comparison with slight tolerance for float math
        match = abs(ai_val - prom_val) < 0.0001
        status = "[PASS]" if match else "[FAIL]"
        
        print(f"{svc:<25} | {ai_val:<12.5f} | {prom_val:<12.5f} | {status}")

if __name__ == "__main__":
    asyncio.run(main())
