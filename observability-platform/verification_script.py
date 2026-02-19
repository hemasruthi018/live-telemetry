import time
import requests
import datetime

# Configuration
PROM_URL = "http://localhost:9090"
SERVICE = "payment-service"

def verify_phases():
    print(f"--- PHASE 3: Timestamp Alignment Verification ---")
    now_raw = int(time.time())
    step_seconds = 5
    now_ts = now_raw - (now_raw % step_seconds)
    start_ts = now_ts - 60
    
    print(f"AI Calculated Start: {start_ts} ({datetime.datetime.fromtimestamp(start_ts)})")
    print(f"AI Calculated End:   {now_ts} ({datetime.datetime.fromtimestamp(now_ts)})")
    
    # Run AI-like Query
    query = 'sum by (service_name) (rate(otel_http_server_request_duration_seconds_count[1m]))'
    params = {
        "query": query,
        "start": start_ts,
        "end": now_ts,
        "step": "5s"
    }
    
    try:
        resp = requests.get(f"{PROM_URL}/api/v1/query_range", params=params)
        data = resp.json()
        if data['status'] == 'success':
            results = data['data']['result']
            for r in results:
                if r['metric'].get('service_name') == SERVICE:
                    values = r['values']
                    last_point = values[-1]
                    last_ts = float(last_point[0])
                    last_val = float(last_point[1])
                    print(f"Last Datapoint TS:   {last_ts} ({datetime.datetime.fromtimestamp(last_ts)})")
                    print(f"Last Datapoint Val:  {last_val}")
                    
                    if last_ts == now_ts:
                        print("✅ Timestamps ALIGNED")
                    else:
                        print(f"❌ Timestamp MISMATCH (Diff: {now_ts - last_ts}s)")
        else:
            print("Query Failed")
    except Exception as e:
        print(f"Error: {e}")

    print(f"\n--- PHASE 4: Counter Reset Check ---")
    # Check for resets in last 10m
    reset_query = f'increase(otel_http_server_request_duration_seconds_count{{service_name="{SERVICE}"}}[10m])'
    # If increase is negative, it's a reset (but increase() handles resets, so check raw resets)
    # Actually, verify if any resets happened by checking changes(process_start_time_seconds[10m]) if available, 
    # or just looking for raw counter drops. Ideally standard changes() on a counter.
    # Let's use `resets()` function if strictly needed, or just check if raw value dropped.
    # Simple check: `resets(otel_http_server_request_duration_seconds_count{service_name="payment-service"}[10m])`
    reset_check_query = f'resets(otel_http_server_request_duration_seconds_count{{service_name="{SERVICE}"}}[10m])'
    
    try:
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": reset_check_query})
        data = resp.json()
        if data['status'] == 'success':
            results = data['data']['result']
            total_resets = 0
            for r in results:
                total_resets += float(r['value'][1])
            
            if total_resets > 0:
                print(f"⚠️  Counter RESETS detected: {total_resets}")
            else:
                print("✅ No counter resets detected in last 10m")
    except Exception as e:
        print(f"Error: {e}")

    print(f"\n--- PHASE 5: Multi-Series / Instance Skew Check ---")
    skew_query = f'rate(otel_http_server_request_duration_seconds_count{{service_name="{SERVICE}"}}[1m])'
    try:
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": skew_query})
        data = resp.json()
        if data['status'] == 'success':
            results = data['data']['result']
            print(f"Found {len(results)} series for {SERVICE}")
            total_rate = 0
            for r in results:
                instance = r['metric'].get('instance', 'unknown')
                val = float(r['value'][1])
                print(f" - Instance {instance}: {val}")
                total_rate += val
            print(f"Sum of instances: {total_rate}")
            
            # Compare with grouped
            grouped_query = f'sum by (service_name) (rate(otel_http_server_request_duration_seconds_count{{service_name="{SERVICE}"}}[1m]))'
            resp_g = requests.get(f"{PROM_URL}/api/v1/query", params={"query": grouped_query})
            data_g = resp_g.json()
            if data_g['data']['result']:
                grouped_val = float(data_g['data']['result'][0]['value'][1])
                print(f"Grouped Query Val: {grouped_val}")
                if abs(total_rate - grouped_val) > 0.001:
                     print(f"⚠️  Aggregation Skew Detected!")
                else:
                     print(f"✅ Aggregation Matches Sum of Parts")
    except Exception as e:
        print(f"Error: {e}")

    print(f"\n--- DEBUG: Metric Existence Check ---")
    # Check if ANY service has this metric
    debug_query = 'count by (service_name) (otel_http_server_request_duration_seconds_count)'
    try:
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": debug_query})
        data = resp.json()
        if data['status'] == 'success':
            print("Services with 'seconds_count':")
            for r in data['data']['result']:
                 print(f" - {r['metric'].get('service_name')}: {r['value'][1]}")
        else:
            print("Debug Query 1 Failed")
            
        # Check Fallback Metric
        debug_query_2 = 'count by (service_name) (otel_http_server_duration_milliseconds_count)'
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": debug_query_2})
        data = resp.json()
        if data['status'] == 'success':
            print("Services with 'milliseconds_count':")
            for r in data['data']['result']:
                 print(f" - {r['metric'].get('service_name')}: {r['value'][1]}")

        # Check UP status - List ALL jobs
        up_query = 'up'
        resp = requests.get(f"{PROM_URL}/api/v1/query", params={"query": up_query})
        data = resp.json()
        if data['status'] == 'success':
            print("\n--- DEBUG: All UP Jobs ---")
            jobs = set()
            for r in data['data']['result']:
                jobs.add(r['metric'].get('job'))
            print(f"Jobs: {jobs}")
            
    except Exception as e:
        print(f"Debug Error: {e}")

    print(f"\n--- PHASE 6: Fallback Metric Validation ---")
    # Calculate Rate using Fallback Metric
    # sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[1m]))
    fallback_query = f'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count{{service_name="{SERVICE}"}}[1m]))'
    params = {
        "query": fallback_query,
        "start": start_ts,
        "end": now_ts,
        "step": "5s"
    }
    try:
        resp = requests.get(f"{PROM_URL}/api/v1/query_range", params=params)
        data = resp.json()
        if data['status'] == 'success':
             results = data['data']['result']
             if results:
                 values = results[0]['values']
                 last_val = values[-1][1]
                 print(f"Fallback Metric Rate ({SERVICE}): {last_val}")
                 print(f"User Reported Grafana Value: ~1.48")
             else:
                 print("Fallback Metric returned no data for payment-service")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    verify_phases()
