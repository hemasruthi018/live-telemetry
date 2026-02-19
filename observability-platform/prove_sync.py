import asyncio
import asyncpg
import httpx
import json
import os

# Config
DB_URL = "postgresql://admin:password@analytics-db:5432/analytics"
PROM_URL = "http://prometheus:9090/api/v1/query"
AI_URL = "http://localhost:8080/api/system-health"

async def main():
    print(f"\n{'SOURCE':<15} | {'METRIC':<25} | {'VALUE':<15} | {'STATUS'}")
    print("-" * 80)

    # 1. FETCH FROM PROMETHEUS (Raw Truth)
    try:
        async with httpx.AsyncClient() as client:
            # Latency P95
            query = 'histogram_quantile(0.95, sum by (service_name, le) (rate(otel_http_server_duration_milliseconds_bucket[5m])))'
            resp = await client.get(PROM_URL, params={"query": query})
            data = resp.json()['data']['result']
            prom_val = 0.0
            for r in data:
                if 'scaleapp-api-service' in r['metric'].get('service_name', ''):
                    prom_val = float(r['value'][1])
                    break
            print(f"{'Prometheus':<15} | {'P95 Latency (5m avg)':<25} | {prom_val:.1f} ms {'':<5} | N/A (Raw Data)")
    except Exception as e:
        print(f"Prometheus Error: {e}")

    # 2. FETCH FROM DB (Semantic Truth)
    try:
        conn = await asyncpg.connect(DB_URL)
        # Fetch LATENCY specifically
        row = await conn.fetchrow("SELECT summary, severity FROM observation WHERE service_name='scaleapp-api-service' AND signal_type='latency' ORDER BY window_start DESC LIMIT 1")
        await conn.close()
        
        if row:
            db_summary = row['summary']
            db_sev = row['severity']
            db_status = "CRITICAL" if db_sev >= 0.8 else ("WARNING" if db_sev >= 0.5 else "HEALTHY")
            # Try to extract the value from summary string "P95 Latency (477.5) exceeds..."
            import re
            match = re.search(r"\((\d+\.\d+)\)", db_summary)
            db_val = match.group(1) if match else "N/A"
            
            print(f"{'Analytics DB':<15} | {'Stored Latency':<25} | {db_val} ms {'':<5} | {db_status}")
            print(f"   -> DB Reason: {db_summary}")
        else:
            print("Analytics DB    | No Data Found")
            
    except Exception as e:
        print(f"DB Error: {e}")

    # 3. FETCH FROM AI BOT (User Interface)
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(AI_URL)
            data = resp.json()
            # Check if scaleapp api exists
            ai_status = data.get('scaleapp', {}).get('services', {}).get('api', 'unknown')
            print(f"{'AI Assistant':<15} | {'Reported Status':<25} | {ai_status:<15} | {ai_status.upper()}")
    except Exception as e:
        print(f"AI Error: {e}")

if __name__ == "__main__":
    asyncio.run(main())
