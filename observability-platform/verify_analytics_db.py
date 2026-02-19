import asyncio
import asyncpg
import os

DB_URL = os.getenv("DATABASE_URL", "postgresql://admin:password@analytics-db:5432/analytics")

async def verify_analytics_db():
    print("--- Verifying Analytics Engine Dual-Prometheus Data ---")
    try:
        conn = await asyncpg.connect(DB_URL)
        rows = await conn.fetch('''
            SELECT service_name, p95_latency, error_rate, traffic_rpm, computed_at
            FROM service_current_state
            ORDER BY service_name
        ''')
        
        print(f"{'Service':<30} | {'Traffic (RPM)':<15} | {'Latency (ms)':<15} | {'Error (%)':<10}")
        print("-" * 80)
        
        found_scaleapp = False
        for r in rows:
            svc = r['service_name']
            t = r['traffic_rpm']
            l = r['p95_latency']
            e = r['error_rate']
            print(f"{svc:<30} | {t:<15.2f} | {l:<15.2f} | {e:<10.2f}")
            
            if "scaleapp" in svc and t > 0:
                found_scaleapp = True
        
        if found_scaleapp:
            print("\n[PASS] ScaleApp metrics found in DB!")
        else:
            print("\n[FAIL] ScaleApp metrics missing or zero.")
            
        await conn.close()
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    asyncio.run(verify_analytics_db())
