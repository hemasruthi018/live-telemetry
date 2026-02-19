import requests
import json

def get_prom(query):
    try:
        resp = requests.get('http://prometheus:9090/api/v1/query', params={'query': query})
        data = resp.json()
        return data['data']['result']
    except Exception as e:
        return str(e)

print("--- PROMETHEUS 5m ROLLING WINDOW VERIFICATION ---")

# 1. LATENCY (Exact query used by Engine)
lat_query = 'histogram_quantile(0.95, sum by (service_name, le) (rate(otel_http_server_duration_milliseconds_bucket[5m])))'
print(f"\nQUERY: {lat_query}")
results = get_prom(lat_query)
for r in results:
    if 'scaleapp-api-service' in r['metric'].get('service_name', ''):
        print(f"scaleapp-api-service P95: {float(r['value'][1]):.2f} ms")

# 2. ERROR RATE (Exact query used by Engine)
err_query = 'sum by (service_name) (rate(otel_http_server_duration_milliseconds_count{http_status_code=~"5.."}[5m])) / sum by (service_name) (rate(otel_http_server_duration_milliseconds_count[5m])) * 100'
print(f"\nQUERY: {err_query}")
results = get_prom(err_query)
for r in results:
    if 'scaleapp-api-service' in r['metric'].get('service_name', ''):
        print(f"scaleapp-api-service Error Rate: {float(r['value'][1]):.2f} %")
