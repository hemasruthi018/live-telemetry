import requests
import json

try:
    # Get all service names
    r = requests.get("http://localhost:9090/api/v1/label/service_name/values")
    print("Service Names:", json.dumps(r.json().get("data"), indent=2))

    # Get sample metric for scaleapp to see ALL labels
    r = requests.get("http://localhost:9090/api/v1/series?match[]=otel_http_server_duration_milliseconds_count{job='scaleapp-otel-collector'}")
    data = r.json().get("data", [])
    if data:
        print("\nSample Series Labels:")
        print(json.dumps(data[0], indent=2))
    else:
        print("\nNo series found for job='scaleapp-otel-collector'")

except Exception as e:
    print(e)
