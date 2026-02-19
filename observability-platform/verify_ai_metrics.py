import urllib.request
import json
import sys

def verify():
    # Helper to send request
    def send_chat(msg):
        req = urllib.request.Request(
            "http://localhost:8090/api/chat", 
            data=json.dumps({"message": msg}).encode('utf-8'),
            headers={'Content-Type': 'application/json'}
        )
        try:
            with urllib.request.urlopen(req) as response:
                return json.load(response)
        except Exception as e:
            return {"error": str(e)}

    # 1. Verify "Current" Intent (Live Metrics)
    print("\n--- Verifying Live Metrics (Intent: 'current system health') ---")
    data = send_chat("current system health")
    print(f"Source: {data.get('data', {}).get('source')}")
    if data.get('data', {}).get('source') == 'prometheus-live':
        print("[PASS] Correctly routed to Live Prometheus")
    else:
        print(f"[FAIL] Routed to {data.get('data', {}).get('source')}")

    # 2. Verify "Prediction" Intent (Analyics DB)
    print("\n--- Verifying Prediction (Intent: 'predict traffic trend') ---")
    data = send_chat("predict traffic trend")
    print(f"Source: {data.get('data', {}).get('source')}")
    if data.get('data', {}).get('source') == 'analytics-db':
        print("[PASS] Correctly routed to Analytics DB")
    else:
        print(f"[FAIL] Routed to {data.get('data', {}).get('source')}")

    # 3. Verify Ambiguous/Hybrid (Default)
    print("\n--- Verifying Default/Ambiguous (Intent: 'hello world') ---")
    data = send_chat("hello world")
    print(f"Source: {data.get('data', {}).get('source')}")


if __name__ == "__main__":
    verify()
