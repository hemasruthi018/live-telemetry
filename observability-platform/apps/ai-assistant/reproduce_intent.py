import sys
import os

# Add the app directory to sys.path so we can import main
sys.path.append(r"c:\Users\JRaviteja\.gemini\antigravity\scratch\observability-platform\apps\ai-assistant")

from main import parse_intent
import metric_templates

def test_prompt(prompt):
    print(f"--- Prompt: '{prompt}' ---")
    intent = parse_intent(prompt)
    print(f"Identified Services: {intent['services']}")
    print(f"Identified Metric Types:")
    for query in intent['query_templates']:
        # Find the name of the query for display
        for name, q in vars(metric_templates).items():
            if q == query:
                print(f"  - {name}")

if __name__ == "__main__":
    test_prompt("What is the mean error rate for order-service?")
