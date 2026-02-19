import os
import requests
import logging
from requests.auth import HTTPBasicAuth

logger = logging.getLogger("analytics-engine")

JIRA_URL = "https://vearc-team-wcdvlcp6.atlassian.net"

def create_jira_incident(summary: str, description: str):
    email = os.getenv("JIRA_EMAIL")
    token = os.getenv("JIRA_API_TOKEN")
    project = os.getenv("JIRA_PROJECT_KEY", "SCRUM")
    issue_type = os.getenv("JIRA_ISSUE_TYPE", "Incident")

    if not email or not token:
        logger.error("JIRA credentials not found in environment variables.")
        return None

    url = f"{JIRA_URL}/rest/api/3/issue"

    payload = {
        "fields": {
            "project": {"key": project},
            "summary": summary,
            "description": {
                "type": "doc",
                "version": 1,
                "content": [
                    {
                        "type": "paragraph",
                        "content": [
                            {"type": "text", "text": description}
                        ]
                    }
                ]
            },
            "issuetype": {"name": issue_type}
        }
    }

    try:
        response = requests.post(
            url,
            json=payload,
            auth=HTTPBasicAuth(email, token),
            headers={"Accept": "application/json", "Content-Type": "application/json"}
        )

        if response.status_code == 201:
            key = response.json().get("key")
            logger.info(f"Successfully created JIRA issue: {key}")
            return key
        else:
            logger.error(f"JIRA issue creation failed [{response.status_code}]: {response.text}")
            return None
    except Exception as e:
        logger.error(f"Error connecting to JIRA: {e}")
        return None
