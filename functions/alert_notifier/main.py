"""Cloud Run function: forwards each new DevPulse alert to Slack (or the logs).

Triggered by messages on the Pub/Sub `alerts` topic. If the environment variable
SLACK_WEBHOOK_URL is set, posts a message there; otherwise just logs the alert,
which you can see in Cloud Logging.
"""

import base64
import json
import os
import urllib.request

import functions_framework


def format_alert(alert):
    if alert["rule"] == "severity":
        headline = f":rotating_light: Security report in *{alert['repo_name']}*"
    else:
        headline = (f":warning: *{alert['area']}* bug reports in *{alert['repo_name']}* "
                    f"jumped to {alert['report_count']} in 15 min "
                    f"(normal ~{alert['baseline']})")
    examples = "\n".join(f"> {s}" for s in alert.get("top_summaries", [])[:3])
    return f"{headline}\nWindow: {alert['window_start']} to {alert['window_end']}\n{examples}"


@functions_framework.cloud_event
def notify(cloud_event):
    data = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
    alert = json.loads(data)
    text = format_alert(alert)
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        print(text)
        return
    request = urllib.request.Request(
        webhook, data=json.dumps({"text": text}).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        print(f"Slack responded {response.status}")
