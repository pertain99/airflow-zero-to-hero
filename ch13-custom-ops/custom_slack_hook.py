"""Chapter 13: Custom Slack Webhook Hook."""
from airflow.hooks.base import BaseHook
import json, urllib.request, logging

logger = logging.getLogger(__name__)

class EnhancedSlackWebhookHook(BaseHook):
    conn_name_attr = "slack_conn_id"
    default_conn_name = "slack_default"
    conn_type = "http"
    hook_name = "Enhanced Slack Webhook"

    def __init__(self, slack_conn_id: str = default_conn_name, **kwargs):
        super().__init__()
        self.slack_conn_id = slack_conn_id

    def _get_webhook_url(self) -> str:
        conn = self.get_connection(self.slack_conn_id)
        if conn.host and conn.password:
            return f"{conn.host.rstrip('/')}{conn.password}"
        raise ValueError(f"Invalid Slack connection: {self.slack_conn_id}")

    def send_message(self, channel: str, text: str, emoji: str = ":airflow:",
                     username: str = "Airflow Bot", blocks: list = None):
        payload = {"channel": channel, "username": username, "icon_emoji": emoji,
                   "text": text}
        if blocks: payload["blocks"] = blocks
        url = self._get_webhook_url()
        req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req) as resp:
            if resp.status != 200:
                raise RuntimeError(f"Slack API error: {resp.status}")
        logger.info(f"✅ Message sent to {channel}")
        return True
