"""Google Calendar connector for Ledge9 using per-user OAuth access tokens."""

from __future__ import annotations

import json
import urllib.request
from typing import Any

from ledge9_connector_sdk import ActionExecuteContext, ConnectorManifest, Ledge9ConnectorApp

app = Ledge9ConnectorApp(
    ConnectorManifest(
        connector_id="calendar",
        name="Google Calendar",
        auth_mode="oauth2_user",
        capabilities=["calendar:create_event", "calendar:cancel_event"],
    )
)


@app.capability("calendar:create_event")
def create_event(ctx: ActionExecuteContext, base_url: str = "https://www.googleapis.com") -> dict[str, Any]:
    url = f"{base_url.rstrip('/')}/calendar/v3/calendars/{ctx.target}/events"
    req = urllib.request.Request(
        url,
        data=json.dumps(ctx.payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {ctx.user_bearer_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))
