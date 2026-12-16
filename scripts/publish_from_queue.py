"""Publish the next unpublished Reel from schedules/scary_queue.json via Composio MCP."""

import datetime
import json
import os
import sys
import requests

MCP_URL = "https://connect.composio.dev/mcp"
QUEUE_PATH = os.path.join("schedules", "scary_queue.json")


def _parse_mcp_response(resp: requests.Response) -> dict:
    resp.raise_for_status()
    text = resp.text.strip()
    for line in text.splitlines():
        if line.startswith("data:"):
            return json.loads(line[5:].strip())
    return resp.json()


def mcp_call(headers: dict, method: str, params: dict, req_id: int) -> dict:
    payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
    r = requests.post(MCP_URL, headers=headers, json=payload, timeout=180)
    data = _parse_mcp_response(r)
    if "error" in data and data["error"]:
        raise RuntimeError(f"MCP error: {data['error']}")
    return data.get("result", {})


def composio_exec(headers: dict, session_id: str, tool_slug: str, arguments: dict, req_id: int) -> dict:
    res = mcp_call(
        headers,
        "tools/call",
        {
            "name": "COMPOSIO_MULTI_EXECUTE_TOOL",
            "arguments": {
                "session_id": session_id,
                "tools": [{"tool_slug": tool_slug, "arguments": arguments}],
            },
        },
        req_id,
    )
    content = res.get("content", [])
    if not content:
        raise RuntimeError(f"Empty MCP response for {tool_slug}: {res}")
    parsed = json.loads(content[0]["text"])
    if not parsed.get("successful"):
        raise RuntimeError(f"{tool_slug} failed: {parsed}")
    return parsed["data"]["results"][0]["response"]["data"]


def main():
    consumer_key = os.environ.get("COMPOSIO_CONSUMER_KEY")
    if not consumer_key:
        print("Missing COMPOSIO_CONSUMER_KEY env var", file=sys.stderr)
        sys.exit(1)

    ig_user_id = os.environ.get("IG_USER_ID", "28809572821977464")

    with open(QUEUE_PATH, "r", encoding="utf-8") as f:
        queue = json.load(f)

    target = next((item for item in queue if not item.get("published")), None)
    if not target:
        print("All reels in queue are already published!")
        return

    headers = {
        "x-consumer-api-key": consumer_key,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }

    # Initialize MCP session
    mcp_call(
        headers,
        "initialize",
        {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "gh-actions", "version": "1.0"}},
        1,
    )

    print(f"Publishing {target['id']}: {target['title']} ...")
    session_id = "midnight"

    container = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_POST_IG_USER_MEDIA",
        {
            "ig_user_id": ig_user_id,
            "media_type": "REELS",
            "share_to_feed": True,
            "video_url": target["video_url"],
            "caption": target["caption"],
        },
        2,
    )
    creation_id = container["id"]
    print(f"Created container: {creation_id}")

    published = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH",
        {
            "ig_user_id": ig_user_id,
            "creation_id": creation_id,
            "max_wait_seconds": 120,
            "poll_interval_seconds": 4,
        },
        3,
    )
    media_id = published["id"]

    media_info = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_GET_IG_MEDIA",
        {"ig_media_id": media_id, "fields": "id,permalink"},
        4,
    )
    permalink = media_info.get("permalink", "")
    print(f"Published! {permalink}")

    target["published"] = True
    target["media_id"] = media_id
    target["permalink"] = permalink
    target["published_at"] = datetime.datetime.utcnow().isoformat() + "Z"

    with open(QUEUE_PATH, "w", encoding="utf-8") as f:
        json.dump(queue, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
