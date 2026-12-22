"""Publish the next unpublished image post from schedules/image_queue.json via Composio MCP."""

import datetime
import json
import os
import sys
from publish_from_queue import composio_exec, mcp_call

QUEUE_PATH = os.path.join("schedules", "image_queue.json")


def main():
    if not os.path.exists(QUEUE_PATH):
        print(f"No {QUEUE_PATH} found, skipping.")
        return

    consumer_key = os.environ.get("COMPOSIO_CONSUMER_KEY")
    if not consumer_key:
        print("Missing COMPOSIO_CONSUMER_KEY env var", file=sys.stderr)
        sys.exit(1)

    ig_user_id = os.environ.get("IG_USER_ID", "28809572821977464")

    with open(QUEUE_PATH, "r", encoding="utf-8") as f:
        queue = json.load(f)

    target = next((item for item in queue if not item.get("published")), None)
    if not target:
        print("All image posts in queue are already published!")
        return

    headers = {
        "x-consumer-api-key": consumer_key,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }

    mcp_call(
        headers,
        "initialize",
        {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "gh-actions-img", "version": "1.0"}},
        1,
    )

    print(f"Publishing image post {target['id']}: {target['title']} ...")
    session_id = "midnight-img"

    # For single feed JPEG posts, omit media_type & share_to_feed per schema
    container = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_POST_IG_USER_MEDIA",
        {
            "ig_user_id": ig_user_id,
            "image_url": target["image_url"],
            "caption": target["caption"],
        },
        2,
    )
    creation_id = container["id"]
    print(f"Created image container: {creation_id}")

    published = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH",
        {
            "ig_user_id": ig_user_id,
            "creation_id": creation_id,
            "max_wait_seconds": 60,
            "poll_interval_seconds": 3,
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
    print(f"Published image post! {permalink}")

    target["published"] = True
    target["media_id"] = media_id
    target["permalink"] = permalink
    target["published_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    with open(QUEUE_PATH, "w", encoding="utf-8") as f:
        json.dump(queue, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
