"""Publish the next unpublished image or carousel post from schedules/image_queue.json via Composio MCP."""

import datetime
import json
import os
import re
import sys
import time
from publish_from_queue import composio_exec, mcp_call

QUEUE_PATH = os.path.join("schedules", "image_queue.json")


def _extract_child_ids(text: str, expected_count: int, ig_user_id: str) -> list[str]:
    """Extract unique Instagram child creation IDs (15-20 digits) returned in a partial carousel response."""
    ids = [
        i for i in dict.fromkeys(re.findall(r"\b\d{15,20}\b", text))
        if i != str(ig_user_id)
    ]
    return ids[:expected_count] if len(ids) >= expected_count else []


def create_carousel_container(headers: dict, session_id: str, ig_user_id: str, target: dict) -> str:
    """Create an IG carousel container from image_urls, retrying with child creation IDs if needed."""
    image_urls = target["image_urls"]
    payload = {
        "ig_user_id": ig_user_id,
        "child_image_urls": image_urls,
        "caption": target["caption"],
    }
    try:
        res = composio_exec(headers, session_id, "INSTAGRAM_CREATE_CAROUSEL_CONTAINER", payload, 2)
        if res.get("id"):
            return str(res["id"])
        raise RuntimeError(f"Missing id in carousel response: {res}")
    except Exception as exc:
        child_ids = _extract_child_ids(str(exc), len(image_urls), ig_user_id)
        if not child_ids:
            raise
        print(f"Children created but still processing ({len(child_ids)}); retrying with children IDs...")
        last_err = exc
        for attempt in range(1, 4):
            time.sleep(10)
            try:
                retry_res = composio_exec(
                    headers,
                    session_id,
                    "INSTAGRAM_CREATE_CAROUSEL_CONTAINER",
                    {
                        "ig_user_id": ig_user_id,
                        "children": child_ids,
                        "caption": target["caption"],
                    },
                    20 + attempt,
                )
                if retry_res.get("id"):
                    return str(retry_res["id"])
            except Exception as r_exc:
                last_err = r_exc
                print(f"Carousel retry {attempt} failed: {r_exc}")
        raise RuntimeError(f"Carousel container creation failed after retries: {last_err}")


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

    is_carousel = bool(target.get("image_urls"))
    kind = f"carousel ({len(target['image_urls'])} slides)" if is_carousel else "image post"
    print(f"Publishing {kind} {target['id']}: {target['title']} ...")
    session_id = "midnight-img"

    if is_carousel:
        creation_id = create_carousel_container(headers, session_id, ig_user_id, target)
    else:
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
        creation_id = str(container["id"])
    print(f"Created {kind} container: {creation_id}")

    published = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH",
        {
            "ig_user_id": ig_user_id,
            "creation_id": creation_id,
            "max_wait_seconds": 90 if is_carousel else 60,
            "poll_interval_seconds": 3,
        },
        3,
    )
    media_id = str(published["id"])

    media_info = composio_exec(
        headers,
        session_id,
        "INSTAGRAM_GET_IG_MEDIA",
        {"ig_media_id": media_id, "fields": "id,permalink"},
        4,
    )
    permalink = media_info.get("permalink", "")
    print(f"Published {kind}! {permalink}")

    target["published"] = True
    target["media_id"] = media_id
    target["permalink"] = permalink
    target["published_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    with open(QUEUE_PATH, "w", encoding="utf-8") as f:
        json.dump(queue, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
