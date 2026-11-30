"""Temporary Render probe: public TikTok reads only; no database or webhook writes."""
import asyncio
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

from app.infrastructure.checkers import tiktok
from app.infrastructure.checkers.tiktok import TikTokChecker
from app.uploads import feed, page, publication

HANDLES = ("officialdeltaray", "czennnnnnn", "arelleisure", "yammnie")
ROUNDS = 8
INTERVAL = 60


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"read-only TikTok probe\n")

    def log_message(self, *args):
        pass


async def run():
    original_client = tiktok.TikTokWebClient

    async def capture(response):
        if response.request.url.path != "/api-live/user/room/":
            return
        await response.aread()
        body = response.content.lstrip()
        kind = "empty" if not body else ("html" if body[:32].lower().startswith((b"<!doctype", b"<html")) else "other")
        print(json.dumps({"diagnostic": "user_room_http", "handle": response.request.url.params.get("uniqueId"),
                          "status": response.status_code, "body_bytes": len(response.content),
                          "body_kind": kind, "content_type": response.headers.get("content-type", "")[:80]}), flush=True)

    def client_factory(**kwargs):
        client = original_client(**kwargs)
        client.httpx_client.event_hooks["response"].append(capture)
        return client

    tiktok.TikTokWebClient = client_factory
    checker = TikTokChecker(pool_size=1)
    snapshots = {}
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=False,
                                     limits=httpx.Limits(max_connections=1)) as client:
            for number in range(1, ROUNDS + 1):
                start = time.monotonic()
                for handle in HANDLES:
                    result = await checker.is_live(handle)
                    observation = {"round": number, "handle": handle,
                                   "live": result.error or ("live" if result.is_live else "offline")}
                    try:
                        profile = await page(client, "/@" + handle, b"__UNIVERSAL_DATA_FOR_REHYDRATION__")
                        user = profile["__DEFAULT_SCOPE__"]["webapp.user-detail"]["userInfo"]["user"]
                        observation["profile"] = {"identity_match": str(user.get("uniqueId", "")).lower() == handle,
                                                  "room_id_present": bool(user.get("roomId")),
                                                  "room_id": str(user.get("roomId") or "")[:32]}
                        room_id = observation["profile"]["room_id"]
                        if observation["profile"]["identity_match"] and room_id.isdecimal() and int(room_id) > 0:
                            try:
                                observation["room_alive"] = await asyncio.wait_for(
                                    checker._clients[0].fetch_is_live(room_id=int(room_id)), timeout=12)
                            except Exception as exc:
                                observation["room_alive_error"] = type(exc).__name__
                    except Exception as exc:
                        observation["profile_error"] = type(exc).__name__
                    try:
                        state = await page(client, "/embed/@" + handle, b"__FRONTITY_CONNECT_STATE__")
                        owner, ids = feed(state, handle)
                        old = snapshots.get(handle)
                        observation["feed"] = "verified"
                        observation["feed_count"] = len(ids)
                        if old is None or old[0] != owner:
                            observation["baseline"] = True
                            candidates = ids[:2]
                        else:
                            observation["baseline"] = False
                            candidates = [vid for vid in ids if vid not in old[1]]
                            observation["repeated_ids"] = len(set(ids) & old[1])
                        snapshots[handle] = (owner, set(ids))
                        observation["new_ids"] = len(candidates) if old is not None and old[0] == owner else 0
                        dates = []
                        for vid in candidates[:3]:
                            try:
                                detail = await page(client, f"/@{handle}/video/{vid}?lang=en",
                                                    b"__UNIVERSAL_DATA_FOR_REHYDRATION__")
                                published = publication(detail, handle, owner, vid)
                                dates.append({"video": vid, "published": published,
                                              "age_seconds": int(time.time()) - published})
                            except Exception as exc:
                                dates.append({"video": vid, "error": type(exc).__name__})
                        observation["dates"] = dates
                    except Exception as exc:
                        observation["feed"] = (f"http_{exc.response.status_code}"
                                               if isinstance(exc, httpx.HTTPStatusError)
                                               else type(exc).__name__)
                    print(json.dumps(observation), flush=True)
                    await asyncio.sleep(1)
                if number < ROUNDS:
                    await asyncio.sleep(max(0, INTERVAL - (time.monotonic() - start)))
        print(json.dumps({"probe": "finished", "rounds": ROUNDS}), flush=True)
    finally:
        await checker.aclose()
        tiktok.TikTokWebClient = original_client


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    server = HTTPServer(("0.0.0.0", int(os.environ.get("PORT", "10000"))), Health)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    asyncio.run(run())
    threading.Event().wait()  # Do not restart or repeat the probe after completion.
