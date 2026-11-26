"""Isolated Feed regressions. All Profile/Post replies here are simulated.

Run from the repository root: python -m unittest discover -s tests -v
"""

import json
import logging
import unittest
from unittest.mock import patch

import requests
from urllib3.exceptions import ReadTimeoutError

import feed_server


def post(post_id=1, author=7, timestamp="2026-10-29T12:00:00Z", **fields):
    return {"id": post_id, "author": author, "timestamp": timestamp,
            "content": "images/test.jpg", "caption": "Test post", **fields}


def reply(body, status=200):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode("utf-8")
    return response


class FeedTests(unittest.TestCase):
    def setUp(self):
        self.logger = logging.getLogger(self.id())
        self.logger.addHandler(logging.NullHandler())
        self.logger.propagate = False
        logger_patch = patch("feed_server.make_logger", return_value=self.logger)
        logger_patch.start()
        self.addCleanup(logger_patch.stop)
        self.app = feed_server.create_app()
        self.app.testing = True
        self.client = self.app.test_client()
        self.feed = self.app.config["FEED_SERVICE"]
        self.headers = {"X-Request-ID": "feed-test-123"}

    def get(self):
        return self.client.get("/feed/2", headers=self.headers)

    def assert_failure(self, response, status):
        self.assertEqual(response.status_code, status)
        self.assertIs(response.json["success"], False)
        self.assertNotIn("posts", response.json)
        self.assertEqual(response.headers["X-Request-ID"], "feed-test-123")

    def test_sorting_deduplication_and_request_contract(self):
        # Lexical timestamp order differs from actual chronological order.
        older = post(1, 7, "2026-10-29T12:00:00+02:00")
        newer = post(2, 9, "2026-10-29T11:00:00Z")
        with patch("feed_server.requests.request", side_effect=[
            reply({"user_id": 2, "following": [7, 9, 7]}),
            reply({"success": True, "posts": [older, older]}),
            reply({"success": True, "posts": [newer]}),
        ]) as send, self.assertLogs(self.logger, level="INFO") as logs:
            response = self.get()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["posts"], [newer, older])
        self.assertEqual(response.json["following_source"], "profile")
        self.assertEqual(send.call_count, 3)
        self.assertEqual([call.kwargs["timeout"] for call in send.call_args_list], [2, 10, 10])
        self.assertEqual(send.call_args_list[0].args,
                         ("GET", "http://127.0.0.1:5001/profiles/2/following"))
        for call, author in zip(send.call_args_list[1:], (7, 9)):
            self.assertEqual(call.args, ("POST", "http://127.0.0.1:5002/posts/retrieve"))
            self.assertEqual(json.loads(call.kwargs["data"]), {"author": author})
        for call in send.call_args_list:
            self.assertEqual(call.kwargs["headers"]["X-Request-ID"], "feed-test-123")
        self.assertTrue(any("FEED_READY" in line and "request_id=feed-test-123" in line
                            for line in logs.output))

    def test_invalid_user_and_profile_validation(self):
        with patch("feed_server.requests.request") as send:
            self.assertEqual(self.client.get("/feed/0").status_code, 400)
            send.assert_not_called()
        for body in ({}, {"user_id": 3, "following": []},
                     {"user_id": True, "following": []},
                     {"user_id": 2, "following": "7"},
                     *({"user_id": 2, "following": [author]}
                       for author in (True, "7", 0, -1))):
            with self.subTest(body=body), patch("feed_server.requests.request",
                                               return_value=reply(body)) as send:
                self.assert_failure(self.get(), 502)
                self.assertEqual(send.call_count, 1)

    def test_post_envelope_and_record_validation(self):
        bodies = [{}, {"success": False, "posts": []}, {"success": 1, "posts": []},
                  {"success": True, "posts": {}},
                  *({"success": True, "posts": [item]} for item in (
                      None, {}, post(author=9), post(author=True), post(post_id=True),
                      post(post_id=0), post(content=None), post(caption=4),
                      post(timestamp="invalid"), post(timestamp="2026-10-29T12:00:00")))]
        for body in bodies:
            with self.subTest(body=body), patch("feed_server.requests.request", side_effect=[
                reply({"user_id": 2, "following": [7]}), reply(body),
            ]):
                self.assert_failure(self.get(), 502)

    def test_unavailable_dependencies_return_503(self):
        for stage in ("profile", "post"):
            for failure in (requests.ConnectionError("offline"), reply({}, 503)):
                with self.subTest(stage=stage, failure=failure):
                    responses = [failure] if stage == "profile" else [
                        reply({"user_id": 2, "following": [7]}), failure]
                    with patch("feed_server.requests.request", side_effect=responses):
                        self.assert_failure(self.get(), 503)

    def test_dependency_timeouts_return_504(self):
        for stage in ("profile", "post"):
            for failure in (requests.Timeout("slow"), reply({}, 504),
                            requests.ConnectionError(ReadTimeoutError(None, "/", "slow body"))):
                with self.subTest(stage=stage, failure=failure):
                    responses = [failure] if stage == "profile" else [
                        reply({"user_id": 2, "following": [7]}), failure]
                    with patch("feed_server.requests.request", side_effect=responses):
                        self.assert_failure(self.get(), 504)

    def test_invalid_json_and_other_http_errors_return_502(self):
        invalid_json = reply({})
        invalid_json._content = b"not json"
        for failure in (invalid_json, reply([]), reply({}, 500), reply({}, 404)):
            with self.subTest(failure=failure), patch("feed_server.requests.request",
                                                     return_value=failure):
                self.assert_failure(self.get(), 502)

    def test_later_author_failure_never_returns_partial_feed_or_event_cache(self):
        self.feed.receive_event({"event_id": "cached", "type": "post.created", "post": post()})
        for failure, status in ((reply({}, 503), 503), (reply({}, 504), 504),
                                (reply({"success": False, "posts": [post(2, 9)]}), 502)):
            with self.subTest(status=status), patch("feed_server.requests.request", side_effect=[
                reply({"user_id": 2, "following": [7, 9]}),
                reply({"success": True, "posts": [post()]}), failure,
            ]), self.assertLogs(self.logger, level="INFO") as logs:
                self.assert_failure(self.get(), status)
            self.assertFalse(any("FEED_READY" in line for line in logs.output))
            self.assertTrue(any("FEED_FAILED" in line and "request_id=feed-test-123" in line
                                and f"status={status}" in line for line in logs.output))

    def test_empty_and_explicit_demo_feeds(self):
        with patch("feed_server.requests.request", return_value=reply(
                {"user_id": 2, "following": []})) as send:
            response = self.get()
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json["posts"], [])
            self.assertEqual(send.call_count, 1)
        self.feed.demo_following = {2: []}
        with patch("feed_server.requests.request") as send:
            self.assertEqual(self.feed.get_feed(2, "demo"), [])
            with self.assertRaises(feed_server.ServiceError) as caught:
                self.feed.get_feed(3, "demo")
            self.assertEqual(caught.exception.status, 404)
            send.assert_not_called()

    def test_events_remain_validated_idempotent_and_separate(self):
        event = {"event_id": "event-1", "type": "post.created", "post": post()}
        self.assertIs(self.client.post("/events", json=event).json["duplicate"], False)
        self.assertIs(self.client.post("/events", json=event).json["duplicate"], True)
        for invalid in ({**event, "post": post(caption="changed")},
                        {**event, "event_id": " "}, {**event, "type": "other"},
                        {**event, "post": post(author=True)}, []):
            self.assertEqual(self.client.post("/events", json=invalid).status_code, 400)
        self.assertEqual(self.client.post("/events", data=b"not json").status_code, 400)
        self.assertEqual(len(self.feed.received_posts), 1)
        with patch("feed_server.requests.request", return_value=reply(
                {"user_id": 2, "following": []})):
            self.assertEqual(self.get().json["posts"], [])


if __name__ == "__main__":
    unittest.main()
