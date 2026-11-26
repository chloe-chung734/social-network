"""Real localhost HTTP/TCP tests; no Chord implementation is exercised.

The current-services test uses the repository's actual Profile, Post and Broker
apps. Other HTTP tests deliberately simulate dependency failures. Servers use
OS-assigned ports and temporary logs, leaving running services and data alone.
"""

from contextlib import contextmanager
import importlib.util
import json
import logging
import os
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch
import uuid

from flask import Flask, Response, request
import requests
from werkzeug.serving import make_server

import feed_server


@contextmanager
def serving(app):
    server = make_server("127.0.0.1", 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def load_service(filename):
    """Load fresh in-memory state without touching a running service."""
    path = Path(feed_server.__file__).parent / filename
    spec = importlib.util.spec_from_file_location("test_" + path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class NetworkTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.node = "feed-network-" + uuid.uuid4().hex
        self.logger = feed_server.make_logger(self.node, self.temp.name)
        self.addCleanup(self.close_log)
        self.http = requests.Session()
        self.http.trust_env = False  # Local tests do not need an HTTP proxy.
        self.addCleanup(self.http.close)
        # Dependency calls also stay local if the host has proxy settings.
        proxy_env = patch.dict(os.environ, {"NO_PROXY": "127.0.0.1,localhost"})
        proxy_env.start()
        self.addCleanup(proxy_env.stop)

    def close_log(self):
        for handler in self.logger.handlers[:]:
            handler.close()
            self.logger.removeHandler(handler)

    def app(self, **settings):
        return feed_server.create_app(log_dir=self.temp.name, node_name=self.node, **settings)

    def get(self, url):
        return self.http.get(url + "/feed/2", headers={"X-Request-ID": "network-test"}, timeout=5)

    def assert_failure(self, response, status):
        self.assertEqual(response.status_code, status)
        self.assertIs(response.json()["success"], False)
        self.assertNotIn("posts", response.json())
        self.assertEqual(response.headers["X-Request-ID"], "network-test")

    def test_current_services_http_feed_and_broker_events(self):
        # Redirect import-time logging only; all service requests use real HTTP.
        with patch("logging.getLogger", return_value=self.logger):
            profile = load_service("profile_server.py")
            post = load_service("post_server.py")
        with patch("broker_server.make_logger", return_value=self.logger):
            import broker_server
            broker = broker_server.create_app(attempts=1)

        with serving(profile.app) as profile_url, serving(post.app) as post_url, \
                serving(broker) as broker_url:
            app = self.app(profile_url=profile_url, post_url=post_url)
            with serving(app) as feed_url, patch.dict(os.environ, {
                "BROKER_URL": broker_url, "PUBLISH_POST_EVENTS": "1",
            }):
                feed_server.subscribe(broker_url, feed_url + "/events", self.logger)
                created = []
                for author in (7, 9):
                    response = self.http.post(post_url + "/posts", json={
                        "author": author, "content": "images/test.jpg", "caption": "Network test",
                    }, timeout=5)
                    self.assertEqual(response.status_code, 201)
                    self.assertIs(response.json()["event_published"], True)
                    created.append(response.json()["post"])
                response = self.get(feed_url)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["posts"], sorted(
                    created, key=feed_server.post_time, reverse=True))
                self.assertEqual(response.json()["following_source"], "profile")
                self.assertEqual(len(app.config["FEED_SERVICE"].seen_events), 2)
                self.assertEqual(response.headers["X-Request-ID"], "network-test")

    def test_simulated_post_503_and_504_reject_partial_feed(self):
        dependency = Flask("simulated-status")
        status = [503]

        @dependency.post("/posts/retrieve")
        def retrieve():
            if request.json["author"] == 7:
                return {"success": True, "posts": [{
                    "id": 1, "author": 7, "timestamp": "2026-10-29T12:00:00Z",
                    "content": "test", "caption": "test",
                }]}
            return {"success": False, "error": "simulated storage failure"}, status[0]

        with serving(dependency) as post_url, serving(self.app(
                post_url=post_url, demo_following={2: [7, 9]})) as feed_url:
            for value in (503, 504):
                status[0] = value
                with self.subTest(status=value):
                    self.assert_failure(self.get(feed_url), value)

    def test_simulated_post_header_timeout(self):
        dependency = Flask("simulated-slow-headers")
        release = threading.Event()

        @dependency.post("/posts/retrieve")
        def retrieve():
            release.wait(timeout=5)
            return {"success": True, "posts": []}

        with patch("feed_server.POST_TIMEOUT", 0.1), serving(dependency) as post_url, \
                serving(self.app(post_url=post_url, demo_following={2: [7]})) as feed_url:
            try:
                self.assert_failure(self.get(feed_url), 504)
            finally:
                release.set()

    def test_simulated_post_body_timeout(self):
        dependency = Flask("simulated-slow-body")
        release = threading.Event()

        @dependency.post("/posts/retrieve")
        def retrieve():
            def chunks():
                yield b'{"success":true,"posts":['
                release.wait(timeout=5)
                yield b"]}"
            return Response(chunks(), mimetype="application/json")

        with patch("feed_server.POST_TIMEOUT", 0.1), serving(dependency) as post_url, \
                serving(self.app(post_url=post_url, demo_following={2: [7]})) as feed_url:
            try:
                self.assert_failure(self.get(feed_url), 504)
            finally:
                release.set()

    def test_real_connection_refusal_returns_503(self):
        # Reserve a port without listening so another test cannot take it.
        with socket.socket() as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{unavailable.getsockname()[1]}"
            with serving(self.app(post_url=url, demo_following={2: [7]})) as feed_url:
                self.assert_failure(self.get(feed_url), 503)

    def test_tcp_group_acknowledgement_and_validation(self):
        server = feed_server.start_group_receiver("127.0.0.1", 0, self.node, self.temp.name)
        try:
            for message, success in (({
                "group": "service_nodes", "type": "demo_status_request", "message_id": "tcp-test",
            }, True), ({"group": "wrong"}, False)):
                with self.subTest(success=success), socket.create_connection(
                        server.server_address, timeout=3) as connection:
                    connection.sendall(json.dumps(message).encode("utf-8") + b"\n")
                    with connection.makefile("rb") as reader:
                        response = json.loads(reader.readline())
                    self.assertIs(response["success"], success)
                    self.assertEqual(response["node"], self.node)
                    if success:
                        self.assertEqual(response["message_id"], "tcp-test")
                        self.assertEqual(response["status"], "ready")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
