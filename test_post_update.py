"""Post edit contracts with real SQLite commit/rollback and backup storage."""

import os
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import client
import post_server
from chord_client import ChordClient, ChordOutcomeUnknown
from demo_final import check_rollback
from message_protocol import MessageContext
from peer_storage import PeerStorage


class LocalStorageClient:
    """Test transport adapter; both replicas use the real storage implementation."""

    routing_key = staticmethod(ChordClient.routing_key)

    def __init__(self, directory):
        self.primary = PeerStorage(12, directory)
        self.backup = PeerStorage(20, directory)
        self.message_context = None

    def get(self, record_id, key, request_id, deadline=None):
        record = self.primary.get(record_id)
        return record["value"] if record else None

    def put(self, record_id, key, value, request_id, deadline=None, coordination=None):
        record = self.primary.put(record_id, key, value, request_id)
        self.backup.import_records([record], "backup")
        return {"success": True, "stored": True}


class PostUpdateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = directory.name
        self.storage = LocalStorageClient(self.directory)
        self.before = {"id": 1, "author": 7, "timestamp": "2026-11-25T20:00:00+00:00",
                       "content": "old.jpg", "caption": "Old caption", "likes": [2],
                       "comments": [{"id": 1, "author": 2, "content": "Hello"}]}
        self.storage.put("post:1", ChordClient.routing_key(1), self.before, "original")
        environment = patch.dict(os.environ, {"COORDINATION_ENABLED": "0"})
        environment.start()
        self.addCleanup(environment.stop)
        old_extensions = post_server.app.extensions.copy()
        self.addCleanup(setattr, post_server.app, "extensions", old_extensions)
        self.addCleanup(setattr, post_server, "_client", post_server._client)
        context = MessageContext("post-update-test", log_path=os.devnull)
        self.app = post_server.create_app(message_context=context, chord_client=self.storage,
                                          coordination_client=None)
        self.http = self.app.test_client()

    def test_update_commits_both_fields_preserves_other_data_and_survives_restart(self):
        response = self.http.put("/posts/1", json={"content": "new.jpg", "caption": "New caption"})
        self.assertEqual(response.status_code, 200)
        expected = dict(self.before, content="new.jpg", caption="New caption")
        self.assertEqual(response.json["post"], expected)
        for peer_id in (12, 20):
            record = PeerStorage(peer_id, self.directory).get("post:1")
            self.assertEqual(record["value"], expected)
            self.assertEqual(record["version"], 2)

    def test_invalid_request_cannot_partially_change_the_post(self):
        for payload in ({"content": "new.jpg"}, {"content": "new.jpg", "caption": 5},
                        {"caption": "new", "content": None}, []):
            with self.subTest(payload=payload):
                self.assertEqual(self.http.put("/posts/1", json=payload).status_code, 400)
                self.assertEqual(self.storage.primary.get("post:1")["value"], self.before)
                self.assertEqual(self.storage.primary.get("post:1")["version"], 1)

    def test_missing_post_does_not_create_a_new_record(self):
        response = self.http.put("/posts/999", json={"content": "new.jpg", "caption": "new"})
        self.assertEqual(response.status_code, 404)
        self.assertIsNone(self.storage.primary.get("post:999"))

    def test_two_edits_leave_one_complete_pair_and_preserve_likes_and_comments(self):
        def edit(index):
            with self.app.test_client() as http:
                return http.put("/posts/1", json={"content": f"{index}.jpg", "caption": str(index)})
        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(edit, (1, 2)))
        self.assertEqual([reply.status_code for reply in replies], [200, 200])
        stored = self.storage.primary.get("post:1")
        self.assertIn(stored["value"], [dict(self.before, content=f"{i}.jpg", caption=str(i))
                                      for i in (1, 2)])
        self.assertEqual(stored["version"], 3)
        self.assertEqual(self.storage.backup.get("post:1")["value"], stored["value"])

    def test_lost_replication_reply_is_unknown_not_reported_as_rollback(self):
        coord = Mock()
        coord.acquire.return_value = {"token": 9}
        self.app.extensions["coordination_client"] = coord
        def stored_but_unconfirmed(record_id, key, value, request_id, deadline=None, coordination=None):
            self.storage.primary.put(record_id, key, value, request_id)
            raise ChordOutcomeUnknown("backup acknowledgment lost")
        with patch.object(self.storage, "put", side_effect=stored_but_unconfirmed) as put:
            response = self.http.put("/posts/1", json={"content": "new.jpg", "caption": "new"})
        self.assertEqual(response.status_code, 504)
        self.assertIn("unknown", response.json["error"])
        self.assertEqual(self.storage.primary.get("post:1")["value"]["caption"], "new")
        self.assertEqual(self.storage.backup.get("post:1")["value"], self.before)
        put.assert_called_once()
        coord.release.assert_not_called()

    def test_injected_failure_after_sql_write_before_commit_rolls_back(self):
        # This uses a real SQLite AFTER INSERT trigger, not a mocked commit.
        result = check_rollback(os.path.join(self.directory, "rollback"))
        self.assertEqual(result["outcome"], "ROLLBACK")
        self.assertEqual(result["before"], result["after"])

    def test_exception_after_save_rolls_back_transaction_and_does_not_change_backup(self):
        original_save = self.storage.primary._save
        def fail_after_save(*args, **kwargs):
            original_save(*args, **kwargs)
            raise sqlite3.OperationalError("failure before commit")
        with patch.object(self.storage.primary, "_save", side_effect=fail_after_save):
            with self.assertRaises(sqlite3.OperationalError):
                self.storage.put("post:1", ChordClient.routing_key(1),
                                 dict(self.before, content="new.jpg", caption="new"), "failed")
        for store in (self.storage.primary, self.storage.backup):
            self.assertEqual(store.get("post:1")["value"], self.before)
            self.assertEqual(store.get("post:1")["version"], 1)

    def test_client_edit_command_sends_one_put(self):
        with patch.object(client, "send_request", return_value={"success": True}) as send:
            self.assertEqual(client.main(["edit-post", "1", "New caption", "new.jpg"]), 0)
        send.assert_called_once_with("post", "PUT", "/posts/1",
                                     {"caption": "New caption", "content": "new.jpg"})


if __name__ == "__main__":
    unittest.main()
