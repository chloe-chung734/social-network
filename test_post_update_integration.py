"""Real HTTP/SQLite storage-failure test; ZooKeeper checks are in demo_final.py."""

import os
import unittest
from unittest.mock import patch

import requests

import demo_p2p as demo
from chord_client import ChordClient
from demo_final import replica_record


class PostUpdateFailoverTests(unittest.TestCase):
    def test_acknowledged_edit_survives_owner_crash_and_accepts_another_edit(self):
        cluster = demo.Cluster("post-update-failover", demo.DEFAULT_RUNS_DIR)
        self.addCleanup(cluster.stop_all)
        environment = patch.dict(os.environ, {
            "COORDINATION_ENABLED": "0",
            "CHORD_ENTRY_PEERS": ",".join(cluster.peer_url(p) for p in demo.INITIAL_RING)})
        environment.start()
        self.addCleanup(environment.stop)
        cluster.require_free_ports(demo.needed_ports(services=True))
        cluster.start_ring()
        cluster.start_services()
        created = requests.post(demo.POST_URL + "/posts", timeout=30,
                                json={"author": 7, "content": "old.jpg", "caption": "Old"})
        self.assertEqual(created.status_code, 201, created.text)
        original = created.json()["post"]
        post_id = original["id"]
        key = ChordClient.routing_key(post_id)
        owner = demo.oracle_owner(key, demo.INITIAL_RING)
        backup = demo.oracle_backup(key, demo.INITIAL_RING)
        url = f"{demo.POST_URL}/posts/{post_id}"
        expected = dict(original, content="new.jpg", caption="New")
        edited = requests.put(url, json={"content": "new.jpg", "caption": "New"}, timeout=30)
        self.assertEqual(edited.status_code, 200, edited.text)
        self.assertEqual(edited.json()["post"], expected)
        primary_row = replica_record(cluster, owner, post_id)
        backup_row = replica_record(cluster, backup, post_id)
        self.assertEqual(primary_row["value"], expected)
        self.assertEqual(backup_row["value"], expected)
        self.assertEqual(primary_row["version"], backup_row["version"])

        cluster.kill(f"peer_{owner}")
        cluster.wait_until("backup takeover", lambda: any(
            event.event == "RECOVERY_COMPLETE" for event in cluster.entries(backup)),
            demo.RECOVERY_SECONDS, f"peer_{backup}")
        survivors = [peer for peer in demo.INITIAL_RING if peer != owner]
        self.assertEqual(demo.ring_problems(cluster, survivors), [])
        self.assertEqual(demo.placement_problems(cluster, {post_id: expected}, survivors), [])
        client = ChordClient(entry_peer=cluster.peer_url(owner), timeout=1)
        self.addCleanup(client.session.close)
        self.assertEqual(client.get(f"post:{post_id}", key, "after-crash"), expected)
        feed = requests.get(demo.FEED_URL + "/feed/2", timeout=15)
        self.assertEqual(feed.status_code, 200, feed.text)
        self.assertIn(expected, feed.json()["posts"])

        final_post = dict(expected, content="recovered.jpg", caption="After failover")
        edited = requests.put(url, json={k: final_post[k] for k in ("content", "caption")}, timeout=30)
        self.assertEqual(edited.status_code, 200, edited.text)
        self.assertEqual(edited.json()["post"], final_post)
        self.assertEqual(demo.placement_problems(cluster, {post_id: final_post}, survivors), [])
        self.assertGreater(replica_record(cluster, backup, post_id)["version"], primary_row["version"])


if __name__ == "__main__":
    unittest.main()
