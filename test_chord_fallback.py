"""Bounded discovery fallback must never replay an uncertain mutation."""

import os
import time
import unittest
from unittest.mock import Mock, patch

import requests

from chord_client import ChordClient, ChordOutcomeUnknown, ChordTimeout, ChordUnavailable


class EntryFallbackTests(unittest.TestCase):
    def setUp(self):
        with patch.dict(os.environ, {"CHORD_ENTRY_PEERS": "http://dead, http://live, http://live"}):
            self.client = ChordClient(entry_peer="http://dead")
        self.addCleanup(self.client.session.close)

    def test_dead_entry_falls_back_and_read_uses_discovered_owner(self):
        self.client._post = Mock(side_effect=[ChordUnavailable("down"),
            {"success": True, "owner": {"url": "http://owner"}},
            {"success": True, "found": True, "record": {"id": 1}}])
        self.assertEqual(self.client.get("post:1", 11, "read-1"), {"id": 1})
        self.assertEqual([call.args[0] for call in self.client._post.call_args_list],
                         ["http://dead", "http://live", "http://owner"])

    def test_unreachable_candidates_are_attempted_once_each(self):
        self.client._post = Mock(side_effect=ChordUnavailable("down"))
        with self.assertRaises(ChordUnavailable):
            self.client.lookup(11, "lookup-1")
        self.assertEqual(self.client._post.call_count, 2)

    def test_expired_deadline_prevents_further_fallback(self):
        self.client.session.post = Mock()
        with self.assertRaises(ChordTimeout):
            self.client.lookup(11, "late", time.monotonic() - 1)
        self.client.session.post.assert_not_called()

    def test_mutation_is_not_retried_after_timeout(self):
        response = Mock(status_code=200, ok=True)
        response.json.return_value = {"success": True, "owner": {"url": "http://owner"}}
        self.client.session.post = Mock(side_effect=[requests.ConnectionError("entry down"),
                                                     response, requests.Timeout("late write reply")])
        with self.assertRaises(ChordOutcomeUnknown):
            self.client.put("post:1", 11, {"id": 1}, "write-1")
        urls = [call.args[0] for call in self.client.session.post.call_args_list]
        self.assertEqual(urls, ["http://dead/lookup", "http://live/lookup", "http://owner/records/put"])


if __name__ == "__main__":
    unittest.main()
