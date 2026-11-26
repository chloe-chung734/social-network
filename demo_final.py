"""Full-system demo: coordination, post transactions, replication and failover.

Start ZooKeeper first, then run: python demo_final.py
Each run uses isolated data/logs. See its summary.json for checked outcomes.
"""

import argparse
import json
import os
import sqlite3
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from chord_client import ChordClient
from demo_coordination import (REPO, Wire, check_critical_sections, preflight,
                               read_events, require, run_demo)
from demo_p2p import INITIAL_RING, RECOVERY_SECONDS, placement_problems, ring_problems
from message_protocol import MessageContext
from peer_storage import PeerStorage


def check_rollback(directory):
    """Exercise the real SQLite transaction in an isolated scratch database.

    An AFTER INSERT trigger raises after the new row has been written but
    before commit. No failure-injection endpoint is added to the live service.
    """
    store = PeerStorage(1, str(directory))
    original = {"id": 1, "content": "old.jpg", "caption": "Old caption"}
    before = store.put("post:1", 1, original, "original")
    with closing(sqlite3.connect(store.db_path)) as connection:
        connection.execute("""
            CREATE TRIGGER fail_demo_update AFTER INSERT ON peer_records
            WHEN NEW.operation_id = 'rollback-demo'
            BEGIN SELECT RAISE(ABORT, 'demo failure before commit'); END
        """)
    try:
        store.put("post:1", 1, dict(original, content="new.jpg", caption="New caption"),
                  "rollback-demo")
    except sqlite3.IntegrityError as error:
        require("demo failure before commit" in str(error), "Unexpected SQLite failure")
    else:
        raise RuntimeError("Injected failure did not abort the transaction")
    after = PeerStorage(1, str(directory)).get("post:1")
    require(after == before, "Rollback changed the original data or version")
    return {"scope": "isolated SQLite transaction", "before": before,
            "after": after, "outcome": "ROLLBACK"}


def replica_record(cluster, peer_id, post_id):
    path = cluster.dir / "peer_data" / str(peer_id) / f"peer_{peer_id}.db"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.row_factory = sqlite3.Row
        row = connection.execute("SELECT * FROM peer_records WHERE record_id = ?",
                                 (f"post:{post_id}",)).fetchone()
        require(row is not None, f"Peer {peer_id} has no copy of post {post_id}")
        record = dict(row)
    record["value"] = json.loads(record.pop("value_json"))
    return record


def check_final_workflow(cluster, wire, summary, post_id):
    """Called while the Milestone 4 cluster is still running."""
    summary["limitations"] = [
        "One storage-peer crash after acknowledged writes; surviving peers and ZooKeeper stay up.",
        "Post editing is a local atomic transaction replicated afterward, not distributed 2PC.",
        "Unknown write outcomes are not retried; a failed Post lock holder needs separate recovery.",
        "Profile, Broker and Notification are not replicated."]

    def passed(message):
        summary["checks"].append(message)
        print("PASS: " + message, flush=True)

    print("Checking transaction commit, rollback and storage failover...", flush=True)
    before = next(p for p in wire.ok("GET", "http://127.0.0.1:5003/feed/2")["posts"]
                  if p["id"] == post_id)
    endpoint = f"http://127.0.0.1:5002/posts/{post_id}"
    updates = [{"content": "updated-a.jpg", "caption": "Updated caption A"},
               {"content": "updated-b.jpg", "caption": "Updated caption B"}]
    edit_ids = ["final-edit-a", "final-edit-b"]

    def edit(index):
        context = MessageContext(f"edit-client-{index}")
        request_wire = Wire(context)
        code, data = request_wire.call(
            "PUT", f"http://127.0.0.1:{(5002, 5006)[index]}/posts/{post_id}",
            updates[index], edit_ids[index], timeout=30)
        require(code == 200 and data.get("success") is True, f"Edit failed: {code} {data}")
        require(data["post"] == dict(before, **updates[index]), "Edit changed unrelated fields")
        return data

    with ThreadPoolExecutor(max_workers=2) as pool:
        replies = list(pool.map(edit, (0, 1)))
    check_critical_sections(read_events(cluster.dir), edit_ids)
    updated = next(p for p in wire.ok("GET", "http://127.0.0.1:5003/feed/2")["posts"]
                   if p["id"] == post_id)
    require(updated in [reply["post"] for reply in replies], "Feed contains a mixed post update")
    passed("both Post instances edit atomically under ordered, exclusive locks")

    code, _ = wire.call("PUT", endpoint, {"content": "invalid.jpg", "caption": 42})
    require(code == 400, "Invalid edit was accepted")
    unchanged = next(p for p in wire.ok("GET", "http://127.0.0.1:5003/feed/2")["posts"]
                     if p["id"] == post_id)
    require(unchanged == updated, "Rejected edit changed the stored post")
    summary["rollback"] = check_rollback(cluster.dir / "rollback_check")
    passed("invalid edit leaves data unchanged; injected local SQLite failure rolls back")

    key = ChordClient.routing_key(post_id)
    lookup = wire.ok("POST", cluster.peer_url(4) + "/lookup", {"key": key})
    owner = lookup["owner"]["id"]
    backup = cluster.state(owner)["successor"]["id"]
    primary_row = replica_record(cluster, owner, post_id)
    backup_row = replica_record(cluster, backup, post_id)
    require(primary_row["role"] == "primary" and backup_row["role"] == "backup",
            "Expected separate primary and backup roles")
    require(primary_row["value"] == backup_row["value"] == updated and
            primary_row["version"] == backup_row["version"], "Replicas differ after acknowledged edit")
    summary["replicas_before_crash"] = {"primary_peer": owner, "backup_peer": backup,
                                         "primary": primary_row, "backup": backup_row}
    summary["lookup_before_crash"] = lookup
    passed(f"post {post_id}: primary {owner} and backup {backup} have the same value and version")

    print(f"Stopping primary peer {owner}; waiting for peer {backup} to recover...", flush=True)
    cluster.kill(f"peer_{owner}")
    cluster.wait_until("storage takeover", lambda: any(
        e.event == "RECOVERY_COMPLETE" for e in cluster.entries(backup)),
        RECOVERY_SECONDS, f"peer_{backup}")
    survivors = [peer for peer in INITIAL_RING if peer != owner]
    require(not ring_problems(cluster, survivors), "Ring routing did not recover")
    require(not placement_problems(cluster, {post_id: updated}, survivors),
            "Recovered primary/backup placement is incorrect")

    # Deliberately start this client's lookup at the dead node to verify fallback.
    fallback = ChordClient(entry_peer=cluster.peer_url(owner), timeout=1.0,
                           message_context=wire.context)
    try:
        recovered = fallback.get(f"post:{post_id}", key, str(uuid.uuid4()))
        require(recovered == updated, "Fallback lookup lost the acknowledged update")
    finally:
        fallback.session.close()
    passed("failed entry lookup falls back; successor serves the acknowledged post")

    feed = wire.ok("GET", "http://127.0.0.1:5003/feed/2")
    require(next(p for p in feed["posts"] if p["id"] == post_id) == updated,
            "Feed lost the post after storage failover")
    final_post = dict(updated, content="after-recovery.jpg", caption="Edited after recovery")
    answer = wire.ok("PUT", endpoint, {key: final_post[key] for key in ("content", "caption")})
    require(answer.get("post") == final_post, "Post update failed after recovery")
    require(not placement_problems(cluster, {post_id: final_post}, survivors),
            "New update was not replicated after recovery")
    promoted = replica_record(cluster, backup, post_id)
    new_backup = cluster.state(backup)["successor"]["id"]
    replacement = replica_record(cluster, new_backup, post_id)
    require(promoted["version"] == replacement["version"] > primary_row["version"],
            "Recovery did not preserve and advance record versions")
    summary["replicas_after_recovery"] = {"primary_peer": backup, "backup_peer": new_backup,
                                           "primary": promoted, "backup": replacement}
    summary["final_post"] = final_post
    passed("Feed retrieval and a new replicated post update succeed after the crash")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="check modules without starting services")
    parser.add_argument("--zk-hosts", default=os.getenv("ZK_HOSTS", "127.0.0.1:2181"))
    parser.add_argument("--runs-dir", type=Path, default=REPO / "final_runs")
    args = parser.parse_args(argv)
    previous = os.environ.get("CHORD_ENTRY_PEERS")
    try:
        preflight()
        if args.check:
            print("Required modules found. Start ZooKeeper, then run without --check.")
            return 0
        os.environ["CHORD_ENTRY_PEERS"] = ",".join(
            f"http://127.0.0.1:{7000 + peer}" for peer in INITIAL_RING)
        print("Starting full-system demo, including the existing coordinator failure checks...", flush=True)
        run_demo(args.runs_dir, args.zk_hosts, include_final=True)
        return 0
    except Exception as error:
        print(f"FAILED/BLOCKED: {error}", file=sys.stderr)
        return 1
    finally:
        if previous is None:
            os.environ.pop("CHORD_ENTRY_PEERS", None)
        else:
            os.environ["CHORD_ENTRY_PEERS"] = previous


if __name__ == "__main__":
    raise SystemExit(main())
