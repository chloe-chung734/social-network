"""Interactive CECS 327 demo. Start ZooKeeper, then run py -3.13 client_gui.py."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier, Lock
import os
import sys
import sqlite3
import uuid

from flask import Flask, jsonify, request
from kazoo.client import KazooClient
from werkzeug.serving import make_server

from chord_client import ChordClient
from demo_coordination import PORTS, REPO, Wire, check_critical_sections, make_cluster, preflight, read_events, require, wait_for
from demo_final import replica_record
from demo_p2p import INITIAL_RING, RECOVERY_SECONDS, placement_problems, ring_problems
from message_protocol import MessageContext
from zk_coordination import ZKCoordination

HOST = "127.0.0.1"
USERS = {10: "Alice", 11: "Bob"}
BASE = f"http://{HOST}"
DOC = Path(__file__).with_name("client_gui.html")


@contextmanager
def demo_stack(runs_dir, hosts, gui_port):
    cluster = make_cluster(runs_dir, hosts)
    zk = KazooClient(hosts=hosts)
    tracker = None
    root_created = False
    cwd = Path.cwd()
    previous_peers = os.environ.get("CHORD_ENTRY_PEERS")
    try:
        cluster.require_free_ports((*PORTS, gui_port))
        try:
            zk.start(timeout=6)
        except Exception as exc:
            raise RuntimeError(f"Start ZooKeeper at {hosts} before opening the demo.") from exc
        zk.ensure_path(cluster.root)
        root_created = True
        os.environ["CHORD_ENTRY_PEERS"] = ",".join(cluster.peer_url(p) for p in INITIAL_RING)
        os.chdir(cluster.dir)
        for i in (1, 2, 3):
            name, port = f"coord-{i}", 5100 + i
            cluster.spawn(name, "coordinator_server.py", ["--name", name, "--port", port])
            cluster.wait_http(name, f"{BASE}:{port}/coordination/status")
        context = MessageContext("demo-gui-monitor")
        tracker = ZKCoordination(context.node_id, context, hosts=hosts, root=cluster.root)
        tracker.start()
        wait_for("elected coordinator", tracker.leader_info)
        cluster.start_ring()

        def start(label, script, port, args=(), env=None):
            cluster.spawn(label, script, args, env=env)
            cluster.wait_http(label, f"{BASE}:{port}/health")

        start("broker", "broker_server.py", 5005)
        start("profile", "profile_server.py", 5001)
        for label, port in (("post-a", 5002), ("post-b", 5006)):
            start(label, "post_server.py", port, env={"POST_PORT": str(port),
                  "CHORD_ENTRY_PEER": cluster.peer_url(INITIAL_RING[0])})
        broker = ("--broker-url", f"{BASE}:5005")
        start("notification", "notification_server.py", 5004, broker)
        start("feed", "feed_server.py", 5003, broker)

        def subscribed():
            logs = cluster.dir / "logs"
            return all("SUBSCRIBED topic=post.created callback=" in (logs / f"{name}.stderr")
                       .read_text(errors="replace") for name in ("feed", "notification"))

        wait_for("Feed and Notification subscriptions", subscribed, 30)
        from client import create_user, process_context
        process_context()
        for uid, name in USERS.items():
            checked(create_user(uid, name))
        yield cluster, tracker
    finally:
        try:
            cluster.stop_all()
        finally:
            try:
                if tracker:
                    tracker.close()
                if root_created and zk.connected:
                    zk.delete(cluster.root, recursive=True)
            finally:
                zk.stop()
                zk.close()
                os.chdir(cwd)
                if previous_peers is None:
                    os.environ.pop("CHORD_ENTRY_PEERS", None)
                else:
                    os.environ["CHORD_ENTRY_PEERS"] = previous_peers


def checked(reply):
    if "error" in reply or reply.get("success") is False:
        message = str(reply.get("error") or "The service rejected the request.")
        raise RuntimeError(message)
    return reply


def create_app(cluster, tracker, gui_port):
    from client import (comment_post, create_post, edit_post, follow, get_feed,
                        get_notifications, like_post)
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 16384
    lock = Lock()
    known_posts = {}
    storage_crashed = False
    coordinator_crashed = False

    def alive(peer):
        process = cluster.procs.get(f"peer_{peer}")
        return process is not None and process.poll() is None

    def replicas(post_id):
        entry = next(p for p in INITIAL_RING if alive(p))
        key = ChordClient.routing_key(post_id)
        wire = Wire(MessageContext("demo-gui-lookup"))
        lookup = wire.ok("POST", cluster.peer_url(entry) + "/lookup", {"key": key})
        owner = lookup["owner"]["id"]
        backup = cluster.state(owner)["successor"]["id"]
        a, b = (replica_record(cluster, peer, post_id) for peer in (owner, backup))
        return {"primary": owner, "backup": backup, "version": a["version"],
                "synced": (owner != backup and a["role"] == "primary"
                           and b["role"] == "backup" and a["value"] == b["value"]
                           and a["version"] == b["version"]),
                "post": a["value"]}

    def state(user):
        posts = checked(get_feed(user))["posts"]
        for post in posts:
            known_posts[post["id"]] = post
        leader = tracker.leader_info()
        return {"posts": sorted({**known_posts, **{p["id"]: p for p in posts}}.values(),
                                key=lambda p: p["id"], reverse=True),
                "feed_ids": [p["id"] for p in posts],
                "notifications": checked(get_notifications(user))["notifications"],
                "leader": leader["node_id"].split(":", 1)[0] if leader else None,
                "generation": leader["generation"] if leader else None,
                "peers": [p for p in INITIAL_RING if alive(p)],
                "storage_crashed": storage_crashed, "coordinator_crashed": coordinator_crashed}

    def commit(post_reply):
        post = checked(post_reply)["post"]
        known_posts[post["id"]] = post
        return post

    @app.before_request
    def same_origin():
        expected = f"{HOST}:{gui_port}"
        if request.host != expected or request.headers.get("Origin") not in (None, f"http://{expected}"):
            return jsonify(error="Open this demo using its printed localhost URL."), 403

    @app.get("/")
    def index():
        return app.response_class(DOC.read_text(encoding="utf-8"), mimetype="text/html")

    @app.post("/api")
    def api():
        nonlocal coordinator_crashed, storage_crashed
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or type(data.get("user")) is not int or data["user"] not in USERS:
            return jsonify(error="Choose Alice or Bob."), 400
        user, action = data["user"], data.get("action")

        def field(key, limit, optional=False):
            value = data.get(key, "")
            if not isinstance(value, str) or len(value) > limit or (not optional and not value.strip()):
                raise ValueError(f"Enter a valid {key} (up to {limit} characters).")
            return value.strip()

        if not isinstance(action, str):
            return jsonify(error="Choose a demo action."), 400
        with lock:
            try:
                note = None
                evidence = None
                pid = data.get("post_id")
                if action in {"like", "comment", "edit", "inspect", "concurrent", "crash_peer"}:
                    if type(pid) is not int or pid not in known_posts:
                        raise ValueError("Select a post first.")
                if action == "follow":
                    target = next(uid for uid in USERS if uid != user)
                    checked(follow(user, target))
                    note = f"{USERS[user]} follows {USERS[target]}."
                elif action == "publish":
                    reply = create_post(user, field("caption", 500), field("content", 500, True))
                    pid = commit(reply)["id"]
                    note = f"Published post #{pid}." if reply.get("event_published") else (
                        f"Published post #{pid}; notification delivery was not confirmed.")
                elif action == "like":
                    commit(like_post(pid, user))
                    note = "Like saved."
                elif action == "comment":
                    commit(comment_post(pid, user, field("comment", 500)))
                    note = "Comment saved."
                elif action == "edit":
                    if known_posts[pid]["author"] != user:
                        raise ValueError("Switch to the author to edit this post.")
                    commit(edit_post(pid, field("caption", 500), field("content", 500, True)))
                    note = "Caption and content saved together."
                elif action == "inspect":
                    pass
                elif action == "concurrent":
                    before = replicas(pid)["post"]
                    gate = Barrier(2)
                    ids = [str(uuid.uuid4()), str(uuid.uuid4())]

                    def edit(index):
                        suffix, port = ("A", 5002) if index == 0 else ("B", 5006)
                        payload = {"caption": f"Concurrent edit {suffix}", "content": f"edit-{suffix.lower()}.jpg"}
                        wire = Wire(MessageContext(f"demo-gui-post-{suffix}"))
                        gate.wait(5)
                        code, reply = wire.call("PUT", f"{BASE}:{port}/posts/{pid}",
                                                payload, ids[index], timeout=35)
                        require(code == 200 and reply.get("post") == dict(before, **payload),
                                f"Post {suffix} did not confirm a complete edit.")
                        return reply["post"]

                    with ThreadPoolExecutor(max_workers=2) as pool:
                        replies = list(pool.map(edit, (0, 1)))
                    check_critical_sections(read_events(cluster.dir), ids)
                    evidence = replicas(pid)
                    require(evidence["post"] in replies and evidence["synced"],
                            "Expected one complete edit on both replicas.")
                    known_posts[pid] = evidence["post"]
                    note = "Both edits completed under exclusive locks. The saved post matches one complete edit."
                elif action == "crash_coordinator":
                    if coordinator_crashed:
                        raise ValueError("This run already demonstrated coordinator failover.")
                    old = tracker.leader_info()
                    require(old, "No ready coordinator to stop.")
                    label = old["node_id"].split(":", 1)[0]
                    require(label in {"coord-1", "coord-2", "coord-3"} and label in cluster.procs,
                            "Not a coordinator started by this demo.")
                    cluster.kill(label)
                    coordinator_crashed = True

                    def replacement():
                        info = tracker.leader_info()
                        return info if info and info["generation"] > old["generation"] else None

                    new = wait_for("replacement coordinator", replacement)
                    note = f"{label} stopped. {new['node_id'].split(':', 1)[0]} took over."
                elif action == "crash_peer":
                    if storage_crashed:
                        raise ValueError("This run only demonstrates one storage-peer failure.")
                    before = replicas(pid)
                    require(before["synced"], "Verify two matching replicas before stopping a peer.")
                    owner = before["primary"]
                    surviving = [peer for peer in INITIAL_RING if peer != owner]
                    cluster.kill(f"peer_{owner}")
                    storage_crashed = True

                    def recovered():
                        if ring_problems(cluster, surviving):
                            return None
                        if placement_problems(cluster, {pid: before["post"]}, surviving):
                            return None
                        try:
                            current = replicas(pid)
                        except (RuntimeError, sqlite3.Error):
                            return None
                        return current if current["synced"] and current["post"] == before["post"] else None

                    evidence = cluster.wait_until("replicated storage recovery", recovered, RECOVERY_SECONDS)
                    known_posts[pid] = before["post"]
                    note = f"Peer {owner} stopped. The post survived and has two matching copies again."
                elif action != "state":
                    return jsonify(error="Unknown action."), 400

                result = state(user)
                if type(pid) is int and pid in known_posts:
                    try:
                        replica = evidence or replicas(pid)
                        result["evidence"] = {key: value for key, value in replica.items() if key != "post"}
                    except (RuntimeError, OSError, StopIteration, ValueError, sqlite3.Error):
                        if action == "inspect":
                            raise
                return jsonify(**result, note=note, selected=pid)
            except ValueError as exc:
                return jsonify(error=str(exc)), 400
            except Exception as exc:
                app.logger.warning("Demo action %s failed: %s", action, exc)
                try:
                    snapshot = state(user)
                except Exception:
                    snapshot = None
                return jsonify(error=str(exc), state=snapshot), 503

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument("--zk-hosts", default=os.getenv("ZK_HOSTS", "127.0.0.1:2181"))
    parser.add_argument("--runs-dir", type=Path, default=REPO / "gui_runs")
    parser.add_argument("--check", action="store_true", help="check dependencies only")
    args = parser.parse_args()
    try:
        preflight()
        if not DOC.is_file():
            raise RuntimeError(f"Missing {DOC.name}.")
        if args.check:
            print("GUI prerequisites and HTML found; ZooKeeper was not contacted.")
            return 0
        print("Starting isolated demo services. Keep this terminal open.", flush=True)
        with demo_stack(args.runs_dir, args.zk_hosts, args.port) as (cluster, tracker):
            app = create_app(cluster, tracker, args.port)
            with make_server(HOST, args.port, app, threaded=False) as server:
                print(f"Open {BASE}:{args.port} in your browser. Press Ctrl+C to stop.", flush=True)
                server.serve_forever()
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        print(f"Demo stopped: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
