# Milestone 5: Replication, Transactions, and Fault Tolerance

This milestone adds a post-update transaction and demonstrates replicated storage, consistency, fault detection, and recovery in our distributed social-network application.

The final demo combines the existing communication, Chord lookup, vector clocks, and coordination mechanisms with post editing and storage failover.

## 1. Required Software

- **Python 3.13**
- **ZooKeeper**, running at `127.0.0.1:2181`
- **Flask**, **requests**, **Kazoo**, and **pytest**
- **VS Code** or another editor for running Python and viewing logs

SQLite is included with Python.

ZooKeeper can run through Docker or a direct installation. Docker Desktop is only required when using the included Docker Compose configuration. A direct ZooKeeper installation requires Java.

The commands below use Windows PowerShell and should be run from the project's root folder.

## 2. How to Install Dependencies

Open a terminal in the `social-network` project folder and run:

```powershell
py -3.13 -m pip install flask requests -r requirements-coordination.txt
```

Check that the demo's required modules are available:

```powershell
py -3.13 demo_final.py --check
```

This command checks module availability. It does not start the services, verify ZooKeeper connectivity, or run the demonstration.

## 3. How to Start the Services

**Only ZooKeeper needs to be started separately.** The `demo_final.py` script uses the existing coordination demo to start all application services automatically.

If ZooKeeper is already running, continue to Section 4.

If using Docker, start Docker Desktop and run:

```powershell
docker compose -f compose.zookeeper.yml up -d
```

If using a direct ZooKeeper installation, start it using that installation's startup command and leave it running during the demo.

The demo automatically starts:

| Service | Purpose | Port |
|---|---|---|
| Three coordinator candidates | Elect a leader and manage distributed lock requests | 5101–5103 |
| Four Chord peers | Store primary and backup records in separate SQLite databases | 7004, 7012, 7020, 7028 |
| Profile | Provide user and following information | 5001 |
| Post A and Post B | Process post creation, likes, and competing post edits | 5002, 5006 |
| Feed | Retrieve posts and receive published events | 5003, 6003 |
| Notification | Process notification events | 5004 |
| Broker | Distribute published events to subscribers | 5005 |

Do not start these application services manually before running the demo. Their ports must be available so the script can start its own processes.

You do not need to run `demo_coordination.py` separately.

## 4. How to Run the Demo

With ZooKeeper running, open `demo_final.py` in VS Code and select **Run Python File in Terminal**. Use the Python interpreter where the dependencies were installed.

Alternatively, run:

```powershell
py -3.13 demo_final.py
```

The script automatically:

1. Starts the coordinators, Chord peers, and application services.
2. Verifies that one coordinator leader is elected.
3. Creates a post and checks delivery to Feed and Notification through the broker.
4. Sends competing like requests through Post A and Post B.
5. Checks distributed mutual exclusion and vector-clock ordering.
6. Stops the active coordinator while a writer holds the lock and two requests are waiting.
7. Verifies that the replacement coordinator preserves the lock holder and waiting queue.
8. Sends competing post edits through Post A and Post B.
9. Checks that each edit updates the content and caption together while preserving other post fields.
10. Rejects an invalid edit and verifies that the stored post remains unchanged.
11. Injects a failure before commit in an isolated SQLite database and verifies rollback.
12. Uses Chord lookup to identify the post's primary owner.
13. Confirms that the primary and backup contain matching post data and versions.
14. Terminates the primary storage peer.
15. Waits for the successor to detect the failure, take over, and restore backup placement.
16. Verifies lookup fallback when a client initially contacts the failed peer.
17. Retrieves the post through Feed and performs another replicated update after recovery.

The terminal may remain quiet during startup and coordination checks while services write their logs.

A successful complete run prints:

```text
PASS: evidence in <run-folder>
```

Individual `PASS:` messages describe intermediate checks. Confirm that the final result and `summary.json` both report success.

The script stops its application processes when finished. ZooKeeper remains running separately.

### Viewing the Demo Results

In VS Code Explorer, open `final_runs`, then open the run folder identified in the terminal.

Each run uses a separate data directory and ZooKeeper coordination namespace.

| File or folder | Evidence |
|---|---|
| `summary.json` | Overall status, completed checks, transaction results, replica comparisons, and timestamps |
| `logs/post-a.clock.jsonl` | Post A's lock and post-update events |
| `logs/post-b.clock.jsonl` | Post B's lock and post-update events |
| `logs/coord-1.clock.jsonl` | Coordinator 1's election and lock events |
| `logs/coord-2.clock.jsonl` | Coordinator 2's election and lock events |
| `logs/coord-3.clock.jsonl` | Coordinator 3's election and lock events |
| `logs/peer_<id>.log` | Chord lookup, replication, failure detection, and recovery events |
| `logs/demo-controller.clock.jsonl` | Controller message events and entry-peer fallback |
| `logs/*.stderr` | Service startup output and errors |
| `peer_data/<id>/peer_<id>.db` | Each Chord peer's separate database |
| `rollback_check/peer_1.db` | Isolated database used for the rollback demonstration |

Useful sections in `summary.json` include:

- `checks`
- `rollback`
- `lookup_before_crash`
- `replicas_before_crash`
- `replicas_after_recovery`
- `final_post`
- `exchanges`
- `limitations`

Use **Ctrl+F** in the logs to locate:

- `POST_UPDATE_BEGIN`
- `POST_UPDATE_CONFIRMED`
- `CS_ENTER`
- `CS_EXIT`
- `RECORD_PUT`
- `PREDECESSOR_UNREACHABLE`
- `RECOVERY_START`
- `RECOVERY_COMPLETE`
- `CHORD_ENTRY_UNAVAILABLE`
- `LEADER_READY`
- `STATE_RECOVERED`

## 5. Replication and Consistency Strategy

The system uses **primary-backup replication** for Chord records.

Each record has a primary owner determined by its routing key. The owner's successor stores a backup in its own SQLite database.

For a write:

1. Chord lookup identifies the current owner.
2. The owner saves the record locally.
3. The owner sends the updated record and version to its successor.
4. The write reports success after the backup confirms storage.

This is synchronous acknowledgment: the application waits for confirmation from both copies before reporting success.

Post writers use the existing distributed lock to serialize competing updates. Reads are routed to the current owner. Replicated records carry versions so older copies do not overwrite newer data.

This does not make every operation across the entire application one atomic transaction.

If a write's response is lost, the update may already have been stored. The system reports an unknown outcome and does not automatically replay the mutation.

## 6. Post-Update Transaction

The transaction updates an existing post's content/image URL and caption together.

Example:

| Field | Before | After |
|---|---|---|
| Content/image URL | `old.jpg` | `new.jpg` |
| Caption | `Old caption` | `Updated caption` |

The Post service:

1. Validates the request.
2. Acquires the distributed post-write lock.
3. Retrieves the current post.
4. Builds the updated post while preserving its ID, author, timestamp, likes, and comments.
5. Saves the complete record through the owner's SQLite transaction.
6. Waits for backup confirmation.
7. Releases the lock and returns the updated post.

SQLite provides local commit and rollback. The complete post record is saved atomically on each peer.

The rollback demonstration uses an isolated database and injects a failure after a row write but before commit. It verifies that the original record and version remain unchanged.

This is a **local atomic transaction followed by replication**, not a distributed two-phase commit transaction.

The update endpoint is:

```text
PUT /posts/<post_id>
```

The client also supports:

```powershell
py -3.13 client.py edit-post 1 "Updated caption" "new-photo.jpg"
```

This command requires services to be running and the specified post to exist. Replace `1` with the actual post ID. The automated demo performs its own edits and stops its services when finished.

## 7. Fault Detection and Recovery

Each Chord peer periodically checks its predecessor.

After repeated failed checks, the successor begins recovery:

1. Promotes the failed predecessor's backup records to primary records.
2. Repairs ring links around the failed peer.
3. Creates replacement backups on its successor.
4. Restores affected backup placement and refreshes routing information.

The demo verifies that an acknowledged post update survives the primary peer's crash.

It also verifies that:

- A client can use another entry peer when its first entry peer is unavailable.
- Feed can retrieve the post after recovery.
- A new post update can be stored and replicated after recovery.

The script demonstrates failover to surviving peers. It does not restart the crashed storage peer.

## 8. How to Reproduce the Test Cases

### Repeat the Complete Demonstration

Keep ZooKeeper running and run:

```powershell
py -3.13 demo_final.py
```

Each run creates a separate results folder.

| Test case | Expected result |
|---|---|
| Service communication | Post creation reaches Feed and Notification through the broker |
| P2P lookup | Chord identifies the post's owner |
| Concurrent likes | Expected likes are preserved |
| Coordinator failure | A replacement preserves the active holder and waiting queue |
| Concurrent post edits | The final post contains one complete edit without mixed fields |
| Invalid edit | The request is rejected and stored data remains unchanged |
| Local transaction rollback | The injected failure preserves the original record and version |
| Replication | Primary and backup values and versions match |
| Primary storage failure | The successor detects the failure and takes over |
| Entry-peer fallback | Lookup succeeds through another configured entry peer |
| Continued operation | Feed retrieval and another replicated update succeed after recovery |

### Run the Focused Automated Tests

Run the transaction and entry-peer fallback tests:

```powershell
py -3.13 -m pytest -q test_post_update.py test_chord_fallback.py
```

These tests do not require a running ZooKeeper server or manually started application services.

Run the real-process post-update and storage-failover test:

```powershell
py -3.13 -m pytest -q test_post_update_integration.py
```

This test starts its own Chord peers, Profile, Post, and Feed services. It tests storage failover with distributed coordination disabled. Use `demo_final.py` to exercise the combined system with ZooKeeper coordination enabled.

Do not run the integration test and the full demo simultaneously because they use overlapping ports.

## 9. Limitations

- The storage failure scenario covers one peer crashing after acknowledged writes while the remaining peers and ZooKeeper stay available.
- Multiple simultaneous storage failures and network partitions are outside the demonstrated scope.
- Failover takes time; requests may fail while recovery is in progress.
- ZooKeeper runs as one server in the supplied configuration. ZooKeeper server failure is not covered.
- Profile, Feed, Broker, and Notification are not replicated by this milestone.
- Post editing is locally atomic, but replication is a separate step.
- Post creation and deletion involve multiple records and are not distributed atomic transactions.
- Unknown write outcomes are not automatically retried.
- A Post process failing while holding the distributed lock requires separate recovery handling.
- Rollback is demonstrated in an isolated SQLite database, not by crashing a live Post process midway through a transaction.