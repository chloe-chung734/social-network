# Interactive user workflow demo

This runs the real local services and gives you a browser interface for recording the final presentation. The existing verification dashboard and backend are unchanged.

1. Start ZooKeeper on 127.0.0.1:2181. See MILESTONE_5_README.md for startup and dependency instructions. Do not start the application services separately.
2. From the project folder, run:
    
       py -3.13 client_gui.py
    
3. Open http://127.0.0.1:8081. Leave the terminal running. Press Ctrl+C to stop this run's services.
4. Switch to Bob and click **Follow Alice**. Switch back to Alice and publish a post.
5. Switch to Bob and show the real feed and new-post notification. Like and comment. Switch to Alice to show those notifications and edit the post.
6. Use **Check replicas** to show the post's primary, backup, and matched version. **Run competing edits** sends two real edits through Post A and Post B and checks exclusive locking and a complete replicated result.
7. Stop the elected coordinator and wait for its replacement. Stop the selected post's primary peer and wait for storage recovery. Show that Bob can still retrieve the post, then edit it as Alice and check the replicas again.

The process and storage failure buttons only affect processes started by this run. Temporary test accounts, peer data, and logs are isolated in gui_runs/. ZooKeeper stays running after the GUI exits. The GUI is local-only and intentionally has no production authentication. The existing demo_final.py remains the separate source for controlled rollback and failure-with-an-outstanding-lock verification. Do not commit gui_runs/ artifacts.
