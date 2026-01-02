import sys
import os
from flask import Flask, request, jsonify
from kv_store import KVStore
from raft import RaftNode

app = Flask(__name__)

# CONFIGURATION
# Docker Usage: python src/server.py 5000 node2:5000 node3:5000
my_port = int(sys.argv[1])
peers = sys.argv[2:] # List of strings: ["node2:5000", "node3:5000"]

# In Docker, HOSTNAME is set automatically (e.g., "node1")
node_name = os.getenv('HOSTNAME', f"Node_{my_port}")

print(f"🚀 Starting {node_name} on port {my_port}")
print(f"   Peers: {peers}")

# 1. Init Database (Save to /data folder for persistence)
db = KVStore(name=node_name, log_file=f"/data/{node_name}.log")

# 2. Init Raft
raft = RaftNode(my_port, peers, node_name, state_machine=db)

# --- CLIENT API ---
@app.route('/put', methods=['POST'])
def put_key():
    data = request.json
    success = raft.replicate(data['key'], data['value'])
    if success:
        return jsonify({'status': 'committed', 'node': node_name})
    else:
        return jsonify({'error': 'Failed to replicate to majority or not Leader'}), 500

@app.route('/get', methods=['GET'])
def get_key():
    val = db.get(request.args.get('key'))
    return jsonify({'key': request.args.get('key'), 'value': val, 'node': node_name})

# --- RAFT INTERNAL API ---
@app.route('/raft/append_entries', methods=['POST'])
def append_entries():
    data = request.json
    success = raft.handle_append_entries(data['term'], data['leader_id'], data['entries'], data['leader_commit'])
    return jsonify({'success': success})

@app.route('/raft/request_vote', methods=['POST'])
def request_vote():
    data = request.json
    vote = raft.handle_request_vote(data['term'], data['candidate_id'])
    return jsonify({'vote_granted': vote})

if __name__ == '__main__':
    # Listen on 0.0.0.0 to accept connections from outside the container
    app.run(host='0.0.0.0', port=my_port, debug=False)