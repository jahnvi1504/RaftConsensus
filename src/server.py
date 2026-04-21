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


@app.after_request
def add_cors_headers(response):
    # Allow dashboard app to call node APIs from a different local origin.
    response.headers['Access-Control-Allow-Origin'] = '*'
    response.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    response.headers['Access-Control-Allow-Methods'] = 'GET,POST,OPTIONS'
    return response


@app.route('/health', methods=['GET'])
def health():
    return jsonify({'status': 'ok', 'node': node_name})

# --- CLIENT API ---
@app.route('/put', methods=['POST'])
def put_key():
    data = request.json or {}
    key = data.get('key')
    value = data.get('value')
    if key is None:
        return jsonify({'error': 'Missing key'}), 400

    raft.note_client_activity('client_put', f'PUT key={key}', {'key': key, 'value': value})
    success = raft.replicate(key, value)
    if success:
        return jsonify({'status': 'committed', 'node': node_name, 'leader': raft.get_status().get('leader')})
    else:
        status = raft.get_status()
        return jsonify({
            'error': 'Failed to replicate to majority or not Leader',
            'node': node_name,
            'state': status.get('state'),
            'leader': status.get('leader')
        }), 500

@app.route('/get', methods=['GET'])
def get_key():
    key = request.args.get('key')
    val = db.get(key)
    raft.note_client_activity('client_get', f'GET key={key}', {'key': key, 'value_found': val is not None})
    return jsonify({'key': key, 'value': val, 'node': node_name})


@app.route('/raft/status', methods=['GET'])
def raft_status():
    return jsonify(raft.get_status())


@app.route('/raft/events', methods=['GET'])
def raft_events():
    try:
        since = int(request.args.get('since', '0'))
    except ValueError:
        since = 0
    try:
        limit = int(request.args.get('limit', '120'))
    except ValueError:
        limit = 120

    return jsonify(raft.get_events(since_seq=since, limit=limit))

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