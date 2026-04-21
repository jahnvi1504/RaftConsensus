# ATLAS-KV: Distributed Key-Value Store

A fault-tolerant, distributed key-value database implementing the Raft consensus algorithm for strong consistency and high availability.

## 🎯 Features

- **Raft Consensus Protocol**: Leader election and log replication for distributed consistency
- **Fault Tolerance**: Survives node failures with automatic leader failover (2-4 second election timeout)
- **Write-Ahead Logging (WAL)**: Durable persistence with crash recovery using `fsync()`
- **Strong Consistency**: Writes require majority quorum before acknowledgment
- **Containerized Deployment**: Docker Compose orchestration for easy multi-node setup
- **HTTP API**: Simple REST interface for client operations

## 🏗️ Architecture

```
┌─────────────────────────────────────────────┐
│           Client Applications               │
└──────────────┬──────────────────────────────┘
               │ HTTP API
        ┌──────┴──────┬──────────┐
        │             │          │
    ┌───▼──┐      ┌───▼──┐   ┌───▼──┐
    │Node 1│      │Node 2│   │Node 3│
    │(5001)│      │(5002)│   │(5003)│
    └───┬──┘      └───┬──┘   └───┬──┘
        │             │          │
        └─────────────┴──────────┘
         Raft Consensus Network
```

### Components

- **`server.py`**: Flask HTTP server exposing client and Raft internal APIs
- **`raft.py`**: Raft consensus implementation (leader election, log replication, commit logic)
- **`kv_store.py`**: Persistent key-value storage engine with WAL for durability

## 🚀 Quick Start

### Prerequisites

- Docker Desktop installed and running
- Python 3.9+ (for local development)

### Running with Docker (Recommended)

```bash
# Start the 3-node cluster
docker compose up --build

# The cluster will be available at:
# - Node 1 (Leader): http://localhost:5001
# - Node 2: http://localhost:5002
# - Node 3: http://localhost:5003
```

### Live Demo Dashboard

```bash
# In a new terminal, serve the UI
python -m http.server 8080 -d ui

# Open in browser
# http://localhost:8080/dashboard.html
```

The dashboard shows:
- Node liveness and current role (LEADER/FOLLOWER/CANDIDATE)
- Leader selection changes and Raft term
- Commit index and log activity timeline
- Interactive PUT/GET demo controls

Telemetry endpoints used by the UI:
- `GET /raft/status`
- `GET /raft/events?since=<seq>&limit=<n>`
- `GET /health`

### Running Locally (Development)

```bash
# Terminal 1: Start Node 1
python3 src/server.py 5001 5002 5003

# Terminal 2: Start Node 2
python3 src/server.py 5002 5001 5003

# Terminal 3: Start Node 3
python3 src/server.py 5003 5001 5002
```

## 📡 API Reference

### Write Operation (PUT)

Write a key-value pair. Requires majority consensus.

```bash
curl -X POST http://localhost:5001/put \
  -H "Content-Type: application/json" \
  -d '{"key": "username", "value": "alice"}'
```

**Response:**
```json
{
  "status": "committed",
  "node": "node1"
}
```

### Read Operation (GET)

Read a value by key. Can query any node.

```bash
curl http://localhost:5002/get?key=username
```

**Response:**
```json
{
  "key": "username",
  "value": "alice",
  "node": "node2"
}
```

## 🔬 Testing Fault Tolerance

### Simulate Node Failure

```bash
# Stop a follower node
docker stop node2

# Writes still succeed (2/3 nodes available = majority)
curl -X POST http://localhost:5001/put \
  -H "Content-Type: application/json" \
  -d '{"key": "test", "value": "resilient"}'

# Restart the node - it will catch up automatically
docker start node2
```

### Simulate Leader Failure

```bash
# Find and stop the leader (check logs for "👑 Elected Leader")
docker logs node1 | grep "Elected Leader"
docker stop node1

# A new leader will be elected within 2-4 seconds
# Continue operations with the new leader
curl -X POST http://localhost:5002/put \
  -H "Content-Type: application/json" \
  -d '{"key": "failover", "value": "success"}'
```

## 🗂️ Data Persistence

Data is persisted using Write-Ahead Logging (WAL):

- **Docker**: Logs stored in `./logs/` directory (mounted volume)
- **Local**: Logs stored as `Node_<port>.log` in the working directory

```bash
# View persisted data
cat logs/node1.log
```

Example log entry:
```json
{"key": "username", "value": "alice"}
{"key": "test", "value": "resilient"}
```

## 📊 Monitoring

### View Cluster Logs

```bash
# Follow all container logs
docker compose logs -f

# View specific node
docker logs -f node1
```

### Check Running Containers

```bash
docker ps
```

### Inspect Leader Elections

Look for these log messages:
- `💀 Timeout! Starting election...` - Node starts election
- `👑 Elected Leader for Term X` - Node becomes leader
- `📝 Logged index X: key=value` - Write operation logged
- `💾 COMMITTING index X: key` - Write committed to storage

## 🛠️ Configuration

### Election Timeout

Randomized between 2-4 seconds (configured in `raft.py`):

```python
self.timeout = random.uniform(2.0, 4.0)
```

### Heartbeat Interval

Leader sends heartbeats every 500ms:

```python
if elapsed > 0.5:  # Send heartbeats every 500ms
    self._broadcast_entries()
```

### Replication Timeout

Writes wait up to 3 seconds for majority consensus:

```python
while time.time() - start < 3:  # 3s timeout
    if self.commit_index >= target_index:
        return True
```

## 🐛 Troubleshooting

### Leader Election Takes Too Long

**Symptoms**: Cluster doesn't elect a leader or takes >10 seconds

**Solutions**:
- Ensure all 3 nodes are running: `docker ps`
- Check network connectivity between containers
- Verify no port conflicts: `lsof -i :5001-5003`
- Review logs for errors: `docker compose logs`

### Write Operations Fail

**Symptoms**: PUT requests return 500 error

**Causes**:
- Node is not the leader (redirect to current leader)
- Insufficient nodes for majority (need 2/3 nodes up)
- Network partition between nodes

**Debug**:
```bash
# Check which node is leader
docker compose logs | grep "Elected Leader"

# Verify majority nodes are running
docker ps | grep atlas-kv
```

### Data Not Persisting

**Symptoms**: Data lost after container restart

**Solutions**:
- Ensure `./logs` volume is mounted correctly
- Check file permissions on host directory
- Verify `fsync()` calls in WAL (see `kv_store.py`)

## 📚 Learn More

### Raft Consensus

This implementation follows the Raft consensus algorithm for distributed systems:

1. **Leader Election**: Followers timeout and start elections; candidate with majority votes becomes leader
2. **Log Replication**: Leader receives writes, replicates to followers, commits on majority acknowledgment
3. **Safety**: Committed entries are durable and will never be lost

Learn more: [Raft Paper](https://raft.github.io/raft.pdf) | [Visualization](https://raft.github.io/)

### Production Considerations

This is an educational implementation. For production use, consider:

- **Log Compaction**: Implement snapshotting to prevent unbounded log growth
- **TLS Encryption**: Secure inter-node and client communication
- **Authentication**: Add API key/token validation
- **Metrics**: Export Prometheus metrics for observability
- **Configuration Management**: Externalize timeouts and cluster topology
- **Partial Networking**: Handle split-brain scenarios with network partitions

## 📝 License

MIT License - Educational project demonstrating distributed systems concepts.

## 🤝 Contributing

Built as part of the ATLAS project exploring distributed database fundamentals.

---

**Project Structure:**
```
atlas-kv/
├── src/
│   ├── server.py      # HTTP API server
│   ├── raft.py        # Raft consensus logic
│   └── kv_store.py    # Persistent storage engine
├── logs/              # WAL files (Docker volume)
├── Dockerfile         # Container image definition
├── docker-compose.yml # Multi-node orchestration
└── README.md          # This file
```
