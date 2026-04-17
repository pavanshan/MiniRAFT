# Distributed Real-Time Drawing Board — Mini-RAFT Consensus

A fault-tolerant, real-time collaborative whiteboard backed by a three-node RAFT-like consensus cluster built with Node.js, Express, WebSockets, and Docker.

---

## Architecture

```
Browser(s)
    │  WebSocket
    ▼
┌─────────────┐
│   Gateway   │  :4000  — serves UI, proxies strokes → leader
└──────┬──────┘
       │ HTTP
  ┌────┴────┐
  │         │
  ▼         ▼
┌───────┐ ┌───────┐ ┌───────┐
│replica│ │replica│ │replica│
│   1   │ │   2   │ │   3   │
│:3001  │ │:3002  │ │:3003  │
└───────┘ └───────┘ └───────┘
      └─── Docker raft-net ───┘
```

### Services

| Service   | Role                                                                 |
|-----------|----------------------------------------------------------------------|
| `gateway` | Accepts WebSocket clients, forwards strokes to the current leader, broadcasts committed strokes back to all clients |
| `replica1/2/3` | Implements Mini-RAFT: leader election, log replication, majority-quorum commit, catch-up sync |

---

## Mini-RAFT Protocol

### States
- **FOLLOWER** — waits for heartbeats; starts election if timeout fires
- **CANDIDATE** — requests votes from peers; wins with majority (≥ 2/3)
- **LEADER** — sends heartbeats every 150 ms; handles all writes

### Timings
| Parameter          | Value        |
|--------------------|--------------|
| Election timeout   | 500–800 ms (random) |
| Heartbeat interval | 150 ms       |
| RPC timeout        | 400 ms       |

### Log Entry Flow
```
Client draw → Gateway WS → POST /stroke (leader)
   → leader appends entry
   → leader sends AppendEntries to both followers
   → each follower appends and ACKs
   → leader counts ACKs (need ≥ 2 total)
   → leader commits entry, advances commitIndex
   → leader POST /broadcast → gateway → all WS clients
```

### Catch-Up (Restarted Node)
1. Node restarts with empty log (state = FOLLOWER)
2. Receives heartbeat; detects it is behind (`leaderCommitIndex > log.length`)
3. Calls `GET /sync-log?from=0` on the leader
4. Leader responds with all committed entries from that index
5. Follower appends entries, advances commitIndex — now in sync

### RPC Endpoints (per replica)
| Endpoint              | Called by   | Purpose                              |
|-----------------------|-------------|--------------------------------------|
| `POST /request-vote`  | Candidates  | Request vote in an election          |
| `POST /append-entries`| Leader      | Replicate log entries                |
| `POST /heartbeat`     | Leader      | Maintain authority, advance commit   |
| `GET  /sync-log`      | Followers   | Pull missing committed entries       |
| `POST /stroke`        | Gateway     | Submit a new drawing stroke (leader only) |
| `POST /clear`         | Gateway     | Clear the canvas (leader only)       |
| `GET  /status`        | Gateway/debug| Node state, term, log length        |
| `GET  /health`        | Docker      | Health-check probe                   |

---

## Quick Start

### Prerequisites
- Docker ≥ 20.x
- Docker Compose ≥ 2.x

### Start the cluster

```bash
docker compose up --build
```

Open **http://localhost:4000** in one or more browser tabs and start drawing.

### Tear down

```bash
docker compose down
```

---

## Testing Scenarios

### 1. Normal drawing
Open multiple tabs at `http://localhost:4000`. Draw in one tab — strokes appear in all others in real time.

### 2. Kill the leader
```bash
# Find current leader
curl http://localhost:3001/status | jq .state
curl http://localhost:3002/status | jq .state
curl http://localhost:3003/status | jq .state

# Kill it (replace N with 1/2/3)
docker stop replicaN
```
Within ~800 ms the remaining two replicas elect a new leader. The gateway re-discovers it within 1 s. **Canvas state is preserved; clients stay connected.**

Restart it:
```bash
docker start replicaN
```
The node rejoins as a follower, catches up via `/sync-log`, and participates normally.

### 3. Hot-reload (edit source file)
```bash
# Edit any replica's source — nodemon detects the change and restarts it
echo " " >> replica2/server.js
```
The container restarts, the other two replicas continue as majority, a new election fires (or the existing leader re-announces itself). **Zero downtime.**

### 4. Kill two replicas (majority lost)
```bash
docker stop replica2 replica3
```
With only one node alive, no majority can form — the leader steps down and the system stops accepting strokes (correctly returns 503). No data is lost. Restart the containers:
```bash
docker start replica2 replica3
```
Majority is restored and the cluster resumes immediately.

### 5. Rapid chaos
```bash
# Kill and restart random replicas in a loop
for i in 1 2 3 2 1 3; do
  docker restart replica$i &
  sleep 0.4
done
```

### 6. Monitor logs
```bash
# All services
docker compose logs -f

# Just one replica
docker compose logs -f replica1
```

---

## API Quick Reference

### Gateway REST
```
GET  http://localhost:4000/status    → {leaderUrl, clients, strokes}
GET  http://localhost:4000/health    → {ok: true}
```

### Replica REST (debug)
```
GET  http://localhost:300N/status    → full node state
GET  http://localhost:300N/log       → full log dump
GET  http://localhost:300N/health    → {ok, state, term}
```

---

## Project Structure

```
distributed-drawing-board/
├── docker-compose.yml
├── README.md
├── gateway/
│   ├── Dockerfile
│   ├── package.json
│   ├── server.js           ← WebSocket hub + leader proxy
│   └── public/
│       └── index.html      ← Drawing canvas UI
├── replica1/
│   ├── Dockerfile
│   ├── package.json
│   └── server.js           ← Full RAFT implementation
├── replica2/               ← Identical code, different NODE_ID env var
│   └── ...
└── replica3/
    └── ...
```

---

## Cloud Computing Concepts Demonstrated

| Concept | Where |
|---------|-------|
| RAFT Consensus / Leader Election | `replica*/server.js` state machine |
| Majority Quorum Commit | `POST /stroke` — waits for ≥2 ACKs |
| Log Replication | `AppendEntries` RPC |
| Catch-Up / State Sync | `GET /sync-log` + `triggerCatchUp()` |
| Zero-Downtime Rolling Update | nodemon + bind-mount hot-reload |
| Fault Tolerance | Gateway re-discovery loop, `restart: unless-stopped` |
| Service Discovery | Gateway polls `/status` on all replicas |
| Real-Time Collaboration | WebSocket broadcast on commit |
| Containerisation | Docker multi-service, isolated network |
| Observability | Structured console logs with term/state/nodeId |
