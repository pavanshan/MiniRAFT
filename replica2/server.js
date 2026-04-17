/**
 * RAFT Replica Node
 * ─────────────────
 * Implements a Mini-RAFT consensus protocol:
 *   • Follower → Candidate → Leader state machine
 *   • Randomised election timeout (500–800 ms)
 *   • Heartbeat interval (150 ms)
 *   • Log replication with majority quorum commit
 *   • Catch-up synchronisation for restarted / lagging nodes
 *   • Zero-downtime via nodemon bind-mount hot-reload
 *
 * Environment variables
 *   NODE_ID     – unique id of this replica (e.g. replica1)
 *   PORT        – HTTP port to listen on
 *   PEERS       – comma-separated URLs of the other replicas
 *   GATEWAY_URL – base URL of the gateway service
 */

'use strict';

const express = require('express');
const axios   = require('axios');

const app = express();
app.use(express.json());

// ─────────────────────────────── Config ───────────────────────────────────

const NODE_ID     = process.env.NODE_ID     || 'replica?';
const PORT        = parseInt(process.env.PORT || '3001', 10);
const PEERS       = process.env.PEERS
  ? process.env.PEERS.split(',').map(s => s.trim()).filter(Boolean)
  : [];
const GATEWAY_URL = process.env.GATEWAY_URL || 'http://gateway:4000';
const CLUSTER_SIZE = PEERS.length + 1;           // total nodes including self
const MAJORITY     = Math.floor(CLUSTER_SIZE / 2) + 1;

const HEARTBEAT_MS       = 150;
const ELECTION_MIN_MS    = 500;
const ELECTION_MAX_MS    = 800;
const RPC_TIMEOUT_MS     = 400;
const SYNC_TIMEOUT_MS    = 1500;

// ─────────────────────────────── RAFT State ───────────────────────────────

const State = Object.freeze({ FOLLOWER: 'FOLLOWER', CANDIDATE: 'CANDIDATE', LEADER: 'LEADER' });

let state       = State.FOLLOWER;
let currentTerm = 0;
let votedFor    = null;          // nodeId voted for in currentTerm
let log         = [];            // [{term, index, data:{type, stroke?}}]
let commitIndex = -1;            // highest index known to be committed
let leaderId    = null;          // id of the current known leader
let leaderUrl   = null;          // http URL of the current known leader

let electionTimer   = null;
let heartbeatTimer  = null;
let catchUpPending  = false;

// ─────────────────────────────── Helpers ──────────────────────────────────

const sleep = ms => new Promise(r => setTimeout(r, ms));

function randElectionTimeout() {
  return ELECTION_MIN_MS + Math.floor(Math.random() * (ELECTION_MAX_MS - ELECTION_MIN_MS));
}

function L(msg) {
  console.log(`[${NODE_ID}][term:${currentTerm}][${state}] ${msg}`);
}

// ─────────────────────────────── Timer Control ────────────────────────────

function resetElectionTimer() {
  clearTimeout(electionTimer);
  electionTimer = setTimeout(() => {
    if (state !== State.LEADER) {
      L('Election timeout fired → starting election');
      startElection();
    }
  }, randElectionTimeout());
}

function stopElectionTimer()  { clearTimeout(electionTimer);  electionTimer  = null; }
function stopHeartbeatTimer() { clearInterval(heartbeatTimer); heartbeatTimer = null; }

// ─────────────────────────────── State Transitions ────────────────────────

function becomeFollower(term, newLeaderId = null, newLeaderUrl = null) {
  const prev = state;
  state       = State.FOLLOWER;
  currentTerm = term;
  votedFor    = null;

  if (newLeaderId) { leaderId  = newLeaderId; }
  if (newLeaderUrl){ leaderUrl = newLeaderUrl; }

  stopHeartbeatTimer();
  resetElectionTimer();

  if (prev !== State.FOLLOWER) {
    L(`→ FOLLOWER (was ${prev}), leader=${leaderId}`);
  }
}

async function startElection() {
  state       = State.CANDIDATE;
  currentTerm += 1;
  votedFor    = NODE_ID;
  leaderId    = null;
  leaderUrl   = null;

  L(`🗳  Starting election`);
  resetElectionTimer(); // Re-arm in case of split vote

  const lastLogIndex = log.length - 1;
  const lastLogTerm  = lastLogIndex >= 0 ? log[lastLogIndex].term : 0;

  // Send RequestVote to all peers in parallel
  const results = await Promise.allSettled(
    PEERS.map(peer =>
      axios.post(`${peer}/request-vote`, {
        term: currentTerm,
        candidateId: NODE_ID,
        lastLogIndex,
        lastLogTerm,
      }, { timeout: RPC_TIMEOUT_MS })
        .then(r => r.data)
        .catch(() => ({ voteGranted: false, term: 0 }))
    )
  );

  if (state !== State.CANDIDATE) {
    L('No longer candidate, dropping election result');
    return;
  }

  let votes = 1; // vote for self
  for (const r of results) {
    if (r.status !== 'fulfilled') continue;
    const { term: peerTerm, voteGranted } = r.value;
    if (peerTerm > currentTerm) {
      L(`Peer has higher term (${peerTerm}), stepping down`);
      becomeFollower(peerTerm);
      return;
    }
    if (voteGranted) votes++;
  }

  L(`Election: ${votes}/${CLUSTER_SIZE} votes (need ${MAJORITY})`);

  if (votes >= MAJORITY) {
    becomeLeader();
  } else {
    L('Split vote or loss — reverting to follower');
    becomeFollower(currentTerm);
  }
}

function becomeLeader() {
  if (state !== State.CANDIDATE) return;
  state    = State.LEADER;
  leaderId = NODE_ID;
  leaderUrl = `http://${NODE_ID}:${PORT}`;

  stopElectionTimer();

  L(`👑 Became LEADER`);

  // Immediately send heartbeats; then schedule repeating
  sendHeartbeats();
  heartbeatTimer = setInterval(sendHeartbeats, HEARTBEAT_MS);

  // Tell the gateway who the new leader is
  notifyGateway();
}

// ─────────────────────────────── Heartbeats ───────────────────────────────

async function sendHeartbeats() {
  if (state !== State.LEADER) { stopHeartbeatTimer(); return; }

  await Promise.allSettled(
    PEERS.map(peer =>
      axios.post(`${peer}/heartbeat`, {
        term:      currentTerm,
        leaderId:  NODE_ID,
        leaderUrl: `http://${NODE_ID}:${PORT}`,
        commitIndex,
      }, { timeout: 200 })
        .then(r => {
          if (r.data?.term > currentTerm) becomeFollower(r.data.term);
        })
        .catch(() => {})
    )
  );
}

// ─────────────────────────────── Gateway notification ─────────────────────

async function notifyGateway() {
  try {
    await axios.post(`${GATEWAY_URL}/leader`, {
      leaderId,
      leaderUrl: `http://${NODE_ID}:${PORT}`,
      term: currentTerm,
    }, { timeout: 800 });
    L('Notified gateway of leadership');
  } catch (e) {
    L(`Gateway notification failed: ${e.message}`);
  }
}

// ─────────────────────────────── Catch-Up Sync ────────────────────────────

/**
 * Follower calls the leader's /sync-log endpoint to retrieve all committed
 * entries from a given index onward (catch-up after restart or network gap).
 */
async function triggerCatchUp(targetLeaderUrl) {
  if (state === State.LEADER || catchUpPending) return;
  const url = targetLeaderUrl || leaderUrl;
  if (!url) return;

  catchUpPending = true;
  try {
    L(`Catching up from ${url}, have ${log.length} entries`);
    const res = await axios.get(`${url}/sync-log?from=${log.length}`, { timeout: SYNC_TIMEOUT_MS });
    const { entries, commitIndex: lci } = res.data;

    if (entries?.length > 0) {
      log.push(...entries);
      commitIndex = Math.min(lci ?? commitIndex, log.length - 1);
      L(`Catch-up complete: +${entries.length} entries, commitIndex=${commitIndex}`);
    }
  } catch (e) {
    L(`Catch-up failed: ${e.message}`);
  } finally {
    catchUpPending = false;
  }
}

// ─────────────────────────────── RPC: RequestVote ─────────────────────────

app.post('/request-vote', (req, res) => {
  const { term, candidateId, lastLogIndex, lastLogTerm } = req.body;

  // Reject stale candidates
  if (term < currentTerm) {
    L(`Denied vote to ${candidateId} (stale term ${term} < ${currentTerm})`);
    return res.json({ term: currentTerm, voteGranted: false });
  }

  // Step down if we see a newer term
  if (term > currentTerm) becomeFollower(term);

  // Log up-to-date check (§5.4.1 of RAFT paper)
  const myLLI  = log.length - 1;
  const myLLT  = myLLI >= 0 ? log[myLLI].term : 0;
  const logOk  = lastLogTerm > myLLT ||
                 (lastLogTerm === myLLT && lastLogIndex >= myLLI);

  if ((votedFor === null || votedFor === candidateId) && logOk) {
    votedFor = candidateId;
    resetElectionTimer();
    L(`Granted vote to ${candidateId}`);
    return res.json({ term: currentTerm, voteGranted: true });
  }

  L(`Denied vote to ${candidateId} (votedFor=${votedFor}, logOk=${logOk})`);
  return res.json({ term: currentTerm, voteGranted: false });
});

// ─────────────────────────────── RPC: AppendEntries ───────────────────────

app.post('/append-entries', (req, res) => {
  const { term, leaderId: lid, leaderUrl: lurl, entries, prevLogIndex, prevLogTerm, commitIndex: lci } = req.body;

  // Reject stale leaders
  if (term < currentTerm) {
    return res.json({ term: currentTerm, success: false, logLength: log.length });
  }

  // Accept a valid leader; reset election timer
  if (term > currentTerm || state !== State.FOLLOWER) {
    becomeFollower(term, lid, lurl);
  } else {
    leaderId   = lid;
    if (lurl) leaderUrl = lurl;
    resetElectionTimer();
  }

  // Consistency check: do we have the entry at prevLogIndex with matching term?
  if (prevLogIndex >= 0) {
    if (log.length <= prevLogIndex) {
      // We're missing entries — request catch-up
      L(`Missing entries (have ${log.length}, need prevLogIndex=${prevLogIndex}), scheduling catch-up`);
      triggerCatchUp(lurl);
      return res.json({ term: currentTerm, success: false, logLength: log.length });
    }
    if (log[prevLogIndex].term !== prevLogTerm) {
      L(`Conflicting entry at ${prevLogIndex}: mine=${log[prevLogIndex].term} leader=${prevLogTerm}, truncating`);
      log = log.slice(0, prevLogIndex);
      return res.json({ term: currentTerm, success: false, logLength: log.length });
    }
  }

  // Append new entries (idempotent)
  if (entries?.length > 0) {
    // Truncate any conflicting suffix
    log = log.slice(0, prevLogIndex + 1);
    log.push(...entries);
    L(`Appended ${entries.length} entries → log[${log.length}]`);
  }

  // Advance commit index
  if (lci !== undefined && lci > commitIndex) {
    commitIndex = Math.min(lci, log.length - 1);
  }

  return res.json({ term: currentTerm, success: true, logLength: log.length });
});

// ─────────────────────────────── RPC: Heartbeat ───────────────────────────

app.post('/heartbeat', (req, res) => {
  const { term, leaderId: lid, leaderUrl: lurl, commitIndex: lci } = req.body;

  if (term < currentTerm) {
    return res.json({ term: currentTerm, success: false });
  }

  if (term > currentTerm || state !== State.FOLLOWER) {
    becomeFollower(term, lid, lurl);
  } else {
    leaderId  = lid;
    if (lurl) leaderUrl = lurl;
    resetElectionTimer();
  }

  if (lci !== undefined && lci > commitIndex) {
    commitIndex = Math.min(lci, log.length - 1);
  }

  // Detect if we're behind the leader's commit index
  if (lci !== undefined && lci > log.length - 1 && lurl) {
    triggerCatchUp(lurl);
  }

  return res.json({ term: currentTerm, success: true });
});

// ─────────────────────────────── RPC: SyncLog ─────────────────────────────
// Called by lagging/restarted followers to pull committed entries from leader

app.get('/sync-log', (req, res) => {
  const from    = parseInt(req.query.from ?? '0', 10);
  const entries = log.slice(from);
  L(`/sync-log requested from=${from} → sending ${entries.length} entries`);
  res.json({ entries, commitIndex, term: currentTerm });
});

// ─────────────────────────────── Client: Stroke ───────────────────────────
// Called by the gateway when it forwards a client drawing stroke

app.post('/stroke', async (req, res) => {
  if (state !== State.LEADER) {
    return res.status(400).json({ error: 'Not leader', leaderId, leaderUrl });
  }

  const { stroke } = req.body;
  const entryIndex = log.length;
  const entry = { term: currentTerm, index: entryIndex, data: { type: 'stroke', stroke } };
  log.push(entry);

  const prevLogIndex = entryIndex - 1;
  const prevLogTerm  = prevLogIndex >= 0 ? log[prevLogIndex].term : 0;

  // Replicate to all peers
  let acks = 1; // Count own write
  const replicateResults = await Promise.allSettled(
    PEERS.map(peer =>
      axios.post(`${peer}/append-entries`, {
        term:       currentTerm,
        leaderId:   NODE_ID,
        leaderUrl:  `http://${NODE_ID}:${PORT}`,
        entries:    [entry],
        prevLogIndex,
        prevLogTerm,
        commitIndex,
      }, { timeout: RPC_TIMEOUT_MS })
        .then(r => {
          if (!r.data.success && r.data.logLength !== undefined && r.data.logLength < entryIndex) {
            // Peer is behind — async sync (don't block commit)
            syncFollower(peer, r.data.logLength).catch(() => {});
          }
          return r.data.success;
        })
        .catch(e => {
          L(`Replication to ${peer} failed: ${e.message}`);
          return false;
        })
    )
  );

  acks += replicateResults.filter(r => r.status === 'fulfilled' && r.value === true).length;

  if (acks >= MAJORITY) {
    commitIndex = entryIndex;
    L(`✅ Committed stroke #${commitIndex} (${acks}/${CLUSTER_SIZE} acks)`);

    // Broadcast to all clients via gateway
    try {
      await axios.post(`${GATEWAY_URL}/broadcast`, { stroke, index: commitIndex }, { timeout: 800 });
    } catch (e) {
      L(`Broadcast to gateway failed: ${e.message}`);
    }
    return res.json({ success: true, index: commitIndex });
  }

  // Majority not reached — roll back
  log.pop();
  L(`❌ Stroke failed — only ${acks}/${MAJORITY} acks`);
  return res.status(503).json({ error: 'Majority not reached' });
});

// ─────────────────────────────── Client: Clear ────────────────────────────

app.post('/clear', async (req, res) => {
  if (state !== State.LEADER) {
    return res.status(400).json({ error: 'Not leader', leaderId, leaderUrl });
  }

  const entryIndex   = log.length;
  const entry        = { term: currentTerm, index: entryIndex, data: { type: 'clear' } };
  log.push(entry);

  const prevLogIndex = entryIndex - 1;
  const prevLogTerm  = prevLogIndex >= 0 ? log[prevLogIndex].term : 0;

  let acks = 1;
  const results = await Promise.allSettled(
    PEERS.map(peer =>
      axios.post(`${peer}/append-entries`, {
        term: currentTerm, leaderId: NODE_ID, leaderUrl: `http://${NODE_ID}:${PORT}`,
        entries: [entry], prevLogIndex, prevLogTerm, commitIndex,
      }, { timeout: RPC_TIMEOUT_MS })
        .then(r => r.data.success).catch(() => false)
    )
  );

  acks += results.filter(r => r.status === 'fulfilled' && r.value === true).length;

  if (acks >= MAJORITY) {
    commitIndex = entryIndex;
    try {
      await axios.post(`${GATEWAY_URL}/broadcast`, { type: 'clear', index: commitIndex }, { timeout: 800 });
    } catch (_) {}
    return res.json({ success: true });
  }
  log.pop();
  return res.status(503).json({ error: 'Majority not reached' });
});

// ─────────────────────────────── Follower Sync ────────────────────────────
// Leader pushes all missing committed entries to a lagging follower

async function syncFollower(peer, fromIndex) {
  if (fromIndex < 0) fromIndex = 0;
  const entries      = log.slice(fromIndex);
  const prevLogIndex = fromIndex - 1;
  const prevLogTerm  = prevLogIndex >= 0 ? log[prevLogIndex].term : 0;

  try {
    await axios.post(`${peer}/append-entries`, {
      term: currentTerm, leaderId: NODE_ID, leaderUrl: `http://${NODE_ID}:${PORT}`,
      entries, prevLogIndex, prevLogTerm, commitIndex,
    }, { timeout: SYNC_TIMEOUT_MS });
    L(`Synced ${peer} from index ${fromIndex} (+${entries.length} entries)`);
  } catch (e) {
    L(`Sync to ${peer} failed: ${e.message}`);
  }
}

// ─────────────────────────────── Status & Health ──────────────────────────

app.get('/status', (_req, res) => {
  res.json({
    nodeId:       NODE_ID,
    state,
    currentTerm,
    votedFor,
    leaderId,
    leaderUrl,
    logLength:    log.length,
    commitIndex,
    peers:        PEERS,
    clusterSize:  CLUSTER_SIZE,
    majority:     MAJORITY,
  });
});

app.get('/log', (_req, res) => {
  res.json({ nodeId: NODE_ID, log, commitIndex });
});

app.get('/health', (_req, res) => {
  res.json({ ok: true, state, term: currentTerm, nodeId: NODE_ID });
});

// ─────────────────────────────── Startup & Shutdown ───────────────────────

app.listen(PORT, () => {
  L(`Listening on port ${PORT}`);
  L(`Peers: [${PEERS.join(', ')}]`);
  L(`Cluster size: ${CLUSTER_SIZE}, majority needed: ${MAJORITY}`);
  // Start as follower and wait for election timeout
  resetElectionTimer();
});

process.on('SIGTERM', () => {
  L('SIGTERM received — shutting down gracefully');
  stopElectionTimer();
  stopHeartbeatTimer();
  process.exit(0);
});

process.on('SIGINT', () => {
  L('SIGINT received — shutting down gracefully');
  stopElectionTimer();
  stopHeartbeatTimer();
  process.exit(0);
});
