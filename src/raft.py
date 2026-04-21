import time
import random
import threading
import requests

class RaftNode:
    def __init__(self, my_port, peers, node_name, state_machine):
        self.my_port = my_port
        self.peers = peers # List of strings: ["node2:5000", "node3:5000"]
        self.name = node_name
        self.db = state_machine
        
        # --- RAFT STATE ---
        self.state = 'FOLLOWER' 
        self.current_term = 0
        self.voted_for = None
        self.known_leader = None
        self.log = [] 
        
        # Volatile State
        self.commit_index = -1
        self.last_applied = -1
        
        # Leader State
        # We map "node2:5000" -> index
        self.next_index = {p: 0 for p in peers}
        self.match_index = {p: -1 for p in peers}

        self.last_heartbeat = time.time()
        self.timeout = random.uniform(2.0, 4.0)
        self.lock = threading.Lock()

        # In-memory event stream for UI/demo observability.
        self.events = []
        self.max_events = 600
        self.event_seq = 0
        self.event_lock = threading.Lock()
        self._record_event('node_start', f'{self.name} booted', {'peers': self.peers})
        
        self.running = True
        threading.Thread(target=self._run_loop, daemon=True).start()

    def _record_event(self, event_type, message, meta=None):
        event = {
            'seq': 0,
            'ts': round(time.time(), 3),
            'node': self.name,
            'type': event_type,
            'message': message,
            'meta': meta or {}
        }
        with self.event_lock:
            self.event_seq += 1
            event['seq'] = self.event_seq
            self.events.append(event)
            if len(self.events) > self.max_events:
                self.events = self.events[-self.max_events:]

    def note_client_activity(self, event_type, message, meta=None):
        self._record_event(event_type, message, meta)

    def get_status(self):
        with self.lock:
            return {
                'node': self.name,
                'state': self.state,
                'term': self.current_term,
                'voted_for': self.voted_for,
                'leader': self.known_leader,
                'commit_index': self.commit_index,
                'last_applied': self.last_applied,
                'log_length': len(self.log),
                'timeout_seconds': round(self.timeout, 3),
                'last_heartbeat_age_seconds': round(time.time() - self.last_heartbeat, 3),
                'peer_match_index': dict(self.match_index)
            }

    def get_events(self, since_seq=0, limit=120):
        with self.event_lock:
            fresh = [e for e in self.events if e['seq'] > since_seq]
            if limit and len(fresh) > limit:
                fresh = fresh[-limit:]
            return {
                'node': self.name,
                'latest_seq': self.event_seq,
                'events': fresh
            }

    # --- CLIENT API ---
    def replicate(self, key, value):
        """Called by Server. Blocks until data is safe on Majority."""
        if self.state != 'LEADER':
            self._record_event('client_reject', 'Write rejected on non-leader', {
                'key': key,
                'state': self.state,
                'leader': self.known_leader
            })
            return False

        with self.lock:
            # 1. Append to local log (Uncommitted)
            entry = {'term': self.current_term, 'key': key, 'value': value}
            self.log.append(entry)
            target_index = len(self.log) - 1
            print(f"[{self.name}] 📝 Logged index {target_index}: {key}={value}")
            self._record_event('log_append', f'Logged entry {target_index}', {
                'index': target_index,
                'key': key,
                'value': value,
                'term': self.current_term
            })

        # 2. Wait for Majority Commit
        start = time.time()
        while time.time() - start < 3: # 3s timeout
            if self.commit_index >= target_index:
                self._record_event('replicate_success', 'Write committed on majority', {
                    'index': target_index,
                    'key': key
                })
                return True 
            time.sleep(0.05)
        
        self._record_event('replicate_timeout', 'Write timed out before majority commit', {
            'index': target_index,
            'key': key
        })
        return False 

    # --- MAIN LOOPS ---
    def _run_loop(self):
        while self.running:
            time.sleep(0.1)
            with self.lock:
                elapsed = time.time() - self.last_heartbeat
                
                if self.state == 'FOLLOWER' and elapsed > self.timeout:
                    print(f"[{self.name}] 💀 Timeout! Starting election...")
                    self._record_event('election_timeout', 'Election timeout reached', {
                        'elapsed_seconds': round(elapsed, 3)
                    })
                    self._start_election()
                
                elif self.state == 'LEADER':
                    if elapsed > 0.5: 
                        self._broadcast_entries()
                        self.last_heartbeat = time.time()
                
                self._apply_logs()

    def _start_election(self):
        self.state = 'CANDIDATE'
        self.current_term += 1
        self.known_leader = None
        self.voted_for = self.name # Vote for self
        votes = 1
        self.last_heartbeat = time.time()
        
        print(f"[{self.name}] 🗳️ Campaigning for Term {self.current_term}...")
        self._record_event('election_start', f'Campaigning in term {self.current_term}', {
            'term': self.current_term
        })

        for peer in self.peers:
            if self._send_request_vote(peer):
                votes += 1
        
        if votes > (len(self.peers) + 1) // 2:
            self.state = 'LEADER'
            self.known_leader = self.name
            print(f"[{self.name}] 👑 Elected Leader for Term {self.current_term}")
            self._record_event('leader_elected', f'{self.name} elected leader', {
                'term': self.current_term,
                'votes': votes
            })
            for p in self.peers:
                self.next_index[p] = len(self.log)
                self.match_index[p] = -1
            self._broadcast_entries()
        else:
            self._record_event('election_lost', 'Did not receive majority votes', {
                'term': self.current_term,
                'votes': votes
            })

    def _broadcast_entries(self):
        for peer in self.peers:
            try:
                # Docker-ready URL construction
                url = f"http://{peer}/raft/append_entries"
                
                res = requests.post(url, json={
                    'term': self.current_term,
                    'leader_id': self.name,
                    'entries': self.log,
                    'leader_commit': self.commit_index
                }, timeout=0.1)
                
                if res.json().get('success'):
                    self.match_index[peer] = len(self.log) - 1
            except:
                pass
        
        # Update Commit Index
        for N in range(len(self.log) - 1, self.commit_index, -1):
            count = 1 
            for p in self.peers:
                if self.match_index[p] >= N:
                    count += 1
            if count > (len(self.peers) + 1) // 2:
                self.commit_index = N
                self._record_event('commit_advance', f'Commit index advanced to {N}', {
                    'commit_index': N
                })
                break

    def _apply_logs(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            print(f"[{self.name}] 💾 COMMITTING index {self.last_applied}: {entry['key']}")
            self.db.put(entry['key'], entry['value'])
            self._record_event('apply_log', f'Applied log index {self.last_applied}', {
                'index': self.last_applied,
                'key': entry['key'],
                'value': entry['value']
            })

    # --- HANDLERS ---
    def handle_append_entries(self, term, leader_id, entries, leader_commit):
        with self.lock:
            if term < self.current_term:
                return False
            
            previous_state = self.state
            previous_leader = self.known_leader
            self.current_term = term
            self.state = 'FOLLOWER'
            self.known_leader = leader_id
            self.last_heartbeat = time.time()
            
            self.log = entries 

            if previous_state != 'FOLLOWER':
                self._record_event('role_change', f'{previous_state} -> FOLLOWER', {
                    'term': term,
                    'leader': leader_id
                })
            if previous_leader != leader_id:
                self._record_event('leader_seen', f'Observed leader {leader_id}', {
                    'term': term,
                    'leader': leader_id
                })
            
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._record_event('follower_commit_sync', 'Follower commit index updated', {
                    'commit_index': self.commit_index
                })
            
            return True

    def _send_request_vote(self, peer):
        try:
            url = f"http://{peer}/raft/request_vote"
            res = requests.post(url, json={
                'term': self.current_term, 
                'candidate_id': self.name
            }, timeout=0.2)
            return res.json().get('vote_granted')
        except:
            return False
            
    def handle_request_vote(self, term, candidate_id):
        with self.lock:
            if term > self.current_term:
                self.current_term = term
                self.state = 'FOLLOWER'
                self.known_leader = None
                self.voted_for = None
            
            if term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id):
                self.voted_for = candidate_id
                self.last_heartbeat = time.time()
                self._record_event('vote_granted', f'Vote granted to {candidate_id}', {
                    'term': term,
                    'candidate': candidate_id
                })
                return True
            return False