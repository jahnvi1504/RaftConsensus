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
        
        self.running = True
        threading.Thread(target=self._run_loop, daemon=True).start()

    # --- CLIENT API ---
    def replicate(self, key, value):
        """Called by Server. Blocks until data is safe on Majority."""
        if self.state != 'LEADER':
            return False

        with self.lock:
            # 1. Append to local log (Uncommitted)
            entry = {'term': self.current_term, 'key': key, 'value': value}
            self.log.append(entry)
            target_index = len(self.log) - 1
            print(f"[{self.name}] 📝 Logged index {target_index}: {key}={value}")

        # 2. Wait for Majority Commit
        start = time.time()
        while time.time() - start < 3: # 3s timeout
            if self.commit_index >= target_index:
                return True 
            time.sleep(0.05)
        
        return False 

    # --- MAIN LOOPS ---
    def _run_loop(self):
        while self.running:
            time.sleep(0.1)
            with self.lock:
                elapsed = time.time() - self.last_heartbeat
                
                if self.state == 'FOLLOWER' and elapsed > self.timeout:
                    print(f"[{self.name}] 💀 Timeout! Starting election...")
                    self._start_election()
                
                elif self.state == 'LEADER':
                    if elapsed > 0.5: 
                        self._broadcast_entries()
                        self.last_heartbeat = time.time()
                
                self._apply_logs()

    def _start_election(self):
        self.state = 'CANDIDATE'
        self.current_term += 1
        self.voted_for = self.name # Vote for self
        votes = 1
        self.last_heartbeat = time.time()
        
        print(f"[{self.name}] 🗳️ Campaigning for Term {self.current_term}...")

        for peer in self.peers:
            if self._send_request_vote(peer):
                votes += 1
        
        if votes > (len(self.peers) + 1) // 2:
            self.state = 'LEADER'
            print(f"[{self.name}] 👑 Elected Leader for Term {self.current_term}")
            for p in self.peers:
                self.next_index[p] = len(self.log)
                self.match_index[p] = -1
            self._broadcast_entries()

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
                break

    def _apply_logs(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            print(f"[{self.name}] 💾 COMMITTING index {self.last_applied}: {entry['key']}")
            self.db.put(entry['key'], entry['value'])

    # --- HANDLERS ---
    def handle_append_entries(self, term, leader_id, entries, leader_commit):
        with self.lock:
            if term < self.current_term:
                return False
            
            self.current_term = term
            self.state = 'FOLLOWER'
            self.last_heartbeat = time.time()
            
            self.log = entries 
            
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
            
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
                self.voted_for = None
            
            if term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id):
                self.voted_for = candidate_id
                self.last_heartbeat = time.time()
                return True
            return False