import os
import json
import threading

class KVStore:
    def __init__(self, name, log_file='wal.log'):
        self.name = name
        self.store = {}  # The "RAM" (Fast Read)
        self.log_file = log_file
        self.lock = threading.Lock()  # PREVENTS RACE CONDITIONS
        self._recover()  # Restore state on startup

    def _recover(self):
        """Reads the WAL and restores the in-memory state."""
        if not os.path.exists(self.log_file):
            return
        
        print(f"[{self.name}] 🔄 Recovering from disk...")
        with open(self.log_file, 'r') as f:
            for line in f:
                try:
                    entry = json.loads(line)
                    self.store[entry['key']] = entry['value']
                except ValueError:
                    continue  # Skip corrupted lines
        print(f"[{self.name}] ✅ Recovery complete. Keys: {len(self.store)}")

    def _append_to_wal(self, key, value):
        """Writes to disk BEFORE updating memory (Durability)."""
        entry = json.dumps({'key': key, 'value': value})
        with open(self.log_file, 'a') as f:
            f.write(entry + '\n')
            f.flush()            # 1. Push from Python buffer to OS buffer
            os.fsync(f.fileno()) # 2. FORCE OS to push to physical disk (Critical!)

    def put(self, key, value):
        with self.lock:  # Only one thread can write at a time
            self._append_to_wal(key, value)
            self.store[key] = value
            print(f"[{self.name}] Saved {key}={value}")
            return True

    def get(self, key):
        # Reads are fast (from RAM)
        return self.store.get(key)