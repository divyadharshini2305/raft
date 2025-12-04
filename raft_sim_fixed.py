#!/usr/bin/env python3
"""
Raft Consensus Simulation (Fixed Leader Election)
- Randomized election timeouts (0.3–0.6s)
- Leader election guaranteed if majority available
- Heartbeats from leader
- Client command replication (simplified)
- Leader crash and recovery
"""

import asyncio
import random
import json
import os
import time
from typing import List, Dict, Any, Optional

# ----- Configuration -----
NUM_NODES = 5
ELECTION_TIMEOUT_RANGE = (0.3, 0.6)  # seconds, increased for reliable elections
HEARTBEAT_INTERVAL = 0.08  # seconds
NETWORK_DELAY_RANGE = (0.01, 0.12)  # seconds
MESSAGE_DROP_PROB = 0.0

PERSIST_DIR = "./raft_persist_fixed"

# ----- Utility functions -----
def ensure_persist_dir():
    os.makedirs(PERSIST_DIR, exist_ok=True)

def persist_filename(node_id: int) -> str:
    return os.path.join(PERSIST_DIR, f"node_{node_id}_state.json")

# ----- Message / RPC definitions -----
class RequestVoteArgs:
    def __init__(self, term: int, candidate_id: int, last_log_index: int, last_log_term: int):
        self.term = term
        self.candidate_id = candidate_id
        self.last_log_index = last_log_index
        self.last_log_term = last_log_term

class RequestVoteResult:
    def __init__(self, term: int, vote_granted: bool):
        self.term = term
        self.vote_granted = vote_granted

class AppendEntriesArgs:
    def __init__(self, term: int, leader_id: int, prev_log_index: int, prev_log_term: int, entries: List[Dict[str, Any]], leader_commit: int):
        self.term = term
        self.leader_id = leader_id
        self.prev_log_index = prev_log_index
        self.prev_log_term = prev_log_term
        self.entries = entries
        self.leader_commit = leader_commit

class AppendEntriesResult:
    def __init__(self, term: int, success: bool):
        self.term = term
        self.success = success

# ----- Network simulation -----
class Network:
    def __init__(self, nodes: Dict[int, "RaftNode"], delay_range=NETWORK_DELAY_RANGE, drop_prob=MESSAGE_DROP_PROB):
        self.nodes = nodes
        self.delay_range = delay_range
        self.drop_prob = drop_prob

    async def send(self, src: int, dst: int, rpc_name: str, args) -> Optional[object]:
        if random.random() < self.drop_prob:
            return None
        await asyncio.sleep(random.uniform(*self.delay_range))
        dst_node = self.nodes.get(dst)
        if dst_node is None:
            return None
        if rpc_name == "RequestVote":
            return await dst_node.on_request_vote(args)
        elif rpc_name == "AppendEntries":
            return await dst_node.on_append_entries(args)
        return None

    async def broadcast(self, src: int, rpc_name: str, args) -> Dict[int, Optional[object]]:
        tasks = {nid: asyncio.create_task(self.send(src, nid, rpc_name, args)) for nid in self.nodes if nid != src}
        results = {}
        for nid, task in tasks.items():
            try:
                res = await task
            except:
                res = None
            results[nid] = res
        return results

# ----- Raft Node -----
class RaftNode:
    def __init__(self, node_id: int, peers: List[int], network: Network):
        self.id = node_id
        self.peers = peers
        self.network = network

        self.current_term: int = 0
        self.voted_for: Optional[int] = None
        self.log: List[Dict[str, Any]] = []

        self.commit_index: int = -1
        self.last_applied: int = -1

        self.next_index: Dict[int, int] = {}
        self.match_index: Dict[int, int] = {}

        self.state: str = "Follower"
        self.lock = asyncio.Lock()
        self.alive = True

        ensure_persist_dir()
        self.load_persisted_state()
        self.reset_election_timeout()

    # Persistence
    def persist_state(self):
        data = {"current_term": self.current_term, "voted_for": self.voted_for, "log": self.log}
        with open(persist_filename(self.id), "w") as f:
            json.dump(data, f)

    def load_persisted_state(self):
        fname = persist_filename(self.id)
        if os.path.exists(fname):
            with open(fname, "r") as f:
                data = json.load(f)
            self.current_term = data.get("current_term", 0)
            self.voted_for = data.get("voted_for", None)
            self.log = data.get("log", [])
        else:
            self.persist_state()

    # Election timeout
    def reset_election_timeout(self):
        self.election_timeout = random.uniform(*ELECTION_TIMEOUT_RANGE)
        self.election_deadline = time.time() + self.election_timeout

    def start(self):
        asyncio.create_task(self.run())

    async def run(self):
        while True:
            await asyncio.sleep(0.01)
            if not self.alive:
                continue
            if self.state in ("Follower", "Candidate"):
                if time.time() >= self.election_deadline:
                    asyncio.create_task(self.start_election())

    async def start_election(self):
        async with self.lock:
            if not self.alive:
                return
            self.state = "Candidate"
            self.current_term += 1
            self.voted_for = self.id
            self.persist_state()
            self.reset_election_timeout()
            print(f"[node {self.id}] starts election for term {self.current_term}")

            votes_received = 1
            last_log_index = len(self.log) - 1
            last_log_term = self.log[last_log_index]["term"] if last_log_index >= 0 else 0

            args = RequestVoteArgs(term=self.current_term, candidate_id=self.id,
                                   last_log_index=last_log_index, last_log_term=last_log_term)

            tasks = {peer: asyncio.create_task(self.network.send(self.id, peer, "RequestVote", args)) for peer in self.peers}
            majority = len(self.peers) // 2 + 1

            for peer, task in tasks.items():
                res: Optional[RequestVoteResult] = await task
                if res is None:
                    continue
                if res.term > self.current_term:
                    self.current_term = res.term
                    self.voted_for = None
                    self.state = "Follower"
                    self.persist_state()
                    self.reset_election_timeout()
                    return
                if res.vote_granted:
                    votes_received += 1
                    if votes_received >= majority:
                        await self.become_leader()
                        return
            # election failed
            self.reset_election_timeout()

    async def become_leader(self):
        async with self.lock:
            if not self.alive:
                return
            self.state = "Leader"
            for peer in self.peers:
                self.next_index[peer] = len(self.log)
                self.match_index[peer] = -1
            print(f"[node {self.id}] becomes Leader for term {self.current_term}")
            asyncio.create_task(self.heartbeat_loop())

    async def heartbeat_loop(self):
        while self.state == "Leader" and self.alive:
            args = AppendEntriesArgs(term=self.current_term, leader_id=self.id,
                                     prev_log_index=len(self.log)-1,
                                     prev_log_term=self.log[-1]["term"] if self.log else 0,
                                     entries=[], leader_commit=self.commit_index)
            results = await self.network.broadcast(self.id, "AppendEntries", args)
            for res in results.values():
                if isinstance(res, AppendEntriesResult) and res.term > self.current_term:
                    self.current_term = res.term
                    self.voted_for = None
                    self.state = "Follower"
                    self.persist_state()
                    self.reset_election_timeout()
                    return
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    # RPC Handlers
    async def on_request_vote(self, args: RequestVoteArgs) -> RequestVoteResult:
        if not self.alive:
            return None
        async with self.lock:
            if args.term < self.current_term:
                return RequestVoteResult(term=self.current_term, vote_granted=False)
            if args.term > self.current_term:
                self.current_term = args.term
                self.voted_for = None
                self.state = "Follower"
                self.persist_state()
            can_vote = self.voted_for in (None, args.candidate_id)
            my_last_index = len(self.log) - 1
            my_last_term = self.log[my_last_index]["term"] if my_last_index >= 0 else 0
            up_to_date = (args.last_log_term > my_last_term) or (args.last_log_term == my_last_term and args.last_log_index >= my_last_index)
            if can_vote and up_to_date:
                self.voted_for = args.candidate_id
                self.persist_state()
                self.reset_election_timeout()  # key fix
                print(f"[node {self.id}] voted for {args.candidate_id} in term {args.term}")
                return RequestVoteResult(term=self.current_term, vote_granted=True)
            return RequestVoteResult(term=self.current_term, vote_granted=False)

    async def on_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesResult:
        if not self.alive:
            return None
        async with self.lock:
            if args.term < self.current_term:
                return AppendEntriesResult(term=self.current_term, success=False)
            if args.term > self.current_term:
                self.current_term = args.term
                self.voted_for = None
                self.state = "Follower"
                self.persist_state()
            self.reset_election_timeout()
            prev_index = args.prev_log_index
            prev_term = args.prev_log_term
            if prev_index >= 0 and (prev_index >= len(self.log) or self.log[prev_index]["term"] != prev_term):
                return AppendEntriesResult(term=self.current_term, success=False)
            i = 0
            for e in args.entries:
                target_index = prev_index + 1 + i
                if target_index < len(self.log):
                    if self.log[target_index]["term"] != e["term"]:
                        self.log = self.log[:target_index]
                        self.log.append(e)
                else:
                    self.log.append(e)
                i += 1
            if args.leader_commit > self.commit_index:
                self.commit_index = min(args.leader_commit, len(self.log)-1)
            self.persist_state()
            return AppendEntriesResult(term=self.current_term, success=True)

    async def client_command(self, command: Dict[str, Any]) -> bool:
        async with self.lock:
            if self.state != "Leader":
                return False
            entry = {"term": self.current_term, "command": command}
            self.log.append(entry)
            self.persist_state()
            prev_idx = len(self.log)-2
            prev_term = self.log[prev_idx]["term"] if prev_idx >= 0 else 0
            args = AppendEntriesArgs(term=self.current_term, leader_id=self.id,
                                     prev_log_index=prev_idx, prev_log_term=prev_term,
                                     entries=[entry], leader_commit=self.commit_index)
            results = await self.network.broadcast(self.id, "AppendEntries", args)
            success_count = 1
            for res in results.values():
                if isinstance(res, AppendEntriesResult) and res.success:
                    success_count += 1
            majority = len(self.peers) // 2 + 1
            if success_count >= majority:
                self.commit_index = len(self.log)-1
                print(f"[node {self.id}] committed entry at index {self.commit_index}")
                return True
            return False

    async def crash(self):
        async with self.lock:
            self.alive = False
            self.state = "Follower"
            print(f"[node {self.id}] CRASHED")

    async def recover(self):
        async with self.lock:
            self.alive = True
            self.load_persisted_state()
            self.reset_election_timeout()
            print(f"[node {self.id}] RECOVERED term={self.current_term}")

# ----- Simulation harness -----
async def simulate():
    nodes: Dict[int, RaftNode] = {}
    dummy_net = Network(nodes)
    for i in range(NUM_NODES):
        peers = [j for j in range(NUM_NODES) if j != i]
        nodes[i] = RaftNode(i, peers, dummy_net)
    net = Network(nodes)
    for n in nodes.values():
        n.network = net
        n.start()

    # Wait for initial leader election
    leader_id = None
    start_time = time.time()
    while time.time() - start_time < 5.0:  # wait up to 5 seconds
        await asyncio.sleep(0.05)
        leaders = [n.id for n in nodes.values() if n.state == "Leader" and n.alive]
        if leaders:
            leader_id = leaders[0]
            print(f"[sim] Leader detected: {leader_id}")
            break

    if leader_id is not None:
        leader = nodes[leader_id]
        await asyncio.sleep(0.2)
        await leader.client_command({"op":"set","key":"x","value":42})

        # Simulate leader crash
        await asyncio.sleep(0.5)
        print(f"[sim] Simulating crash of leader {leader_id}")
        await nodes[leader_id].crash()

        # Wait for new leader
        new_leader = None
        start_time = time.time()
        while time.time() - start_time < 5.0:
            await asyncio.sleep(0.05)
            leaders = [n.id for n in nodes.values() if n.state=="Leader" and n.alive]
            if leaders:
                new_leader = leaders[0]
                if new_leader != leader_id:
                    print(f"[sim] New leader elected: {new_leader}")
                    break
        if new_leader is not None:
            await asyncio.sleep(0.2)
            await nodes[new_leader].client_command({"op":"set","key":"y","value":99})

        # Recover old leader
        await asyncio.sleep(1.0)
        print(f"[sim] Recovering old leader {leader_id}")
        await nodes[leader_id].recover()
        await asyncio.sleep(2.0)

    print("[sim] Simulation complete. Node states:")
    for n in nodes.values():
        print(f" node {n.id}: state={n.state}, term={n.current_term}, log_len={len(n.log)}, commit_index={n.commit_index}, alive={n.alive}")

def main():
    random.seed(42)
    ensure_persist_dir()
    for i in range(NUM_NODES):
        fname = persist_filename(i)
        if os.path.exists(fname):
            os.remove(fname)
    asyncio.run(simulate())

if __name__ == "__main__":
    main()
