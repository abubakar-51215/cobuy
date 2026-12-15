"""
Thread-safe task queue, worker registry, and fault-detection state machine
for the CoBuy Master node.

Task states: PENDING -> RUNNING -> DONE
  - Tasks are ordered largest-partition-first (by precomputed pair work).
  - If a worker misses heartbeats past timeout_sec (default 6 s) or drops its
    socket, all RUNNING tasks assigned to that worker return to PENDING.
  - First-result-wins idempotency: a duplicate result for a task already DONE
    is logged and safely ignored.
"""

import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


@dataclass
class TaskRecord:
    task_id: str
    pass_num: int
    partition_id: int
    weight: int
    state: str = "PENDING"  # PENDING | RUNNING | DONE
    worker_id: Optional[str] = None
    assigned_at: float = 0.0
    completed_at: float = 0.0
    attempts: int = 0

    def to_dict(self) -> Dict:
        return {
            "task_id": self.task_id,
            "pass_num": self.pass_num,
            "partition_id": self.partition_id,
            "weight": self.weight,
            "state": self.state,
            "worker_id": self.worker_id,
            "assigned_at": self.assigned_at,
            "completed_at": self.completed_at,
            "attempts": self.attempts,
        }

    @classmethod
    def from_dict(cls, d: Dict) -> "TaskRecord":
        return cls(**d)


@dataclass
class WorkerRecord:
    worker_id: str
    hostname: str
    threads: int
    physical_cores: int
    last_heartbeat: float = field(default_factory=time.perf_counter)
    alive: bool = True
    tasks_completed: int = 0
    has_candidates: bool = False


class TaskManager:
    def __init__(
        self,
        partition_ids: List[int],
        partition_weights: Dict[int, int],
        timeout_sec: float = 6.0,
    ):
        self.lock = threading.Lock()
        self.timeout_sec = timeout_sec
        self.current_pass = 1
        self.tasks: Dict[str, TaskRecord] = {}
        self.workers: Dict[str, WorkerRecord] = {}
        self.failures: List[Dict] = []
        self.duplicates_ignored: int = 0

        # Order partitions largest-first by pair work
        ordered = sorted(partition_ids, key=lambda p: (-partition_weights.get(p, 0), p))
        for p_num in (1, 2):
            for pid in ordered:
                tid = f"P{p_num}_{pid:02d}"
                self.tasks[tid] = TaskRecord(
                    task_id=tid,
                    pass_num=p_num,
                    partition_id=pid,
                    weight=partition_weights.get(pid, 0),
                )

    def register_worker(self, worker_id: str, hostname: str, threads: int, physical_cores: int) -> None:
        with self.lock:
            now = time.perf_counter()
            if worker_id in self.workers:
                w = self.workers[worker_id]
                w.alive = True
                w.last_heartbeat = now
                w.threads = threads
                w.physical_cores = physical_cores
            else:
                self.workers[worker_id] = WorkerRecord(
                    worker_id=worker_id,
                    hostname=hostname,
                    threads=threads,
                    physical_cores=physical_cores,
                    last_heartbeat=now,
                )

    def record_heartbeat(self, worker_id: str) -> None:
        with self.lock:
            if worker_id in self.workers:
                self.workers[worker_id].last_heartbeat = time.perf_counter()
                self.workers[worker_id].alive = True

    def mark_worker_dead(self, worker_id: str, reason: str, run_start_time: float) -> List[str]:
        """Mark a worker dead and re-queue all its RUNNING tasks back to PENDING."""
        requeued: List[str] = []
        with self.lock:
            w = self.workers.get(worker_id)
            if not w or not w.alive:
                return requeued
            w.alive = False
            now = time.perf_counter()
            for t in self.tasks.values():
                if t.state == "RUNNING" and t.worker_id == worker_id:
                    t.state = "PENDING"
                    t.worker_id = None
                    t.assigned_at = 0.0
                    requeued.append(t.task_id)
            self.failures.append(
                {
                    "worker_id": worker_id,
                    "reason": reason,
                    "detected_at_rel_s": round(now - run_start_time, 3),
                    "time_since_last_hb_s": round(now - w.last_heartbeat, 3),
                    "requeued_tasks": requeued,
                }
            )
        return requeued

    def check_timeouts(self, run_start_time: float) -> List[Tuple[str, List[str]]]:
        """Detect workers that missed heartbeats beyond timeout_sec."""
        now = time.perf_counter()
        timed_out: List[str] = []
        with self.lock:
            for wid, w in self.workers.items():
                if w.alive and (now - w.last_heartbeat) > self.timeout_sec:
                    timed_out.append(wid)
        events = []
        for wid in timed_out:
            req = self.mark_worker_dead(wid, f"heartbeat_timeout>{self.timeout_sec}s", run_start_time)
            events.append((wid, req))
        return events

    def get_next_task(self, worker_id: str) -> Tuple[str, Optional[TaskRecord]]:
        """
        Return (action, task_record):
          - ('TASK', TaskRecord) : work assigned for current_pass
          - ('WAIT', None)       : current pass has RUNNING tasks still finishing (barrier)
          - ('DONE', None)       : both passes completed
        """
        with self.lock:
            if worker_id in self.workers:
                self.workers[worker_id].last_heartbeat = time.perf_counter()
                self.workers[worker_id].alive = True

            if self.is_all_done_unlocked():
                return "DONE", None

            pass_tasks = [t for t in self.tasks.values() if t.pass_num == self.current_pass]
            # Pick highest-weight PENDING task (largest-first)
            pending = [t for t in pass_tasks if t.state == "PENDING"]
            if pending:
                pending.sort(key=lambda t: (-t.weight, t.partition_id))
                chosen = pending[0]
                chosen.state = "RUNNING"
                chosen.worker_id = worker_id
                chosen.assigned_at = time.perf_counter()
                chosen.attempts += 1
                return "TASK", chosen

            # No pending tasks in this pass; workers wait at barrier until all RUNNING finish
            return "WAIT", None

    def mark_task_done(self, task_id: str, worker_id: str) -> bool:
        """
        First-result-wins idempotent completion.
        Returns True if accepted (first valid completion), False if duplicate.
        """
        with self.lock:
            t = self.tasks.get(task_id)
            if t is None:
                return False
            if t.state == "DONE":
                self.duplicates_ignored += 1
                return False
            t.state = "DONE"
            t.worker_id = worker_id
            t.completed_at = time.perf_counter()
            if worker_id in self.workers:
                self.workers[worker_id].tasks_completed += 1
                self.workers[worker_id].last_heartbeat = t.completed_at
            return True

    def pass_complete(self, pass_num: int) -> bool:
        with self.lock:
            return all(t.state == "DONE" for t in self.tasks.values() if t.pass_num == pass_num)

    def advance_to_pass2(self) -> None:
        with self.lock:
            self.current_pass = 2

    def is_all_done_unlocked(self) -> bool:
        return all(t.state == "DONE" for t in self.tasks.values())

    def is_all_done(self) -> bool:
        with self.lock:
            return self.is_all_done_unlocked()

    def needs_candidates(self, worker_id: str) -> bool:
        with self.lock:
            w = self.workers.get(worker_id)
            return bool(w and self.current_pass == 2 and not w.has_candidates)

    def mark_candidates_sent(self, worker_id: str) -> None:
        with self.lock:
            if worker_id in self.workers:
                self.workers[worker_id].has_candidates = True

    def progress_snapshot(self) -> Dict:
        with self.lock:
            p1 = [t for t in self.tasks.values() if t.pass_num == 1]
            p2 = [t for t in self.tasks.values() if t.pass_num == 2]
            p1_map = {t.partition_id: t for t in p1}
            p2_map = {t.partition_id: t for t in p2}
            partitions_state = []
            for pid in sorted(p1_map.keys()):
                t1 = p1_map[pid]
                t2 = p2_map.get(pid)
                partitions_state.append(
                    {
                        "pid": pid,
                        "p1_state": t1.state,
                        "p1_worker": t1.worker_id,
                        "p1_attempts": t1.attempts,
                        "p2_state": t2.state if t2 else "PENDING",
                        "p2_worker": t2.worker_id if t2 else None,
                        "p2_attempts": t2.attempts if t2 else 0,
                    }
                )
            return {
                "current_pass": self.current_pass,
                "pass1_done": sum(1 for t in p1 if t.state == "DONE"),
                "pass1_total": len(p1),
                "pass2_done": sum(1 for t in p2 if t.state == "DONE"),
                "pass2_total": len(p2),
                "partitions": partitions_state,
                "workers": {
                    wid: {
                        "hostname": w.hostname,
                        "alive": w.alive,
                        "threads": w.threads,
                        "physical_cores": w.physical_cores,
                        "tasks_completed": w.tasks_completed,
                    }
                    for wid, w in self.workers.items()
                },
                "failures": list(self.failures),
                "duplicates_ignored": self.duplicates_ignored,
            }

    def export_checkpoint_tasks(self) -> Dict:
        with self.lock:
            # Running tasks are saved as PENDING so a restarted master re-dispatches them cleanly
            saved = {}
            for tid, t in self.tasks.items():
                d = t.to_dict()
                if d["state"] == "RUNNING":
                    d["state"] = "PENDING"
                    d["worker_id"] = None
                    d["assigned_at"] = 0.0
                saved[tid] = d
            return {
                "current_pass": self.current_pass,
                "tasks": saved,
                "failures": self.failures,
                "duplicates_ignored": self.duplicates_ignored,
            }

    def restore_checkpoint_tasks(self, data: Dict) -> None:
        with self.lock:
            self.current_pass = int(data["current_pass"])
            self.failures = list(data.get("failures", []))
            self.duplicates_ignored = int(data.get("duplicates_ignored", 0))
            for tid, d in data["tasks"].items():
                if tid in self.tasks:
                    self.tasks[tid] = TaskRecord.from_dict(d)
                    if self.tasks[tid].state == "RUNNING":
                        self.tasks[tid].state = "PENDING"
                        self.tasks[tid].worker_id = None
