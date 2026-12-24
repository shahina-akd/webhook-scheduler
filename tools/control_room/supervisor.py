"""Keeps the worker processes running, and knows which of them are alive."""

import re
import signal
import threading
import time
from contextlib import contextmanager

# Written by scheduler/worker.py when a worker reports on a job it no longer owns.
REJECTED = re.compile(r"result_rejected job=(\S+) attempt=\d+ worker=(\S+)")


def parse_worker_id(worker_id):
    """'w2-3-a1b2c3d4' is worker 2, third process. The rest is the scheduler's own suffix."""
    n, generation, _ = worker_id.removeprefix("w").split("-")
    return int(n), int(generation)


class Worker:
    """One numbered place for a worker. Its process is replaced after every crash."""

    def __init__(self, n):
        self.n = n
        self.generation = 0  # which process this is: 1 for the first, 2 after a restart
        self.process = None
        self.restart_at = None  # set while crashed
        self.wake_at = None  # set while frozen
        self.killed = False  # did we end the current process ourselves?


class Supervisor:
    def __init__(self, system, events, count, restart_delay, freeze_seconds):
        self.system = system
        self.events = events
        self.restart_delay = restart_delay
        self.freeze_seconds = freeze_seconds
        self.log = open(system.output.name)  # what the processes print
        self.workers = [Worker(n) for n in range(1, count + 1)]
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.watch)

    def start(self):
        for worker in self.workers:
            self.start_process(worker)
        self.thread.start()

    def stop(self):
        """Stop restarting workers. The harness kills the processes themselves."""
        self.stopping.set()
        if self.thread.ident:  # it was started
            self.thread.join()
        self.log.close()

    def start_process(self, worker):
        worker.generation += 1
        worker.restart_at = None
        worker.wake_at = None
        worker.killed = False
        # The label becomes the start of worker_id, so a job in Postgres can be traced to
        # the exact process that claimed it.
        worker.process = self.system.start_worker(WORKER_LABEL=f"w{worker.n}-{worker.generation}")

    def kill(self, n):
        """SIGKILL, so the worker gets no chance to clean up. Returns False if there is no
        live process to kill. watch() notices the exit, as it would for any crash."""
        with self.lock:
            worker = self.workers[n - 1]
            if worker.process.poll() is not None:
                return False
            worker.killed = True
            worker.process.kill()
            return True

    def freeze(self, n):
        """SIGSTOP. The process stays alive but does nothing, not even notice the time.
        watch() wakes it after its leases have expired. Returns False if it is dead or
        already frozen."""
        with self.lock:
            worker = self.workers[n - 1]
            if worker.wake_at is not None or worker.process.poll() is not None:
                return False
            worker.process.send_signal(signal.SIGSTOP)
            worker.wake_at = time.monotonic() + self.freeze_seconds
        self.events.add("frozen", f"you froze worker {n}")
        return True

    @contextmanager
    def all_stopped(self):
        """No worker runs inside this block. Afterwards they all start fresh."""
        with self.lock:
            for worker in self.workers:
                worker.process.kill()
            for worker in self.workers:
                worker.process.wait()
            self.log.seek(0, 2)  # skip what they printed before
            try:
                yield
            finally:
                for worker in self.workers:
                    self.start_process(worker)

    def watch(self):
        while not self.stopping.wait(0.1):
            for worker in self.workers:
                event = None
                with self.lock:
                    if worker.restart_at is None and worker.process.poll() is not None:
                        # A monotonic clock is fine here: this is about our own process,
                        # and never compared with a time from Postgres.
                        worker.restart_at = time.monotonic() + self.restart_delay
                        worker.wake_at = None
                        if worker.killed:
                            event = "killed", f"you killed worker {worker.n}"
                        else:
                            event = "crashed", f"worker {worker.n} crashed"
                    elif worker.restart_at and time.monotonic() >= worker.restart_at:
                        self.start_process(worker)
                        event = "restarted", f"worker {worker.n} restarted"
                    elif worker.wake_at and time.monotonic() >= worker.wake_at:
                        worker.process.send_signal(signal.SIGCONT)
                        worker.wake_at = None
                        event = "woke_up", f"worker {worker.n} woke up"
                if event:
                    self.events.add(*event)
            for job_id, worker_id in self.read_rejections():
                n, _ = parse_worker_id(worker_id)
                text = f"worker {n} reported job {job_id[:4]} too late: result rejected"
                self.events.add("result_rejected", text, job_id)

    def read_rejections(self):
        """The results that were rejected since the last call."""
        with self.lock:
            found = []
            while True:
                start = self.log.tell()
                line = self.log.readline()
                if not line.endswith("\n"):
                    self.log.seek(start)  # nothing more, or a line still being written
                    return found
                if match := REJECTED.search(line):
                    found.append(match.groups())

    def snapshot(self):
        """The state of every worker."""
        with self.lock:
            return [
                {
                    "n": w.n,
                    "generation": w.generation,
                    "state": "crashed" if w.restart_at else "frozen" if w.wake_at else "running",
                    "restarts_in": seconds_until(w.restart_at),
                    "wakes_in": seconds_until(w.wake_at),
                }
                for w in self.workers
            ]


def seconds_until(moment):
    return None if moment is None else max(0, round(moment - time.monotonic(), 1))
