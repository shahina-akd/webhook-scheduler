"""Keeps the worker processes running, and knows which of them are alive."""

import threading
import time
from collections import deque

import psycopg


class Worker:
    """One numbered place for a worker. Its process is replaced after every crash."""

    def __init__(self, n):
        self.n = n
        self.generation = 0  # which process this is: 1 for the first, 2 after a restart
        self.process = None
        self.restart_at = None  # set while crashed
        self.killed = False  # did we end the current process ourselves?


class Supervisor:
    def __init__(self, system, count, restart_delay):
        self.system = system
        self.restart_delay = restart_delay
        self.workers = [Worker(n) for n in range(1, count + 1)]
        self.events = deque(maxlen=30)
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

    def start_process(self, worker):
        worker.generation += 1
        worker.restart_at = None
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

    def watch(self):
        while not self.stopping.wait(0.1):
            for worker in self.workers:
                event = None
                with self.lock:
                    if worker.restart_at is None and worker.process.poll() is not None:
                        # A monotonic clock is fine here: this is about our own process,
                        # and never compared with a time from Postgres.
                        worker.restart_at = time.monotonic() + self.restart_delay
                        if worker.killed:
                            event = "killed", f"you killed worker {worker.n}"
                        else:
                            event = "crashed", f"worker {worker.n} crashed"
                    elif worker.restart_at and time.monotonic() >= worker.restart_at:
                        self.start_process(worker)
                        event = "restarted", f"worker {worker.n} restarted"
                if event:
                    self.add_event(*event)

    def add_event(self, kind, text):
        try:
            with psycopg.connect(self.system.env["DATABASE_URL"]) as conn:
                [at] = conn.execute("SELECT now()").fetchone()
        except psycopg.OperationalError:
            return  # no Postgres, no time to show. Restarting workers matters more.
        with self.lock:
            self.events.append({"at": at, "kind": kind, "text": text, "job_id": None})

    def snapshot(self):
        """The state of every worker, and the events so far."""
        with self.lock:
            workers = [
                {
                    "n": w.n,
                    "generation": w.generation,
                    "state": "running" if w.restart_at is None else "crashed",
                    "restarts_in": None
                    if w.restart_at is None
                    else max(0, round(w.restart_at - time.monotonic(), 1)),
                }
                for w in self.workers
            ]
            return workers, list(self.events)
