"""Submits jobs at a steady pace, and remembers every ID the API accepted."""

import random
import threading

import httpx


class Load:
    def __init__(self, system, urls, jobs_per_second):
        self.system = system
        self.urls = urls
        self.jobs_per_second = jobs_per_second  # 0 means paused
        self.accepted = []
        self.lock = threading.Lock()  # held while submitting, so a reset can wait for it
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopping.set()
        if self.thread.ident:  # it was started
            self.thread.join()

    def run(self):
        while not self.stopping.wait(1 / (self.jobs_per_second or 10)):
            with self.lock:
                if self.jobs_per_second:
                    self.submit(random.choice(self.urls))

    def burst(self, url, count):
        """Returns how many jobs the API accepted."""
        with self.lock:
            return sum(self.submit(url) for _ in range(count))

    def submit(self, url):
        # A slow receiver makes it possible to catch a job in the middle of a delivery.
        payload = {"receiver": f"stall={random.uniform(1, 2):.2f}"}
        # Mostly `retry`, so a crash usually shows a recovery. A few `stop` jobs show the
        # other choice.
        on_unknown = random.choices(["retry", "stop"], weights=[9, 1])[0]
        try:
            response = self.system.post_job(url, payload, on_unknown)
        except httpx.HTTPError:
            return False  # no answer, so the API never promised us anything
        if response.status_code != 202:
            return False
        self.accepted.append(response.json()["id"])
        return True
