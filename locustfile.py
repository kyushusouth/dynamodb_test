import random
from pathlib import Path

from locust import HttpUser, constant_pacing, task

keys_path = Path().parent.parent.joinpath("keys.txt")
with open(keys_path, "r", encoding="utf-8") as f:
    keys_str = f.read()
KEYS = keys_str.split("\n")


class SampleApi(HttpUser):
    wait_time = constant_pacing(0.1)
    NUM_KEYS_PER_REQUEST = 300

    @task(1)
    def get_items_loop(self):
        keys_to_send = random.sample(KEYS, self.NUM_KEYS_PER_REQUEST)
        payload = {"keys": keys_to_send}
        self.client.get("/get_items_loop", json=payload, name="/items/get_items_loop")

    @task(1)
    def get_items_concurrency(self):
        keys_to_send = random.sample(KEYS, self.NUM_KEYS_PER_REQUEST)
        payload = {"keys": keys_to_send}
        self.client.get(
            "/get_items_concurrency", json=payload, name="/items/get_items_concurrency"
        )
