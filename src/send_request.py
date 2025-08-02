import random
from pathlib import Path

import requests


def main():
    keys_path = Path().parent.parent.joinpath("keys.txt")
    with open(keys_path, "r", encoding="utf-8") as f:
        keys_str = f.read()
    keys = keys_str.split("\n")
    keys_to_send = random.sample(keys, 200)

    # endpoint_url = "http://127.0.0.1:8000/get_items_loop"
    endpoint_url = "http://127.0.0.1:8000/get_items_concurrency"
    payload = {"keys": keys_to_send}

    try:
        response = requests.get(endpoint_url, json=payload)
        response.raise_for_status()
        results = response.json()
        print(results)
    except Exception as e:
        print(e)


if __name__ == "__main__":
    main()
