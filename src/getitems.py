import itertools
import random
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import boto3


def chunker(seq, size):
    return (seq[pos : pos + size] for pos in range(0, len(seq), size))


def batch_get_with_retry(key_chunk, dynamodb, table_name, max_retries) -> list:
    request_items = {table_name: {"Keys": [{"pk": {"S": k}} for k in key_chunk]}}
    for i in range(max_retries + 1):
        try:
            response = dynamodb.batch_get_item(RequestItems=request_items)
            unprocessed_items = response.get("UnprocessedKeys", {})
            if not unprocessed_items:
                return response["Responses"][table_name]
            request_items = unprocessed_items
            if i < max_retries:
                sleep_time = (2**i) * 0.1 + random.uniform(0, 0.1)
                time.sleep(sleep_time)
        except Exception as e:
            print(e)
            if i < max_retries:
                sleep_time = (2**i) * 0.5 + random.uniform(0, 0.2)
                time.sleep(sleep_time)
    return []


def main():
    table_name = "performance_test"
    endpoint_url = "http://127.0.0.1:5000"
    batch_size = 100
    max_threads = 10
    max_retries = 3
    keys_path = Path().parent.parent.joinpath("keys.txt")
    dynamodb = boto3.client("dynamodb", endpoint_url=endpoint_url)

    with open(keys_path, "r", encoding="utf-8") as f:
        keys_str = f.read()
    keys = keys_str.split("\n")

    key_chunks = []
    key_chunk = []
    for key in keys:
        key_chunk.append(key)
        if len(key_chunk) == batch_size:
            key_chunks.append(key_chunk)
            key_chunk = []
    if key_chunk:
        key_chunks.append(key_chunk)

    with ThreadPoolExecutor(max_workers=max_threads) as executor:
        responses_gen = executor.map(
            partial(
                batch_get_with_retry,
                dynamodb=dynamodb,
                table_name=table_name,
                max_retries=max_retries,
            ),
            key_chunks,
        )
    responses = list(itertools.chain.from_iterable(responses_gen))


if __name__ == "__main__":
    main()
