import itertools
import random
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Union

import boto3
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()
table_name = "performance_test"
endpoint_url = "http://127.0.0.1:5000"
batch_size = 100
max_threads = 10
max_retries = 3
dynamodb = boto3.client("dynamodb", endpoint_url=endpoint_url)


class ItemKeys(BaseModel):
    keys: list[str]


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


@app.get("/get_items_loop")
def get_items_loop(item_keys: ItemKeys):
    keys = item_keys.keys
    if not keys:
        raise HTTPException(status_code=400, detail="keys list cannot be empty")
    try:
        key_chunks = []
        key_chunk = []
        for key in keys:
            key_chunk.append(key)
            if len(key_chunk) == batch_size:
                key_chunks.append(key_chunk)
                key_chunk = []
        if key_chunk:
            key_chunks.append(key_chunk)

        responses = []
        for key_chunk in key_chunks:
            response = batch_get_with_retry(
                key_chunk, dynamodb, table_name, max_retries
            )
            responses += response
        return responses
    except Exception as e:
        print(e)
        return []


@app.get("/get_items_concurrency")
def get_items_concurrency(item_keys: ItemKeys):
    keys = item_keys.keys
    if not keys:
        raise HTTPException(status_code=400, detail="keys list cannot be empty")
    try:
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
        return responses
    except Exception as e:
        print(e)
        return []
