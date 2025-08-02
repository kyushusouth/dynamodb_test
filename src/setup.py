import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3


def generate_put_requests(count):
    """指定された数のPutRequestオブジェクトを生成する"""
    for _ in range(count):
        yield {
            "PutRequest": {
                "Item": {
                    "pk": {"S": str(uuid.uuid4())},
                    "data": {"S": "x" * 100},
                }
            }
        }


def batch_write_with_retry(dynamodb, item_chunk, table_name, max_retries):
    request_items = {table_name: item_chunk}
    for i in range(max_retries + 1):
        try:
            response = dynamodb.batch_write_item(RequestItems=request_items)
            unprocessed_items = response.get("UnprocessedItems", {})
            if not unprocessed_items:
                return
            request_items = unprocessed_items
            if i < max_retries:
                sleep_time = (2**i) * 0.1 + random.uniform(0, 0.1)
                time.sleep(sleep_time)
        except Exception:
            if i < max_retries:
                sleep_time = (2**i) * 0.5 + random.uniform(0, 0.2)
                time.sleep(sleep_time)
    return


def main():
    table_name = "performance_test"
    endpoint_url = "http://127.0.0.1:5000"
    item_count = 10000
    batch_size = 25
    max_threads = 10
    max_retries = 3
    keys_path = Path().parent.parent.joinpath("keys.txt")
    dynamodb = boto3.client("dynamodb", endpoint_url=endpoint_url)

    existing_tables = dynamodb.list_tables()["TableNames"]
    if table_name in existing_tables:
        dynamodb.delete_table(TableName=table_name)

    dynamodb.create_table(
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
        ],
        TableName=table_name,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
        ],
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": 500, "WriteCapacityUnits": 500},
        TableClass="STANDARD",
    )

    items_generator = generate_put_requests(item_count)

    item_chunks = []
    chunk = []
    for item in items_generator:
        chunk.append(item)
        if len(chunk) == batch_size:
            item_chunks.append(chunk)
            chunk = []
    if chunk:
        item_chunks.append(chunk)

    with ThreadPoolExecutor(max_workers=max_threads) as executor:
        future_to_chunk = {
            executor.submit(
                batch_write_with_retry, dynamodb, item_chunk, table_name, max_retries
            ): item_chunk
            for item_chunk in item_chunks
        }
        for future in as_completed(future_to_chunk):
            future.result()

    keys = [
        item["PutRequest"]["Item"]["pk"]["S"]
        for item_chunk in item_chunks
        for item in item_chunk
    ]
    with open(keys_path, "w", encoding="utf-8") as f:
        f.write("\n".join(keys))


if __name__ == "__main__":
    main()
