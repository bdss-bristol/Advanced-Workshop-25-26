import dataclasses
from datetime import datetime
import json
from enum import Enum
from io import StringIO

import pandas as pd
import duckdb
from confluent_kafka import Consumer
from typing import Generator, Any, Tuple


class ProcessResult(Enum):
    SUCCESS = 0
    MSG = 1
    ERROR = 2

@dataclasses.dataclass
class ProcessOutput:
    output: Any
    status: ProcessResult

class StreamDFProcessor:
    last_error = None

    def error_callback(self, err: str):
        print("ksk")
        self.last_error = str(err)

    def __init__(self,
                 topic: str,
                 server: str,
                 query: str,
                 batch_size: int = 30,
                 add_timestamp: bool = False,
                 use_ssl: bool = False,
                 username: str = None,
                 password: str = None):
        self.query = query
        self.batch_size = batch_size
        self.add_timestamp = add_timestamp
        properties = {
            'bootstrap.servers': server,
            'group.id': 'streamalyze-group',
            "auto.offset.reset": 'latest',
            'error_cb': self.error_callback,
        }

        if use_ssl:
            properties['security.protocol'] = 'SASL_SSL'
            properties['sasl.username'] = username
            properties['sasl.password'] = password
            properties['sasl.mechanism'] = "PLAIN"

        # make consumer
        self.consumer = Consumer(properties)
        self.consumer.subscribe([topic])

        self.buffer = []
        self.stream_df = pd.DataFrame()  # Keep full DataFrame in memory

        print(f"Initialize stream processor:\n"
              f"Topic: {topic}\n"
              f"Server: {server}\n"
              f"Query: {query}\n"
              f"Add Timestamp: {add_timestamp}\n"
              f"Use ssl: {use_ssl}\n"
              f"Username: {username}\n"
              f"Password: {password}\n")

    def stop(self):
        self.consumer.close()

    def _preprocess(self,event_json:dict) -> dict:
        if self.add_timestamp:
            event_json["timestamp"] = datetime.now().isoformat()
        return event_json

    def update_df(self) -> Generator[ProcessOutput, None, None]:
        while True:

            if self.last_error is not None:
                yield ProcessOutput(f"Connection error: {self.last_error}",ProcessResult.ERROR)
                continue

            event = self.consumer.poll(timeout=1.0)
            if event is None:
                continue
            if event.error():
                print("Kafka error:", event.error())
                yield ProcessOutput(f"Failed to read from Kafka: {event.error()}", ProcessResult.ERROR)
                continue

            try:
                # Convert Kafka JSON message to dict
                event_json = self._preprocess(json.loads(event.value().decode("utf-8")))
                print(event_json)
                self.buffer.append(event_json)
            except Exception as e:
                print("Failed to parse message:", e)
                yield ProcessOutput(f"Failed to parse message: {e}", ProcessResult.MSG)
                continue

            # Process batch
            if len(self.buffer) >= self.batch_size:
                batch_df = pd.DataFrame(self.buffer)
                self.buffer.clear()

                # Append new data to the in-memory DataFrame
                self.stream_df = pd.concat([self.stream_df, batch_df], ignore_index=True)

                # Query DuckDB directly from the DataFrame
                try:
                    result_df = duckdb.query_df(self.stream_df, 'stream', self.query).to_df()
                    yield ProcessOutput(output=result_df, status=ProcessResult.SUCCESS)
                except Exception as e:
                    print("Failed to query result:", e)
                    yield ProcessOutput(output=f"Error in query: {e}", status=ProcessResult.ERROR)
