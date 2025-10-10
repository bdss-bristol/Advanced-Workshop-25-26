from io import StringIO

import pandas as pd
import duckdb
from confluent_kafka import Consumer
from typing import Generator

class StreamDFProcessor:
    def __init__(self, topic: str, server: str, query: str, batch_size: int = 30, use_ssl: bool = False, username: str = None, password: str = None):
        self.query = query
        self.batch_size = batch_size
        properties = {
            'bootstrap.servers': server,
            'group.id': 'streamalyze-group',
            "auto.offset.reset": 'latest',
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
              f"Use ssl: {use_ssl}\n"
              f"Username: {username}\n"
              f"Password: {password}\n")

    def update_df(self) -> Generator[pd.DataFrame, None, None]:
        while True:
            event = self.consumer.poll(timeout=1.0)
            if event is None:
                continue
            if event.error():
                print("Kafka error:", event.error())
                continue

            try:
                # Convert Kafka JSON message to dict
                event_json_str = event.value().decode("utf-8")
                print(event_json_str)
                self.buffer.append(pd.read_json(StringIO(event_json_str)).to_dict(orient='records')[0])
            except Exception as e:
                print("Failed to parse message:", e)
                continue

            # Process batch
            if len(self.buffer) >= self.batch_size:
                batch_df = pd.DataFrame(self.buffer)
                self.buffer.clear()

                # Append new data to the in-memory DataFrame
                self.stream_df = pd.concat([self.stream_df, batch_df], ignore_index=True)

                # Query DuckDB directly from the DataFrame
                result_df = duckdb.query_df(self.stream_df, 'stream', self.query).to_df()
                yield result_df
