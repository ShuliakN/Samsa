#!/usr/bin/env python3
"""
Kafka message producer for samsa-demo.

Publishes messages to a Kafka topic with:
  - Key: random user ID (from configurable range)
  - Value: current timestamp in epoch milliseconds

Usage:
  python producer.py --bootstrap-servers localhost:9092 --topic user-events \
    --user-id-min 1 --user-id-max 1000 --duration 60 --rate 100

Requirements:
  pip install kafka-python
"""

import argparse
import random
import signal
import sys
import time

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(
        description="Kafka message producer for samsa-demo"
    )
    parser.add_argument(
        "--bootstrap-servers", default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)"
    )
    parser.add_argument(
        "--topic", default="user-events",
        help="Target topic (default: user-events)"
    )
    parser.add_argument(
        "--user-id-min", type=int, default=1,
        help="Minimum user ID in key range (default: 1)"
    )
    parser.add_argument(
        "--user-id-max", type=int, default=1000,
        help="Maximum user ID in key range (default: 1000)"
    )
    parser.add_argument(
        "--duration", type=int, default=60,
        help="Simulation duration in seconds (default: 60)"
    )
    parser.add_argument(
        "--rate", type=int, default=100,
        help="Messages per second (default: 100)"
    )
    args = parser.parse_args()

    print(f"Connecting to {args.bootstrap_servers}...")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=str.encode,
        value_serializer=str.encode,
        acks=1,
        linger_ms=5,
        batch_size=16384,
    )

    stop = False

    def handle_signal(sig, frame):
        nonlocal stop
        stop = True
        print("\nStopping...")

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    interval = 1.0 / args.rate
    start_time = time.time()
    end_time = start_time + args.duration
    next_send = start_time
    count = 0
    errors = 0
    last_report = start_time

    print(
        f"Publishing ~{args.rate} msg/s to '{args.topic}' for {args.duration}s "
        f"(user IDs {args.user_id_min}-{args.user_id_max})"
    )

    while not stop:
        now = time.time()
        if now >= end_time:
            break

        # Send all messages that should have been sent by now
        while next_send <= now and not stop:
            user_id = str(random.randint(args.user_id_min, args.user_id_max))
            timestamp_ms = str(int(time.time() * 1000))
            try:
                producer.send(args.topic, key=user_id, value=timestamp_ms)
                count += 1
            except Exception as e:
                errors += 1
                if errors <= 5:
                    print(f"  Send error: {e}")
            next_send += interval

        # Progress report every 5 seconds
        if now - last_report >= 5.0:
            elapsed = now - start_time
            actual_rate = count / elapsed if elapsed > 0 else 0
            print(f"  [{elapsed:5.0f}s] sent={count}, rate={actual_rate:.1f} msg/s, errors={errors}")
            last_report = now

        # Sleep until next send time
        sleep_time = next_send - time.time()
        if sleep_time > 0:
            time.sleep(min(sleep_time, 0.1))

    producer.flush(timeout=10)
    producer.close()

    elapsed = time.time() - start_time
    actual_rate = count / elapsed if elapsed > 0 else 0
    print(f"\nDone. Sent {count} messages in {elapsed:.1f}s ({actual_rate:.1f} msg/s), errors={errors}")


if __name__ == "__main__":
    main()
