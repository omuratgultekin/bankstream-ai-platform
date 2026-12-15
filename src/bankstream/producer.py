import argparse, json, os
from kafka import KafkaProducer
from .events import generate_transactions
from .kafka_auth import producer_auth_config


def main():
    parser = argparse.ArgumentParser(description="Publish deterministic synthetic transactions")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-id", type=int, default=0)
    parser.add_argument("--malformed", type=int, default=0, help="Append this many intentionally invalid JSON records")
    args = parser.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode(),
        acks="all",
        **producer_auth_config(),
    )
    topic = os.getenv("KAFKA_TOPIC", "transactions")
    for event in generate_transactions(args.count, args.seed, args.start_id):
        producer.send(topic, event)
    for _ in range(args.malformed):
        producer.send(topic, b'{"transaction_id":')
    producer.flush(); producer.close()
    print(f"Published {args.count} valid and {args.malformed} malformed event(s) to {topic}")

if __name__ == "__main__": main()
