from datetime import datetime, timedelta, timezone
import random
import uuid

SCHEMA_VERSION = 1


def generate_transactions(count: int, seed: int = 42, start_id: int = 0):
    """Generate reproducible synthetic transaction events with explicit scenario labels."""
    if count < 0:
        raise ValueError("count must be non-negative")
    rng = random.Random(seed)
    base = datetime(2025, 1, 1, tzinfo=timezone.utc)
    events = []
    for index in range(start_id, start_id + count):
        suspicious = rng.random() < 0.08
        amount = round(rng.uniform(1500, 9500) if suspicious else rng.uniform(2, 800), 2)
        events.append({
            "schema_version": SCHEMA_VERSION,
            "transaction_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"bankstream-demo-{seed}-{index}")),
            "event_time": (base + timedelta(seconds=index)).isoformat().replace("+00:00", "Z"),
            "customer_id": f"C{rng.randrange(1, 501):05d}",
            "amount": amount,
            "currency": "GBP",
            "merchant_category": rng.choice(["grocery", "travel", "fuel", "online", "utilities"]),
            "country": rng.choice(["GB", "IE", "FR", "DE"]),
            "scenario": "suspicious" if suspicious else "normal",
            "is_suspicious": suspicious,
        })
    return events
