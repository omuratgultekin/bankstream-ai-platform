from datetime import datetime, timedelta, timezone
import random
import uuid

SCHEMA_VERSION = 1


def generate_transactions(count: int, seed: int = 42, start_id: int = 0, profile: str = "baseline"):
    """Generate reproducible synthetic transaction events with explicit scenario labels."""
    if count < 0:
        raise ValueError("count must be non-negative")
    if profile not in {"baseline", "behavioral"}:
        raise ValueError("profile must be baseline or behavioral")
    if profile == "behavioral":
        return _behavioral_transactions(count, seed, start_id)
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


def _behavioral_transactions(count: int, seed: int, start_id: int):
    """Generate overlapping amounts and noisy, time-varying synthetic risk."""
    base = datetime(2025, 1, 1, tzinfo=timezone.utc)
    events = []
    for index in range(start_id, start_id + count):
        rng = random.Random(f"bankstream-behavioral-{seed}-{index}")
        timestamp = base + timedelta(minutes=index)
        category = rng.choice(["grocery", "travel", "fuel", "online", "utilities"])
        country = rng.choices(["GB", "IE", "FR", "DE"], weights=[65, 12, 12, 11])[0]
        amount = round(min(25000, max(1, rng.lognormvariate(4.5, 1.15))), 2)
        # Every amount range can have either label. Risk also drifts over time.
        probability = 0.025 + 0.055 * (category == "online")
        probability += 0.045 * (country != "GB")
        probability += 0.07 * (timestamp.hour < 5)
        probability += 0.07 * (amount > 500)
        probability += 0.025 * (index >= 10000)
        suspicious = rng.random() < probability
        events.append({
            "schema_version": SCHEMA_VERSION,
            "transaction_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"bankstream-behavioral-{seed}-{index}")),
            "event_time": timestamp.isoformat().replace("+00:00", "Z"),
            "customer_id": f"C{rng.randrange(1, 501):05d}",
            "amount": amount,
            "currency": "GBP",
            "merchant_category": category,
            "country": country,
            "scenario": "suspicious" if suspicious else "normal",
            "is_suspicious": suspicious,
        })
    return events
