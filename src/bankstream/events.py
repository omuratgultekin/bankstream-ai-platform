from datetime import datetime, timedelta, timezone
import random
import math
import uuid

SCHEMA_VERSION = 1


def generate_transactions(count: int, seed: int = 42, start_id: int = 0, profile: str = "baseline"):
    """Generate reproducible synthetic transaction events with explicit scenario labels."""
    if count < 0:
        raise ValueError("count must be non-negative")
    if profile not in {"baseline", "behavioral", "history"}:
        raise ValueError("profile must be baseline, behavioral or history")
    if start_id < 0:
        raise ValueError("start_id must be non-negative")
    if profile == "history":
        return _history_transactions(count, seed, start_id)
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


def _history_transactions(count: int, seed: int, start_id: int):
    """Simulate repeat customers and noisy risk related to their past activity."""
    from collections import defaultdict, deque

    base = datetime(2025, 1, 1, tzinfo=timezone.utc)
    histories = defaultdict(deque)
    events = []
    for index in range(start_id + count):
        rng = random.Random(f"bankstream-history-{seed}-{index}")
        customer = (index // 12) % 250 if rng.random() < 0.8 else rng.randrange(250)
        customer_id = f"H{customer + 1:05d}"
        typical = random.Random(f"bankstream-typical-{seed}-{customer}").uniform(35, 250)
        amount = round(max(1, rng.lognormvariate(math.log(typical), 0.45)), 2)
        if rng.random() < 0.12:
            amount = round(amount * rng.uniform(3, 8), 2)
        country = rng.choices(["GB", "IE", "FR", "DE"], weights=[85, 5, 5, 5])[0]
        timestamp = base + timedelta(minutes=index)
        past = histories[customer_id]
        while past and past[0][0] < timestamp - timedelta(days=7):
            past.popleft()
        average = sum(item[1] for item in past) / len(past) if past else amount
        recent = sum(item[0] >= timestamp - timedelta(hours=24) for item in past)
        new_country = bool(past) and country not in {item[2] for item in past}
        probability = 0.025 + 0.20 * (amount > 3 * average and bool(past))
        probability += 0.12 * new_country + 0.08 * (recent >= 5)
        suspicious = rng.random() < probability
        past.append((timestamp, amount, country))
        category = rng.choice(["grocery", "travel", "fuel", "online", "utilities"])
        if index >= start_id:
            events.append({
                "schema_version": SCHEMA_VERSION,
                "transaction_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"bankstream-history-{seed}-{index}")),
                "event_time": timestamp.isoformat().replace("+00:00", "Z"),
                "customer_id": customer_id,
                "amount": amount,
                "currency": "GBP",
                "merchant_category": category,
                "country": country,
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
