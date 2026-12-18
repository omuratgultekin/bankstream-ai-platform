from bankstream.events import generate_transactions


def test_deterministic_and_unique():
    a = generate_transactions(1000, seed=7)
    b = generate_transactions(1000, seed=7)
    assert a == b
    assert len({e["transaction_id"] for e in a}) == 1000
    assert all(e["amount"] >= 0 and e["schema_version"] == 1 for e in a)


def test_scenario_labels_present():
    events = generate_transactions(1000, seed=42)
    assert {e["scenario"] for e in events} == {"normal", "suspicious"}


def test_behavioral_profile_is_stable_across_batches():
    events = generate_transactions(100, seed=73, profile="behavioral")
    later = generate_transactions(40, seed=73, start_id=60, profile="behavioral")
    assert events[60:] == later
    assert events != generate_transactions(100, seed=73, profile="baseline")


def test_history_profile_reproducible():
    events = generate_transactions(80, seed=91, profile="history")
    assert events[60:] == generate_transactions(20, seed=91, start_id=60, profile="history")
    assert all(row["customer_id"].startswith("H") for row in events)
