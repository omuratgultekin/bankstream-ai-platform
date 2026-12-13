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
