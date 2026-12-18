"""Point-in-time customer aggregates shared by training and serving."""
import numpy as np
import pandas as pd

HISTORY_FEATURES = (
    "history_count_24h", "history_count_7d", "history_log_amount_delta",
    "history_new_country", "history_available",
)
HISTORY_INPUTS = ("customer_id", "event_time", "amount", "currency", "country")


def history_features(targets: pd.DataFrame, history: pd.DataFrame) -> pd.DataFrame:
    """Use same-customer, same-currency events strictly before each target."""
    targets = targets.reset_index(drop=True).copy()
    history = history.loc[:, list(HISTORY_INPUTS)].dropna().copy()
    result = pd.DataFrame(0.0, index=targets.index, columns=HISTORY_FEATURES)
    if targets.empty or history.empty:
        return result
    for frame in (targets, history):
        frame["event_time"] = pd.to_datetime(frame.event_time, utc=True, format="mixed")
        frame["currency"] = frame.currency.astype(str).str.upper()
        frame["country"] = frame.country.astype(str).str.upper()
    history["amount"] = pd.to_numeric(history.amount, errors="raise")
    history = history[history.amount.ge(0) & np.isfinite(history.amount)]
    groups = {key: group.sort_values("event_time", kind="stable")
              for key, group in history.groupby(["customer_id", "currency"], sort=False)}
    day = 86400 * 10**9
    for key, target in targets.groupby(["customer_id", "currency"], sort=False):
        past = groups.get(key)
        if past is None or past.empty:
            continue
        times = pd.DatetimeIndex(past.event_time).as_unit("ns").asi8
        current = pd.DatetimeIndex(target.event_time).as_unit("ns").asi8
        right = np.searchsorted(times, current, side="left")
        left = np.searchsorted(times, current - 7 * day, side="left")
        left24 = np.searchsorted(times, current - day, side="left")
        count = right - left
        sums = np.r_[0.0, np.cumsum(past.amount.to_numpy(dtype=float))]
        avg = np.divide(sums[right] - sums[left], count, out=np.zeros(len(count)), where=count > 0)
        delta = np.where(count > 0, np.log1p(target.amount.to_numpy(dtype=float)) - np.log1p(avg), 0)
        seen = np.zeros(len(target), dtype=bool)
        for country in target.country.unique():
            country_times = times[past.country.to_numpy() == country]
            mask = target.country.to_numpy() == country
            seen[mask] = (np.searchsorted(country_times, current[mask], side="left")
                          > np.searchsorted(country_times, current[mask] - 7 * day, side="left"))
        result.loc[target.index, list(HISTORY_FEATURES)] = np.column_stack(
            [right - left24, count, delta, (count > 0) & ~seen, count > 0]
        )
    return result
