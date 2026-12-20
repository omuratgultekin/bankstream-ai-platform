"""Low-cardinality Prometheus text metrics for the local API."""
from collections import defaultdict
from contextlib import closing
import sqlite3
import threading
import time
from pathlib import Path

_lock = threading.Lock()
_requests = defaultdict(int)
_duration = 0.0


def record_request(status, elapsed):
    global _duration
    with _lock:
        _requests[int(status) // 100] += 1
        _duration += elapsed


def render_metrics(stream_db):
    with _lock:
        counts = dict(_requests)
        duration = _duration
    lines = ["# HELP bankstream_http_requests_total HTTP requests by status class.",
             "# TYPE bankstream_http_requests_total counter"]
    for status in range(2, 6):
        lines.append(f'bankstream_http_requests_total{{status_class="{status}xx"}} {counts.get(status, 0)}')
    lines += ["# TYPE bankstream_http_request_duration_seconds summary",
              f"bankstream_http_request_duration_seconds_count {sum(counts.values())}",
              f"bankstream_http_request_duration_seconds_sum {duration}"]
    scores = flags = rejects = 0
    age = -1
    if Path(stream_db).is_file():
        try:
            with closing(sqlite3.connect(f"file:{stream_db}?mode=ro", uri=True, timeout=2)) as db:
                scores, flags = db.execute("SELECT count(*), coalesce(sum(flagged),0) FROM scores").fetchone()
                rejects = db.execute("SELECT count(*) FROM rejected").fetchone()[0]
                heartbeat = db.execute("SELECT updated_at FROM heartbeat WHERE id=1").fetchone()
                if heartbeat:
                    from datetime import datetime, timezone
                    age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(heartbeat[0])).total_seconds())
        except sqlite3.Error:
            pass
    for name, value in (("scores", scores), ("flags", flags), ("rejected", rejects), ("heartbeat_age_seconds", age)):
        lines += [f"# TYPE bankstream_stream_{name} gauge", f"bankstream_stream_{name} {value}"]
    return "\n".join(lines) + "\n"
