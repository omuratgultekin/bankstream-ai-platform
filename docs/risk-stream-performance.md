# Local risk stream performance

Measured on Apple Silicon with OrbStack, Docker Compose, one Kafka partition and one risk worker. Each run published a fresh set of 100 synthetic transactions. The harness measures from immediately before the producer sends an event until the worker records its score timestamp in SQLite. Rates are target send rates.

| Target events/s | Published | Scored | Unscored | p50 | p95 |
|---:|---:|---:|---:|---:|---:|
| 10 | 100 | 100 | 0 | 189.0 ms | 1,076.4 ms |
| 50 | 100 | 100 | 0 | 393.4 ms | 1,270.1 ms |
| 100 | 100 | 100 | 0 | 1,129.4 ms | 1,136.9 ms |

Kafka consumer lag was zero after the samples drained. Producer acknowledgments succeeded for all 300 events. Short runs are sensitive to worker polling and batch boundaries. Use longer repeated runs with the same workload before estimating sustained capacity or comparing configurations. The measurements cover the local scoring pipeline through the stored score timestamp.

## Repeat locally

Run from the repository root with the local Kafka broker, risk worker and populated model running. The harness publishes synthetic events to the local transactions topic.

```bash
PYTHONPATH=src .venv/bin/python scripts/benchmark-risk-stream.py
```

## Recovery evidence

The ML suite passed 13 tests. The new regression test starts the actual worker loop in a child process with a fixed model and a test consumer. The consumer terminates the process at the offset commit call. The test verifies that the SQLite score already exists and the simulated offset remains uncommitted. A fresh process replays the same message, preserves the original score timestamp and commits the simulated offset. The test uses a real SQLite database and a simulated Kafka consumer.

A separate OrbStack check used the actual Kafka broker and worker. It published a synthetic event, verified its score, restarted the worker, and republished the same transaction. Kafka consumer lag returned to zero and SQLite still held one score.
