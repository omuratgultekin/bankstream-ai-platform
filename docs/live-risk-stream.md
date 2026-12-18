# Live risk stream and drift monitoring

![Local live risk architecture](images/live-risk-architecture.svg)

The local risk worker consumes the Kafka `transactions` topic and scores each valid event with the active MLflow model. It stores scores and a heartbeat in a shared SQLite volume before committing Kafka offsets. FastAPI reads the persisted scores and serves the live console. Spark continues to build the independent analytical lakehouse.

## Run on OrbStack

Start the existing M4 stack with a trained model. The history workflow is described in [customer history](customer-history.md). Train again after updating the code to create a validation drift reference.

```bash
./scripts/train-history.sh H
docker compose --profile m2 --profile m4 --profile risk-stream up -d --build risk-stream
```

Open [Live risk stream](http://localhost:8000/#stream). The first start defaults to the earliest Kafka offset for the `bankstream-risk-v1` group and can take time to catch up. Check progress with

```bash
docker compose --profile m2 --profile m4 --profile risk-stream logs --tail=20 risk-stream
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group bankstream-risk-v1 --describe
```

Publish new synthetic events after the worker is ready. Reuse the seed and advance the index to continue the same history simulation.

```bash
PYTHONPATH=src .venv/bin/python -m bankstream.producer --profile history --seed 113 --start-id 12050 --count 50
```

For a new model, restart the worker after the API has loaded the new manifest. New events use the new model; existing scores are retained with their original run ID. Stop the optional worker with `docker compose --profile m2 --profile m4 --profile risk-stream stop risk-stream`.

## Monitoring and limitations

- `GET /stream/alerts` returns recent active-model scores and worker heartbeat status.
- `GET /stream/drift` compares risk scores and log amounts against the validation reference using population stability index (PSI). A warning is shown at PSI ≥ 0.25 after at least 100 scores. Thresholds are illustrative.
- Invalid messages and conflicting transaction IDs are recorded in the local rejection table. Identical replays are deduplicated. Kafka offsets are committed after the SQLite transaction.
- History is built from already consumed events and the current batch using strict event-time boundaries. Late arrivals do not revise previously emitted scores. A production feature store needs watermarks, retention and recovery policies.
- SQLite and plaintext Kafka are for a single local worker. The local database grows without a retention policy. No production alert delivery, distributed state or automated retraining is implemented.
- PSI describes unlabeled distribution shift. It cannot establish fraud accuracy. Evaluate delayed labels separately.

## Observed local run

The worker reached Kafka offset 24,053 with zero lag after 50 new synthetic events. The durable store contained 23,050 scores and 3 rejected messages. The dashboard returned a healthy heartbeat and the drift endpoint returned a 1,000-score sample. The observed PSI was 0.100 for risk score and 0.005 for log amount. The history model's validation reference was generated in MLflow run `52f6626948f242c9b2f3316737565dd9`.

## Demo assets

[35-second captioned demo video](videos/bankstream-live-risk-demo.mp4) · [Portfolio walkthrough](portfolio-demo.md)

![Live risk console screenshot](images/demo/stream.png)

The screenshots show the local synthetic demo. Rebuild the silent, captioned video with `./scripts/render-demo-video.sh` on macOS with FFmpeg installed. The source screenshots are in `docs/images/demo`.
