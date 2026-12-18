# Portfolio improvement plan

The existing local stack already has chronological model evaluation, an on-demand scoring console and optional SQS publishing. Improve these incrementally while keeping existing demo commands compatible.

| Phase | Deliverable | Acceptance |
|---|---|---|
| 1 | Optional behavioral synthetic profile | Overlapping transaction amounts, probabilistic labels and reproducible IDs |
| 2 | GitHub Actions | Existing unit suite and source checks run on pull requests and pushes |
| 3 | SQS reliability | Retry partial failures, persist consumer deduplication, document cross-system limits |
| 4 | Risk review console | Score recent Silver rows with the active model and show model flags separately from generator labels |
| 5 | Portfolio demo | Local walkthrough and evidence checklist with honest limitations |

## Decisions

The baseline generator remains the default for compatibility. The behavioral profile is opt-in and still represents synthetic labels. Existing model training uses chronological train/validation/test windows and validation-only threshold selection. Retrain on a dataset containing the new profile before interpreting its metrics.

Kafka and SQS are separate systems. Retries and consumer deduplication reduce duplicate processing, but cannot guarantee atomic publication across both brokers. A transactional outbox is a future production improvement.

No cloud resources are required for these changes. AWS/Azure deployment and managed production fraud decisions remain outside this local improvement.

## Implementation status

All five changes are present in the working tree. The review console refreshes the visible risk sample every 30 seconds. CI is configured for both core and ML suites. The local behavioral evaluation requires the ML dependencies, and a full service rollout requires a running Docker engine. Capture actual CI and runtime results before presenting the changes as verified.
