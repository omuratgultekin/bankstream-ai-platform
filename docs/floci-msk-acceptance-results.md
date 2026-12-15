# Floci MSK integration acceptance

**Result: PASS (2026-12-15, OrbStack).** This is an integration test of Floci's local MSK-compatible API and the BankStream Kafka producer/Spark streaming path. It is not an AWS MSK deployment or a production-fraud result.

## Run

```bash
./scripts/floci-msk-acceptance.sh
```

The script starts a disposable Floci 2.6.0 API container on `bankstream-ai_default`, bound to host loopback port `4567`. Floci uses Docker to start a one-broker Redpanda container. The test creates a unique MSK cluster and Kafka topic, produces 25 valid and 3 intentionally malformed synthetic events from the host, and runs Spark on the Compose network. Spark reads the broker's internal listener, validates events, writes Bronze and quarantine data to the disposable Floci S3 endpoint, then reads the output back for assertions.

## Observed result

```text
Created disposable cluster: bankstream-msk-20261215-115757-50165
MSK listeners: internal=floci-aws-msk-a0ce4e:9092 host=localhost:9400
Published 25 valid and 3 malformed event(s) to bankstream_msk_20261215_115757_50165
ACCEPTANCE_RESULT rows=25 unique=25 quarantined_records=3
PASS: BankStream producer -> Floci MSK/Redpanda -> Spark -> Floci S3.
```

The host producer used the advertised host listener at `localhost:9400`; the Spark container used the internal listener at `floci-aws-msk-a0ce4e:9092`. Floci's documentation describes these as two listeners on the same broker, returned together when `FLOCI_SERVICES_MSK_BOOTSTRAP_HOSTNAME` is set.

Cleanup completed. The disposable Floci container, Redpanda broker, unique topic, temporary bucket, and broker volume were absent after the run. The existing Compose services and M5 Kubernetes pods were still running. Existing Compose Kafka and M5 Kafka were not used as test brokers and were not modified.

## Notes and limits

- Floci MSK starts Redpanda through the Docker socket. The disposable Floci container is granted that socket only for this acceptance run.
- Broker host ports `9400–9499` and API port `4567` must be available.
- The test uses Floci's default Redpanda image (`redpandadata/redpanda:latest` in the observed run).
- This proves local producer → Kafka protocol → Spark streaming → S3 acceptance for this bounded synthetic batch. It does not validate AWS IAM/SASL, real MSK networking, scale, high availability, or real fraud performance.
- See [Floci local development](floci-local-development.md) and the earlier [Floci S3 streaming results](floci-acceptance-results.md) and [Iceberg/Trino results](floci-lakehouse-acceptance-results.md).
