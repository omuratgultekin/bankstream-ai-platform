.PHONY: up up-m2 down down-m2 status test-unit topic producer spark acceptance m2-acceptance
up:
	./scripts/start.sh

up-m2:
	./scripts/start-m2.sh

down:
	./scripts/stop.sh

down-m2:
	./scripts/stop-m2.sh

status:
	./scripts/status.sh

topic:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1

producer:
	PYTHONPATH=src .venv/bin/python -m bankstream.producer --count 1000

spark:
	docker compose --profile jobs up --build spark

test-unit:
	PYTHONPATH=src .venv/bin/python -m pytest -q

acceptance:
	./scripts/acceptance.sh

m2-acceptance:
	./scripts/m2-acceptance.sh
