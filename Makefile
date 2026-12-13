.PHONY: up down status test-unit topic producer spark acceptance
up:
	./scripts/start.sh

down:
	./scripts/stop.sh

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
