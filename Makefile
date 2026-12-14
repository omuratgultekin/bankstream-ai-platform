.PHONY: up up-m2 up-m3 up-m4 down down-m2 down-m3 down-m4 train-m4 status test-unit topic producer producer-m5 spark m5-spark acceptance m2-acceptance m3-acceptance m4-acceptance deploy-m5 deploy-m5-storage start-m5 use-compose-storage m5-acceptance m5-kafka-acceptance m5-spark-crash-acceptance
up:
	./scripts/start.sh

up-m2:
	./scripts/start-m2.sh

up-m3:
	./scripts/start-m3.sh

up-m4:
	./scripts/start-m4.sh

down:
	./scripts/stop.sh

down-m2:
	./scripts/stop-m2.sh

down-m3:
	./scripts/stop-m3.sh

down-m4:
	./scripts/stop-m4.sh

train-m4:
	./scripts/train-m4.sh

status:
	./scripts/status.sh

topic:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1

producer:
	PYTHONPATH=src .venv/bin/python -m bankstream.producer --count 1000

producer-m5:
	./scripts/produce-m5.sh --count 1000

spark:
	docker compose --profile jobs up --build spark

m5-spark:
	./scripts/run-m5-spark.sh

test-unit:
	PYTHONPATH=src .venv/bin/python -m pytest -q

acceptance:
	./scripts/acceptance.sh

m2-acceptance:
	./scripts/m2-acceptance.sh

m3-acceptance:
	./scripts/m3-acceptance.sh

m4-acceptance:
	./scripts/m4-acceptance.sh

deploy-m5:
	./scripts/deploy-m5.sh

deploy-m5-storage:
	./scripts/deploy-m5-storage.sh

start-m5:
	./scripts/start-m5-integrated.sh

use-compose-storage:
	./scripts/use-compose-storage.sh

m5-acceptance:
	./scripts/m5-acceptance.sh

m5-kafka-acceptance:
	./scripts/m5-kafka-acceptance.sh

m5-spark-crash-acceptance:
	./scripts/m5-spark-crash-acceptance.sh
