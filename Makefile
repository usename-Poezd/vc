.PHONY: init config up down

init:
	@sh infra/init.sh

config: init
	docker compose config -q
	docker compose -f compose.postgres.yaml config -q
	docker compose -f compose.nats.yaml config -q
	docker compose -f compose.storage.yaml config -q
	docker compose -f compose.mr.yaml config -q
	docker compose -f compose.recorder.yaml config -q

up: init
	docker compose up --build --wait --wait-timeout 120

down:
	docker compose down
