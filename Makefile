.PHONY: init config up migrate down

init:
	@sh infra/init.sh

config: init
	docker compose config -q
	CONTROL_VPN_IP=127.0.0.1 docker compose -f compose.control.yaml config -q
	AGENT_NATS_HOST=127.0.0.1 NIC_INTERFACE=eth0 docker compose -f compose.origin.yaml -f compose.origin-host.yaml config -q
	AGENT_NATS_HOST=127.0.0.1 NIC_INTERFACE=eth0 docker compose -f compose.edge.yaml -f compose.edge-host.yaml config -q

up: init
	docker compose up --build --remove-orphans --wait --wait-timeout 120

migrate: init
	docker compose run --rm api-migrate up

down:
	docker compose down
