.PHONY: init config up migrate down

init:
	@sh infra/init.sh

config: init
	docker compose config -q
	CONTROL_VPN_IP=127.0.0.1 docker compose -f compose.control.yaml config -q
	AGENT_NATS_HOST=127.0.0.1 NIC_INTERFACE=eth0 MR1_VPN_IP=10.200.0.11 docker compose -f compose.mr1.yaml -f compose.mr1-host.yaml config -q
	AGENT_NATS_HOST=127.0.0.1 NIC_INTERFACE=eth0 MR2_VPN_IP=10.200.0.12 docker compose -f compose.mr2.yaml -f compose.mr2-host.yaml config -q
	AGENT_NATS_HOST=127.0.0.1 NIC_INTERFACE=eth0 MR3_VPN_IP=10.200.0.13 docker compose -f compose.mr3.yaml -f compose.mr3-host.yaml config -q

up: init
	docker compose up --build --remove-orphans --wait --wait-timeout 120

migrate: init
	docker compose run --rm api-migrate up

down:
	docker compose down
