.PHONY: up down logs benchmark benchmark-ws clean build status

PROJECT_NAME := $(shell basename $(CURDIR))
NETWORK      := $(PROJECT_NAME)_markops

up:
	docker compose up --build -d

down:
	docker compose down

clean:
	docker compose down -v
	docker system prune -f

logs:
	docker compose logs -f

build:
	docker compose build --parallel

benchmark:
	docker run --rm -i --network=$(NETWORK) \
	  grafana/k6 run --vus 120 --duration 60s - <k6/load-test.js

benchmark-ws:
	docker run --rm -i --network=$(NETWORK) \
	  grafana/k6 run - <k6/ws-latency-test.js

status:
	docker compose ps
