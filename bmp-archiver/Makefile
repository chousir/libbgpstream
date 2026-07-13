.PHONY: help unit build test test-bgpkit up up-fg logs probe down clean

# PUID/PGID default to the invoking user so bind-mounted output is owned by you.
export PUID ?= $(shell id -u)
export PGID ?= $(shell id -g)

help:
	@echo "make unit        - run stdlib unit tests (no Docker, no deps)"
	@echo "make build       - build the archiver Docker image"
	@echo "make test        - full offline integration test in Docker (structural verify)"
	@echo "make test-bgpkit - integration test + authoritative BGPKit (Rust) verify"
	@echo "make up          - run the archiver detached (RouteViews+RIS-Live defaults)"
	@echo "make up-fg       - run in the foreground so you see logs live (Ctrl-C to stop)"
	@echo "make logs        - follow the detached archiver's logs"
	@echo "make probe       - one-shot check that the RouteViews feed is reachable"
	@echo "make down        - stop the archiver (graceful flush)"
	@echo "make clean       - remove ./out and test containers"

unit:
	python3 -m unittest discover -s tests -v

build:
	docker compose build

test:
	./scripts/integration_test.sh

test-bgpkit:
	./scripts/integration_test.sh --bgpkit

up:
	docker compose up -d --build

up-fg:
	docker compose up --build

logs:
	docker compose logs -f --tail=100

# Manual verification (issue 4): connect to the RouteViews feed and sample it.
# Honours BMP_RV_* env; pass ARGS="--from-beginning" etc.
probe:
	docker compose run --rm --no-deps archiver python -m bmp_archiver.probe $(ARGS)

down:
	docker compose down

clean:
	rm -rf out
	docker compose -f docker-compose.test.yml down -v --remove-orphans || true
