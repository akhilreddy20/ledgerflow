.PHONY: up infra perf down logs build test it e2e chaos load invariants evidence

up:          ## full stack in Docker
	docker compose up -d --build
infra:       ## only Postgres, Redis, Kafka + observability (run services with npm)
	docker compose up -d postgres redis kafka kafka-ui jaeger prometheus grafana
down:        ## stop and delete volumes
	docker compose down -v
logs:
	docker compose logs -f ledger payments notifications
build:
	npm run build
test:
	npm test
it:          ## integration tests (needs Postgres)
	docker compose exec -T postgres createdb -U ledgerflow ledger_test 2>/dev/null || true
	TEST_DATABASE_URL=postgres://ledgerflow:ledgerflow@localhost:5432/ledger_test npm run test:integration
e2e:
	npm run e2e
chaos:       ## PSP-outage scenario: short saga timers, run, then restore
	docker compose -f docker-compose.yml -f docker-compose.chaos.yml up -d payments
	sleep 15
	npm run e2e -- --chaos; docker compose up -d payments
perf:        ## stack tuned for load tests (tracing off)
	docker compose -f docker-compose.yml -f docker-compose.perf.yml up -d --build
load:
	k6 run load/transfers.js
invariants:
	npm run invariants
evidence:    ## Windows: powershell -ExecutionPolicy Bypass -File scripts/capture-evidence.ps1
	mkdir -p docs/evidence
	NO_COLOR=1 npm test > docs/evidence/unit.txt 2>&1 || true
	NO_COLOR=1 npm run e2e > docs/evidence/e2e.txt 2>&1 || true
	k6 run --summary-export docs/evidence/k6-transfers.json load/transfers.js > docs/evidence/k6-transfers.txt 2>&1 || true
