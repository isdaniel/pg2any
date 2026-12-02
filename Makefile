# PostgreSQL CDC Makefile
# Provides convenient commands for development and deployment

.PHONY: help build start stop restart clean logs test check format update-deps docker-build docker-start docker-stop docker-clean \
	chaos-test-mysql-setup chaos-test-mysql chaos-test-mysql-clean chaos-test-mysql-full \
	pgbench-test-mysql-setup pgbench-test-mysql pgbench-test-mysql-clean pgbench-test-mysql-full \
	chaos-test-sqlserver-setup chaos-test-sqlserver chaos-test-sqlserver-clean chaos-test-sqlserver-full \
	pgbench-test-sqlserver-setup pgbench-test-sqlserver pgbench-test-sqlserver-clean pgbench-test-sqlserver-full \
	chaos-test-sqlite-setup chaos-test-sqlite chaos-test-sqlite-clean chaos-test-sqlite-full \
	pgbench-test-sqlite-setup pgbench-test-sqlite pgbench-test-sqlite-clean pgbench-test-sqlite-full \
	chaos-test-kafka-setup chaos-test-kafka chaos-test-kafka-clean chaos-test-kafka-full \
	pgbench-test-kafka-setup pgbench-test-kafka pgbench-test-kafka-clean pgbench-test-kafka-full \
	chaos-test-full pgbench-test-full \
	init typos before-git-push snapshot-unit-test \
	snapshot-test snapshot-test-up snapshot-test-sqlite snapshot-test-mysql snapshot-test-sqlserver snapshot-test-kafka snapshot-test-clean \
	snapshot-bench-sqlite snapshot-bench-mysql snapshot-bench-sqlserver snapshot-bench-kafka

# Default target
help:
	@echo "PostgreSQL CDC Development Commands"
	@echo ""
	@echo "Development:"
	@echo "  build          Build the Rust application"
	@echo "  check          Check code with cargo check"
	@echo "  test           Run tests"
	@echo "  format         Format code with rustfmt"
	@echo "  update-deps    Bump all Cargo.toml deps to latest stable (pinned)"
	@echo "  run            Run the application locally"
	@echo "  init           Install what before-git-push needs and is missing (rustfmt, cargo-audit, typos); checks docker, cmake, libpq, openssl"
	@echo "  typos          Spell check (the CI typos job)"
	@echo "  before-git-push  What CI checks: init, check, build, format, typos, audit, test, doc-check,"
	@echo "                 then the snapshot unit tests and all four snapshot e2e suites (needs docker, ~25 min)"
	@echo ""
	@echo "Docker:"
	@echo "  docker-build   Build Docker services"
	@echo "  docker-start   Start Docker services"
	@echo "  docker-stop    Stop Docker services" 
	@echo "  docker-restart Restart Docker services"
	@echo "  docker-clean   Clean Docker resources"
	@echo "  docker-logs    Show Docker logs"
	@echo "  docker-status  Show Docker service status"
	@echo ""
	@echo "Database:"
	@echo "  psql           Connect to PostgreSQL"
	@echo "  mysql          Connect to MySQL"
	@echo "  test-data      Insert test data"
	@echo "  show-data      Show data in both databases"
	@echo ""
	@echo "MySQL Chaos Testing:"
	@echo "  chaos-test-mysql-setup   Set up and start services for MySQL chaos testing"
	@echo "  chaos-test-mysql         Run chaos integration tests against MySQL"
	@echo "  chaos-test-mysql-clean   Clean up after MySQL chaos testing"
	@echo "  chaos-test-mysql-full    Full MySQL chaos test cycle"
	@echo ""
	@echo "MySQL PGBench Testing:"
	@echo "  pgbench-test-mysql-setup Set up and start services for MySQL pgbench testing"
	@echo "  pgbench-test-mysql       Run pgbench chaos integration tests against MySQL"
	@echo "  pgbench-test-mysql-clean Clean up after MySQL pgbench testing"
	@echo "  pgbench-test-mysql-full  Full MySQL pgbench test cycle"
	@echo ""
	@echo "SQL Server Chaos Testing:"
	@echo "  chaos-test-sqlserver-setup   Set up SQL Server chaos testing environment"
	@echo "  chaos-test-sqlserver         Run chaos tests against SQL Server"
	@echo "  chaos-test-sqlserver-clean   Clean up SQL Server chaos testing"
	@echo "  chaos-test-sqlserver-full    Full SQL Server chaos test cycle"
	@echo ""
	@echo "SQL Server PGBench Testing:"
	@echo "  pgbench-test-sqlserver-setup Set up SQL Server pgbench testing environment"
	@echo "  pgbench-test-sqlserver       Run pgbench tests against SQL Server"
	@echo "  pgbench-test-sqlserver-clean Clean up SQL Server pgbench testing"
	@echo "  pgbench-test-sqlserver-full  Full SQL Server pgbench test cycle"
	@echo ""
	@echo "SQLite Chaos Testing:"
	@echo "  chaos-test-sqlite-setup      Set up SQLite chaos testing environment"
	@echo "  chaos-test-sqlite            Run chaos tests against SQLite"
	@echo "  chaos-test-sqlite-clean      Clean up SQLite chaos testing"
	@echo "  chaos-test-sqlite-full       Full SQLite chaos test cycle"
	@echo ""
	@echo "SQLite PGBench Testing:"
	@echo "  pgbench-test-sqlite-setup    Set up SQLite pgbench testing environment"
	@echo "  pgbench-test-sqlite          Run pgbench tests against SQLite"
	@echo "  pgbench-test-sqlite-clean    Clean up SQLite pgbench testing"
	@echo "  pgbench-test-sqlite-full     Full SQLite pgbench test cycle"
	@echo ""
	@echo "Kafka Chaos Testing:"
	@echo "  chaos-test-kafka-setup       Set up Kafka chaos testing environment"
	@echo "  chaos-test-kafka             Run chaos tests against Kafka"
	@echo "  chaos-test-kafka-clean       Clean up Kafka chaos testing"
	@echo "  chaos-test-kafka-full        Full Kafka chaos test cycle"
	@echo ""
	@echo "Kafka PGBench Testing:"
	@echo "  pgbench-test-kafka-setup     Set up Kafka pgbench testing environment"
	@echo "  pgbench-test-kafka           Run pgbench tests against Kafka"
	@echo "  pgbench-test-kafka-clean     Clean up Kafka pgbench testing"
	@echo "  pgbench-test-kafka-full      Full Kafka pgbench test cycle"
	@echo ""
	@echo "Aggregate Testing:"
	@echo "  chaos-test-full              Run chaos tests for all destinations"
	@echo "  pgbench-test-full            Run pgbench tests for all destinations"
	@echo ""
	@echo "Initial Snapshot Testing (needs docker; containers are kept after a failure):"
	@echo "  snapshot-unit-test           Snapshot unit tests that need no services (as the CI job does)"
	@echo "  snapshot-test-up             Start the PostgreSQL source (docker-compose.snapshot-test.yml)"
	@echo "  snapshot-test-sqlite         Run snapshot end-to-end tests against SQLite"
	@echo "  snapshot-test-mysql          Run snapshot end-to-end tests against MySQL"
	@echo "  snapshot-test-sqlserver      Run snapshot end-to-end tests against SQL Server"
	@echo "  snapshot-test-kafka          Run snapshot end-to-end tests against Kafka"
	@echo "  snapshot-test-clean          Remove the snapshot test containers"
	@echo "  snapshot-bench-sqlite        Snapshot throughput benchmark against SQLite"
	@echo "  snapshot-bench-mysql         Snapshot throughput benchmark against MySQL"
	@echo "  snapshot-bench-sqlserver     Snapshot throughput benchmark against SQL Server"
	@echo "  snapshot-bench-kafka         Snapshot throughput benchmark against Kafka"
	@echo "  snapshot-test                Run all destinations, then clean up"
	@echo ""

# Development commands
build:
	cargo build 

check:
	cargo check
# 	cargo clippy -- -D warnings

test:
	cd ./pg2any-lib && cargo test
	cd ./pg2any-lib && cargo test --features metrics --test metrics_zero_lsn_tests --test metrics_stream_health_tests

audit:
	cargo audit

# Bump every workspace dep in Cargo.toml to the latest stable version,
# pinned to its full minimum version. Drop --incompatible for compatible-only (no major bumps). Run `make check test` afterwards to confirm it still builds.
update-deps:
	@command -v cargo-upgrade >/dev/null 2>&1 || cargo install cargo-edit --locked
	cargo upgrade --incompatible
	cargo update

format:
	cargo fmt --all
	cargo fmt --all -- --check
	
run:
	cargo run

doc-check:
	cargo doc --no-deps --all-features

# Idempotent: installs only what is missing. The system packages are named, not installed.
init:
	@if command -v rustup >/dev/null 2>&1; then rustup component add rustfmt; fi
	@command -v cargo-audit >/dev/null 2>&1 || cargo install cargo-audit --locked
	@command -v typos >/dev/null 2>&1 || cargo install typos-cli --locked
	@missing=""; \
	for tool in cmake pkg-config docker; do \
		command -v $$tool >/dev/null 2>&1 || missing="$$missing $$tool"; \
	done; \
	docker compose version >/dev/null 2>&1 || missing="$$missing docker-compose-plugin"; \
	pkg-config --exists libpq openssl 2>/dev/null || missing="$$missing libpq-dev libssl-dev"; \
	if [ -n "$$missing" ]; then \
		echo "init: missing system packages:$$missing (Debian/Ubuntu: sudo apt-get install -y cmake pkg-config libpq-dev libssl-dev libcurl4-openssl-dev docker.io docker-compose-v2)"; \
		exit 1; \
	fi

typos:
	typos

# `init` first, then the fast checks, then what the snapshot CI workflow runs: its unit job and, with
# docker, the four end-to-end suites. A failing e2e run leaves its containers up for inspection
# (snapshot-test-clean).
before-git-push: init check build format typos audit test doc-check snapshot-unit-test snapshot-test

# Docker commands
docker-build:
	docker compose build

docker-start:
	docker compose up -d --remove-orphans postgres mysql

docker-stop:
	docker compose down

docker-restart: docker-stop docker-start

docker-clean:
	docker compose down -v
	docker system prune -f

docker-logs:
	docker compose logs -f

docker-status:
	docker compose ps

psql:
	psql -h 127.0.0.1 -U postgres -p 5432 postgres

mysql:
	mysql -h 127.0.0.1 -P 3306 -u root -ptest.123 mysql

clean:
	cargo clean

# MySQL Chaos Testing commands
chaos-test-mysql-setup:
	@echo "Setting up MySQL chaos testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_mysql 2>/dev/null || true
	@sleep 3
	@docker compose -f docker-compose.chaos-test.yml up --build --remove-orphans -d
	@echo "Waiting for services to be healthy..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test.yml ps

chaos-test-mysql:
	@echo "Running chaos integration tests against MySQL..."
	@echo "This will randomly restart the CDC application to test graceful shutdown"
	@cd tests/chaos/scripts && ./run_chaos_tests.sh

chaos-test-mysql-clean:
	@echo "Cleaning up MySQL chaos testing environment..."
	@docker compose -f docker-compose.chaos-test.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_mysql 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

chaos-test-mysql-full: chaos-test-mysql-setup chaos-test-mysql chaos-test-mysql-clean
	@echo "Full MySQL chaos test cycle complete!"

chaos-test-mysql-logs:
	@echo "Showing CDC application logs..."
	@docker logs -f cdc_application

# MySQL PGBench Testing commands
pgbench-test-mysql-setup:
	@echo "Setting up MySQL pgbench testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_mysql 2>/dev/null || true
	@sleep 3
	@docker compose -f docker-compose.chaos-test.yml up --build --remove-orphans -d
	@echo "Waiting for services to be healthy..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test.yml ps

pgbench-test-mysql:
	@echo "Running pgbench chaos integration test against MySQL..."
	@echo "This will run pgbench while randomly restarting the CDC application"
	@cd tests/chaos/scripts && ./run_pgbench_chaos_test.sh

pgbench-test-mysql-clean:
	@echo "Cleaning up MySQL pgbench testing environment..."
	@docker compose -f docker-compose.chaos-test.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_mysql 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."
	@echo "Cleanup complete."

pgbench-test-mysql-full: pgbench-test-mysql-setup pgbench-test-mysql pgbench-test-mysql-clean
	@echo "Full MySQL pgbench test cycle complete!"

pgbench-test-mysql-logs:
	@echo "Showing CDC application logs..."
	@docker logs -f cdc_application

# Helper: find sqlcmd path inside SQL Server container
SQLSERVER_SA_PASSWORD ?= Test.123!
SQLCMD_EXEC = docker exec cdc_sqlserver bash -c 'if [ -x /opt/mssql-tools18/bin/sqlcmd ]; then /opt/mssql-tools18/bin/sqlcmd "$$@"; elif [ -x /opt/mssql-tools/bin/sqlcmd ]; then /opt/mssql-tools/bin/sqlcmd "$$@"; else echo "sqlcmd not found" >&2; exit 1; fi' --

# SQL Server Chaos Testing commands
chaos-test-sqlserver-setup:
	@echo "Setting up SQL Server chaos testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_sqlserver 2>/dev/null || true
	@sleep 3
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml build cdc_app
	@echo "Starting PostgreSQL and SQL Server..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml up -d --remove-orphans postgres sqlserver
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Waiting for SQL Server to be ready..."
	@timeout 120 bash -c 'until docker ps --filter name=cdc_sqlserver --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Initializing SQL Server database..."
	@$(SQLCMD_EXEC) -S localhost -U sa -P '$(SQLSERVER_SA_PASSWORD)' -C -i /init/init_sqlserver.sql
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test-sqlserver.yml ps

chaos-test-sqlserver:
	@echo "Running chaos integration tests against SQL Server..."
	@cd tests/chaos/scripts && ./run_chaos_tests_sqlserver.sh

chaos-test-sqlserver-clean:
	@echo "Cleaning up SQL Server chaos testing environment..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_sqlserver 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

chaos-test-sqlserver-full: chaos-test-sqlserver-setup chaos-test-sqlserver chaos-test-sqlserver-clean
	@echo "Full SQL Server chaos test cycle complete!"

chaos-test-sqlserver-logs:
	@echo "Showing CDC application logs..."
	@docker logs -f cdc_application

# SQL Server PGBench Testing commands
pgbench-test-sqlserver-setup:
	@echo "Setting up SQL Server pgbench testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_sqlserver 2>/dev/null || true
	@sleep 3
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml build cdc_app
	@echo "Starting PostgreSQL and SQL Server..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml up -d --remove-orphans postgres sqlserver
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Waiting for SQL Server to be ready..."
	@timeout 120 bash -c 'until docker ps --filter name=cdc_sqlserver --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Initializing SQL Server database..."
	@$(SQLCMD_EXEC) -S localhost -U sa -P '$(SQLSERVER_SA_PASSWORD)' -C -i /init/init_sqlserver.sql
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test-sqlserver.yml ps

pgbench-test-sqlserver:
	@echo "Running pgbench chaos integration test against SQL Server..."
	@cd tests/chaos/scripts && ./run_pgbench_chaos_test_sqlserver.sh

pgbench-test-sqlserver-clean:
	@echo "Cleaning up SQL Server pgbench testing environment..."
	@docker compose -f docker-compose.chaos-test-sqlserver.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_sqlserver 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

pgbench-test-sqlserver-full: pgbench-test-sqlserver-setup pgbench-test-sqlserver pgbench-test-sqlserver-clean
	@echo "Full SQL Server pgbench test cycle complete!"

# SQLite Chaos Testing commands
chaos-test-sqlite-setup:
	@echo "Setting up SQLite chaos testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres 2>/dev/null || true
	@sleep 3
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml build cdc_app
	@echo "Starting PostgreSQL..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml up -d --remove-orphans postgres
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Initializing SQLite database schema..."
	@docker exec cdc_application sqlite3 /app/data/cdc_target.db ".read /init/init_sqlite.sql"
	@docker compose -f docker-compose.chaos-test-sqlite.yml ps

chaos-test-sqlite:
	@echo "Running chaos integration tests against SQLite..."
	@cd tests/chaos/scripts && ./run_chaos_tests_sqlite.sh

chaos-test-sqlite-clean:
	@echo "Cleaning up SQLite chaos testing environment..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

chaos-test-sqlite-full: chaos-test-sqlite-setup chaos-test-sqlite chaos-test-sqlite-clean
	@echo "Full SQLite chaos test cycle complete!"

chaos-test-sqlite-logs:
	@echo "Showing CDC application logs..."
	@docker logs -f cdc_application

# SQLite PGBench Testing commands
pgbench-test-sqlite-setup:
	@echo "Setting up SQLite pgbench testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres 2>/dev/null || true
	@sleep 3
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml build cdc_app
	@echo "Starting PostgreSQL..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml up -d --remove-orphans postgres
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Initializing SQLite database schema..."
	@docker exec cdc_application sqlite3 /app/data/cdc_target.db ".read /init/init_sqlite.sql"
	@docker compose -f docker-compose.chaos-test-sqlite.yml ps

pgbench-test-sqlite:
	@echo "Running pgbench chaos integration test against SQLite..."
	@cd tests/chaos/scripts && ./run_pgbench_chaos_test_sqlite.sh

pgbench-test-sqlite-clean:
	@echo "Cleaning up SQLite pgbench testing environment..."
	@docker compose -f docker-compose.chaos-test-sqlite.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

pgbench-test-sqlite-full: pgbench-test-sqlite-setup pgbench-test-sqlite pgbench-test-sqlite-clean
	@echo "Full SQLite pgbench test cycle complete!"

# Kafka Chaos Testing commands
chaos-test-kafka-setup:
	@echo "Setting up Kafka chaos testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@chmod +x tests/chaos/scenarios/verify_kafka/*.sh 2>/dev/null || true
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-kafka.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_kafka 2>/dev/null || true
	@sleep 3
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-kafka.yml build cdc_app
	@echo "Starting PostgreSQL and Kafka..."
	@docker compose -f docker-compose.chaos-test-kafka.yml up -d --remove-orphans postgres kafka
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Waiting for Kafka to be ready..."
	@timeout 120 bash -c 'until docker ps --filter name=cdc_kafka --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-kafka.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test-kafka.yml ps

chaos-test-kafka:
	@echo "Running chaos integration tests against Kafka..."
	@cd tests/chaos/scripts && ./run_chaos_tests_kafka.sh

chaos-test-kafka-clean:
	@echo "Cleaning up Kafka chaos testing environment..."
	@docker compose -f docker-compose.chaos-test-kafka.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_kafka 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

chaos-test-kafka-full: chaos-test-kafka-setup chaos-test-kafka chaos-test-kafka-clean
	@echo "Full Kafka chaos test cycle complete!"

chaos-test-kafka-logs:
	@echo "Showing CDC application logs..."
	@docker logs -f cdc_application

# Kafka PGBench Testing commands
pgbench-test-kafka-setup:
	@echo "Setting up Kafka pgbench testing environment..."
	@chmod +x tests/chaos/scripts/*.sh
	@chmod +x tests/chaos/scenarios/verify_kafka/*.sh 2>/dev/null || true
	@echo "Cleaning up previous state..."
	@docker compose -f docker-compose.chaos-test-kafka.yml down -v 2>/dev/null || true
	@echo "Building CDC application image..."
	@docker compose -f docker-compose.chaos-test-kafka.yml build cdc_app
	@echo "Starting PostgreSQL and Kafka..."
	@docker compose -f docker-compose.chaos-test-kafka.yml up -d --remove-orphans postgres kafka
	@echo "Waiting for PostgreSQL to be ready..."
	@timeout 60 bash -c 'until docker exec cdc_postgres pg_isready -U postgres 2>/dev/null; do sleep 2; done'
	@docker exec cdc_postgres psql -U postgres -c "SELECT pg_drop_replication_slot('cdc_slot') FROM pg_replication_slots WHERE slot_name = 'cdc_slot';" 2>/dev/null || true
	@echo "Waiting for Kafka to be ready..."
	@timeout 120 bash -c 'until docker ps --filter name=cdc_kafka --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@echo "Starting CDC application..."
	@docker compose -f docker-compose.chaos-test-kafka.yml up -d cdc_app
	@echo "Waiting for CDC application to initialize..."
	@timeout 60 bash -c 'until docker ps --filter name=cdc_application --format "{{.Status}}" | grep -q healthy; do sleep 5; done'
	@docker compose -f docker-compose.chaos-test-kafka.yml ps

pgbench-test-kafka:
	@echo "Running pgbench chaos integration test against Kafka..."
	@cd tests/chaos/scripts && ./run_pgbench_chaos_test_kafka.sh

pgbench-test-kafka-clean:
	@echo "Cleaning up Kafka pgbench testing environment..."
	@docker compose -f docker-compose.chaos-test-kafka.yml down -v --remove-orphans 2>/dev/null || true
	@docker rm -f cdc_application cdc_postgres cdc_kafka 2>/dev/null || true
	@docker network rm chaos_test_network 2>/dev/null || true
	@sleep 3
	@echo "Cleanup complete."

pgbench-test-kafka-full: pgbench-test-kafka-setup pgbench-test-kafka pgbench-test-kafka-clean
	@echo "Full Kafka pgbench test cycle complete!"

# Aggregate Testing commands - run all destinations
chaos-test-full: chaos-test-mysql-full chaos-test-sqlserver-full chaos-test-sqlite-full chaos-test-kafka-full
	@echo "All chaos tests complete!"

pgbench-test-full: pgbench-test-mysql-full pgbench-test-sqlserver-full pgbench-test-sqlite-full pgbench-test-kafka-full
	@echo "All pgbench tests complete!"

# Initial snapshot end-to-end tests. The tests live in pg2any-lib/tests/snapshot_e2e_*.rs and are
# #[ignore]d; they run here against the containers of docker-compose.snapshot-test.yml.
# Containers are removed only by snapshot-test-clean, so a failing run can be inspected.
SNAPSHOT_COMPOSE = docker compose -f docker-compose.snapshot-test.yml
SNAPSHOT_PG_URL ?= postgresql://postgres:test.123@127.0.0.1:5432/postgres?replication=database
SNAPSHOT_MYSQL_URL ?= mysql://cdc_user:test.123@127.0.0.1:3306/cdc_db
SNAPSHOT_SQLSERVER_URL ?= Server=tcp:127.0.0.1,1433;Database=cdc_db;User Id=sa;Password=Test.123!;TrustServerCertificate=true
SNAPSHOT_KAFKA_BROKERS ?= 127.0.0.1:9094
SNAPSHOT_TEST_ARGS = -- --ignored --test-threads=1 --nocapture --skip bench_
# Throughput benchmarks (bench_snapshot_throughput_<dest>): same services, only the `bench_` tests.
# `make snapshot-bench-mysql SNAPSHOT_BENCH_CARGO_FLAGS=--release` measures an optimised build.
SNAPSHOT_BENCH_CARGO_FLAGS ?=
SNAPSHOT_BENCH_ARGS = -- --ignored --test-threads=1 --nocapture bench_

# The `unit` job of .github/workflows/snapshot_integration_test.yml: no services needed.
snapshot-unit-test:
	cd pg2any-lib && cargo test --lib snapshot
	cd pg2any-lib && cargo test --lib --features kafka destinations::kafka
	cd pg2any-lib && cargo test --features kafka --test snapshot_e2e_kafka

snapshot-test-up:
	$(SNAPSHOT_COMPOSE) up -d --wait

snapshot-test-sqlite: snapshot-test-up
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' cargo test --features metrics --test snapshot_e2e_sqlite $(SNAPSHOT_TEST_ARGS)

snapshot-test-mysql:
	$(SNAPSHOT_COMPOSE) --profile mysql up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_MYSQL_URL='$(SNAPSHOT_MYSQL_URL)' cargo test --test snapshot_e2e_mysql $(SNAPSHOT_TEST_ARGS)

snapshot-test-sqlserver:
	$(SNAPSHOT_COMPOSE) --profile sqlserver up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_SQLSERVER_URL='$(SNAPSHOT_SQLSERVER_URL)' cargo test --test snapshot_e2e_sqlserver $(SNAPSHOT_TEST_ARGS)

snapshot-test-kafka:
	$(SNAPSHOT_COMPOSE) --profile kafka up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_KAFKA_BROKERS='$(SNAPSHOT_KAFKA_BROKERS)' cargo test --features kafka --test snapshot_e2e_kafka $(SNAPSHOT_TEST_ARGS)

snapshot-bench-sqlite: snapshot-test-up
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' cargo test $(SNAPSHOT_BENCH_CARGO_FLAGS) --test snapshot_e2e_sqlite $(SNAPSHOT_BENCH_ARGS)

snapshot-bench-mysql:
	$(SNAPSHOT_COMPOSE) --profile mysql up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_MYSQL_URL='$(SNAPSHOT_MYSQL_URL)' cargo test $(SNAPSHOT_BENCH_CARGO_FLAGS) --test snapshot_e2e_mysql $(SNAPSHOT_BENCH_ARGS)

snapshot-bench-sqlserver:
	$(SNAPSHOT_COMPOSE) --profile sqlserver up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_SQLSERVER_URL='$(SNAPSHOT_SQLSERVER_URL)' cargo test $(SNAPSHOT_BENCH_CARGO_FLAGS) --test snapshot_e2e_sqlserver $(SNAPSHOT_BENCH_ARGS)

snapshot-bench-kafka:
	$(SNAPSHOT_COMPOSE) --profile kafka up -d --wait
	cd pg2any-lib && PG2ANY_TEST_PG_URL='$(SNAPSHOT_PG_URL)' PG2ANY_TEST_KAFKA_BROKERS='$(SNAPSHOT_KAFKA_BROKERS)' cargo test $(SNAPSHOT_BENCH_CARGO_FLAGS) --features kafka --test snapshot_e2e_kafka $(SNAPSHOT_BENCH_ARGS)

snapshot-test-clean:
	$(SNAPSHOT_COMPOSE) --profile mysql --profile sqlserver --profile kafka down -v --remove-orphans

snapshot-test:
	$(MAKE) -j1 snapshot-test-sqlite snapshot-test-mysql snapshot-test-sqlserver snapshot-test-kafka
	$(MAKE) snapshot-test-clean
