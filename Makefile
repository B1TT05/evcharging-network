.PHONY: install lint test test-unit test-integration coverage image demo demo-down smoke

install:            ## Entorno de desarrollo
	python -m venv .venv && .venv/bin/pip install -e ".[dev]"

lint:               ## Estilo y tipos
	ruff check src tests && ruff format --check src tests && mypy

test-unit:          ## Pruebas rápidas (sin Docker)
	pytest tests/unit

test-integration:   ## Kafka y PostgreSQL reales (necesita Docker)
	pytest tests/integration -m integration

test: test-unit test-integration

coverage:
	pytest tests/unit --cov --cov-report=term --cov-report=html

image:
	docker build -t evcharging:1.1.0 .

demo: image         ## Demo completa en http://localhost:8080
	docker compose up -d --no-build
	@echo "Panel: http://localhost:8080   API: http://localhost:8080/api/docs"

smoke:
	bash scripts/smoke.sh

demo-down:
	docker compose down -v
