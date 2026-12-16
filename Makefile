PROJECT := vin-day28
COMPOSE := docker compose -p $(PROJECT)
PYTHON ?= python3
PROFILES_ALL := --profile core --profile data --profile agents --profile observability

.PHONY: help init-env models up up-core up-data up-agents up-obs stop down status verify test

help:
	@echo "Capstone Day 28 ($(PROJECT)) - Cac lenh chinh:"
	@echo "  make init-env   - Tao .env (sinh secret ngau nhien) va .llm.env mau neu chua co"
	@echo "  make models     - Tai mo hinh embedding 384 chieu vao ./models (1 lan)"
	@echo "  make up         - Khoi dong toan bo 4 profile theo thu tu phu thuoc (idempotent)"
	@echo "  make up-core    - Chi bat profile core (postgres, minio, qdrant, vllm-embedding, litellm)"
	@echo "  make up-data    - Bat core + data (kafka, connect, pipeline, airflow)"
	@echo "  make up-agents  - Bat core + agents (mcp-*, research-agent, sandbox-runner, agent-api)"
	@echo "  make up-obs     - Bat core + observability (redis, clickhouse, langfuse, prometheus, grafana)"
	@echo "  make status     - Xem trang thai cac container"
	@echo "  make verify     - Kiem tra tung chang (CP1-CP6)"
	@echo "  make test       - Chay bo test chap nhan (10 case)"
	@echo "  make stop       - Tam dung toan bo container (giu volume)"
	@echo "  make down       - Dung va xoa container (giu volume)"

init-env:
	@$(PYTHON) scripts/init-env.py

models:
	@$(PYTHON) scripts/download-models.py

up-core: init-env
	$(COMPOSE) --profile core up -d
	@$(PYTHON) scripts/wait-ready.py --profile core

up-data: up-core
	$(COMPOSE) --profile core --profile data up -d
	@$(PYTHON) scripts/wait-ready.py --profile data

up-agents: up-core
	$(COMPOSE) --profile core --profile agents up -d
	@$(PYTHON) scripts/wait-ready.py --profile agents

up-obs: up-core
	$(COMPOSE) --profile core --profile observability up -d
	@$(PYTHON) scripts/wait-ready.py --profile observability

up: init-env models
	$(COMPOSE) --profile core up -d
	@$(PYTHON) scripts/wait-ready.py --profile core
	$(COMPOSE) --profile core --profile data up -d
	@$(PYTHON) scripts/wait-ready.py --profile data
	@$(PYTHON) scripts/bootstrap-all.py
	$(COMPOSE) --profile core --profile data --profile agents up -d
	@$(PYTHON) scripts/wait-ready.py --profile agents
	$(COMPOSE) $(PROFILES_ALL) up -d
	@$(PYTHON) scripts/wait-ready.py --profile observability

stop:
	$(COMPOSE) $(PROFILES_ALL) stop

down:
	$(COMPOSE) $(PROFILES_ALL) down

status:
	$(COMPOSE) $(PROFILES_ALL) ps

verify:
	@$(PYTHON) scripts/verify-cp1.py
	@$(PYTHON) scripts/verify-cp2.py
	@$(PYTHON) scripts/verify-cp3.py
	@$(PYTHON) scripts/verify-cp4.py
	@$(PYTHON) scripts/verify-cp6.py

test:
	@$(PYTHON) tests/run_acceptance.py
