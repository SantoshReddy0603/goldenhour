PY ?= $(HOME)/.venvs/goldenhour/bin/python

.PHONY: test up demo check down
test:
	$(PY) -m pytest -q tests

up:
	docker compose up -d --build redpanda topics normalizer detector dispatcher

demo:
	scripts/run_local.sh all

check:
	$(PY) scripts/check_e2e.py

down:
	docker compose --profile sim --profile dashboard down -v
