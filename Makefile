COMPOSE := docker compose
CONTRACT ?= contracts/wiki.recentchange/v1
APP := $(COMPOSE) --profile app run --rm --no-deps validator python -m wikistream

up:
	$(COMPOSE) up -d --wait
	$(COMPOSE) --profile app build validator
	$(COMPOSE) --profile app run --rm --no-deps validator python -m wikistream streams

run:
	$(COMPOSE) --profile app up -d --build producer validator lander hourly

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

migrate:
	bash docker/migrate.sh

check:
	uv run ruff check .
	uv run ruff format --check .
	uv run pytest tests/unit -q

test-int:
	uv run pytest tests/integration -q

register:
	REGISTRY_URL=http://localhost:8080/apis/ccompat/v7 uv run python -m contractgate register --contract $(CONTRACT)

daily:
	@test -n "$(DAY)" || { echo "usage: make daily DAY=YYYY-MM-DD" >&2; exit 2; }
	mkdir -p data/landing/_daily
	$(APP) daily-inputs --day $(DAY) --out /data/landing/_daily/$(DAY).list
	N=$$(cat data/landing/_daily/$(DAY).list.max_file_id) && \
	OUT=/data/landing/_daily/day=$(DAY)/file-$$N && \
	$(COMPOSE) --profile spark run --rm spark /work/spark/daily.py --day $(DAY) --files /data/landing/_daily/$(DAY).list --out $$OUT && \
	$(APP) load-daily --day $(DAY) --input $$OUT --max-file-id $$N

clean-dev-subjects:
	REGISTRY_URL=http://localhost:8080/apis/ccompat/v7 uv run python -m scripts.clean_dev_subjects

drill:
	uv run python scripts/drill.py $(NAME)

N ?= 100000
BAD_EVERY ?= 100
RUNS ?= 3
perf:
	uv run python scripts/perf_validator.py --n $(N) --bad-every $(BAD_EVERY) --runs $(RUNS)

demo:
	@echo "demo: not built"

.PHONY: up run down ps logs migrate check test-int register clean-dev-subjects daily drill perf demo
