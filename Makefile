CONFIG ?= baseline
CONCURRENCY ?= 4
SPLIT ?= eval
REPEATS ?= 2
export CONFIG
DC = docker compose
EXEC = $(DC) exec -T --user $(shell id -u):$(shell id -g) app python

.PHONY: up health ask remember forget confirm trace seed test test_demo eval load down clean switch rebuild summary
up:
	mkdir -p reports/current
	sh tools/env.sh
	sh tools/e5.sh
	$(DC) build app
	$(DC) up -d --wait db
	$(DC) run --rm --no-deps app python -c "from nimbus.common import init_space; init_space()"
	$(DC) up -d --wait

health:
	$(EXEC) -m tools.health

# make ask USER=boris SESSION=demo TEXT='Какой у нас тариф?'
# make remember KEY=os VALUE='Linux Mint'
# make forget KEY=os
# make confirm ID=...  # proposal_id
# make trace ID=...    # request_id
CLI = $(EXEC) -m nimbus.cli
# USER из окружения содержит имя пользователя ОС.
ifeq ($(origin USER),command line)
CLI += --user "$$USER"
endif
ifdef SESSION
CLI += --session "$$SESSION"
endif
ifdef REQUEST_KEY
CLI += --key "$$REQUEST_KEY"
endif

# Сохраняем знаки $ в тексте без подстановок Make.
ask: override export TEXT := $(value TEXT)
remember: override export VALUE := $(value VALUE)

define read_arg
if [ -z "$${$(1)}" ]; then printf '%s: ' '$(2)'; IFS= read -r $(1) || exit 1; fi; \
: "$${$(1):?Не задано значение $(1)}"
endef

ask:
	@$(call read_arg,TEXT,Вопрос); $(CLI) -- ask "$$TEXT"

remember:
	@$(call read_arg,KEY,Ключ); \
	$(call read_arg,VALUE,Значение); \
	$(CLI) -- remember "$$KEY" "$$VALUE"

forget:
	@$(call read_arg,KEY,Ключ); $(CLI) -- forget "$$KEY"

confirm:
	@$(call read_arg,ID,proposal_id); $(CLI) -- confirm "$$ID"

trace:
	@$(call read_arg,ID,request_id); $(CLI) -- trace "$$ID"

seed:
	$(EXEC) -c "from nimbus.common import init_space; init_space()"

rebuild:
	$(EXEC) -c "from nimbus.common import connect; from nimbus.retrieval import rebuild; rebuild(connect())"

test:
	$(EXEC) tools/validate_data.py
	$(EXEC) -m pytest -p no:cacheprovider -q

test_demo:
	$(EXEC) -m pytest -p no:cacheprovider -v --no-header \
		tests/test_domain.py::test_creation_committed_before_disconnect \
		tests/test_retrieval.py::test_reindex_and_replace_document

eval:
	$(EXEC) -m bench.evaluate --config $(CONFIG) --split $(SPLIT) --repeats $(REPEATS)

load:
	$(EXEC) -m bench.load --config $(CONFIG) --concurrency $(CONCURRENCY)

switch:
	$(DC) up -d --no-deps --force-recreate app
	$(MAKE) health

summary:
	$(EXEC) -m bench.summary

down:
	$(DC) --profile gpu down

clean:
	$(DC) --profile gpu down --volumes

.PHONY: rollout
rollout:
	$(EXEC) -m bench.rollout

.PHONY: traces
traces:
	$(EXEC) -m bench.traces
