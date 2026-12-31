.DEFAULT_GOAL := local
.PHONY: build test release local verify id targets
DIST ?= $(CURDIR)/dist

ifneq ($(wildcard go.mod),)
BUILD_INPUT := -mod=readonly .
TEST_INPUT := -mod=readonly ./...
else
TEST_INPUT := $(wildcard *.go)
BUILD_INPUT := $(filter-out %_test.go,$(TEST_INPUT))
endif

read_id = jq -er '.spec | .id // .node.type // .provider.id | select(test("^[a-zA-Z0-9_-]+$$"))' plugin.json
compile = CGO_ENABLED=0 go build -trimpath -ldflags="-s -w $(EXTRA_LDFLAGS)" -o

read_targets = jq -er '.spec.platforms | select(length > 0) | map(if test("^[a-z0-9]+/[a-z0-9_]+$$") then . else error("Invalid platform") end) | join(" ")' plugin.json

targets:
	@$(read_targets)

id:
	@$(read_id)

build:
	@python3 ../.github/scripts/release.py dispatch

local:
	@$(compile) app $(BUILD_INPUT)

test:
	go test -count=1 $(TEST_INPUT)

verify: test
	@$(MAKE) release

release:
	@set -eu; \
	id=$$($(read_id)); \
	mkdir -p "$(DIST)"; \
	work=$$(mktemp -d); \
	trap 'rm -rf "$$work"' EXIT; \
	targets=$$($(read_targets)); \
	for target in $$targets; do \
		os=$${target%/*}; arch=$${target#*/}; runner=app; \
		if [ "$$os" = windows ]; then runner=app.exe; fi; \
		GOOS="$$os" GOARCH="$$arch" $(compile) "$$work/$$runner" $(BUILD_INPUT); \
		test -s "$$work/$$runner" && test -x "$$work/$$runner" || exit 1; \
		jq --arg cmd "./$$runner" '.spec.runner.command = $$cmd' plugin.json > "$$work/plugin.json"; \
		file="$$id-$$os-$$arch.zip"; \
		(cd "$$work" && zip -q -T "$$file" plugin.json "$$runner"); \
		mv "$$work/$$file" "$(DIST)/$$file"; \
		echo "$(DIST)/$$file"; \
	done
