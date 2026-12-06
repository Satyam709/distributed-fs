.PHONY: proto-gen build-storage build-metadata build-client build-console build-all
.PHONY: console-web console-web-check
.PHONY: test-storage test-all integration-test
.PHONY: fmt go-fmt pb-fmt
.PHONY: fmt-check go-fmt-check pb-fmt-check
.PHONY: lint go-lint pb-lint
.PHONY: check-tools run-cluster demo chaos bench
proto-gen: check-buf     # regenerate all pb.go files from protos
	buf generate
build-storage:   # build storage node binary
	go build -o bin/storage ./storage/cmd
build-metadata:  # build metadata node binary
	go build -o bin/metadata ./metadata/cmd
build-client: build-dfs-cli
build-dfs-cli:    # build client binary
	go build -o bin/client/dfs-cli ./client/cmd/dfs-cli
build-console: console-web   # build web console binary with the embedded UI
	go build -tags consoleweb -o bin/dfs-console ./console/cmd/dfs-console
console-web:     # build the web UI into console/web/dist
	cd console/web && npm ci && npm run build
console-web-check: # web UI gate: install, lint, typecheck, test, build
	cd console/web && npm ci && npm run lint && npm run typecheck && npm test -- --run && npm run build
build-all: 	build-storage build-client build-metadata build-console
test-storage:    # run storage package tests

test-all:        # all tests (unit + component, excludes integration)
	go test -count=1 -short ./...

integration-test: # run integration tests (metadata + storage cluster)
	go test -tags integration -race -count=1 -timeout 600s -v ./integration/...
# chaos: seeded in-process chaos runs (integration/chaos), one go test per
# scenario (each with its own -timeout 3600s). SEEDS is N, A-B or a comma
# list; SEED=<n> SCENARIO=<name> reproduces one run. Each run's result is
# appended to $(CHAOS_SUMMARY) as soon as it finishes, so a timed-out
# scenario keeps the results before it; the last line totals every run.
SEEDS ?= 1-20
SCENARIO ?=
CHAOS_SCENARIOS := kill-storage isolate-storage isolate-leader kill-meta slow-link flip-byte mixed
CHAOS_SUMMARY := integration/chaos/out/summary.txt
chaos:           # run the chaos scenarios: make chaos [SEEDS=1-20] [SEED=n] [SCENARIO=name]
	@mkdir -p $(dir $(CHAOS_SUMMARY)); rm -f $(CHAOS_SUMMARY); failed=; \
	for s in $(if $(SCENARIO),$(SCENARIO),$(CHAOS_SCENARIOS)); do \
		go test -tags chaos -race -count=1 -timeout 3600s ./integration/chaos -run TestChaos \
			-chaos.seeds=$(if $(SEED),$(SEED),$(SEEDS)) -chaos.scenario=$$s || failed="$$failed $$s"; \
	done; \
	touch $(CHAOS_SUMMARY); \
	total=$$(grep -cE '^[a-z-]+ +seed=' $(CHAOS_SUMMARY)); \
	passed=$$(grep -cE '^[a-z-]+ +seed=[0-9]+ +PASS ' $(CHAOS_SUMMARY)); \
	echo "chaos: $$passed/$$total runs passed" >> $(CHAOS_SUMMARY); \
	if [ -n "$$failed" ]; then echo "chaos: failed scenarios:$$failed" >> $(CHAOS_SUMMARY); fi; \
	cat $(CHAOS_SUMMARY); [ -z "$$failed" ]
# bench: fan-out (v0-fanout) vs pipeline (HEAD) upload/download benchmark on
# a native 1 metadata + 3 storage cluster; see docs/EVALUATION.md. Results go
# to .bench/<label>.json. BENCH_ARGS passes options to scripts/bench.sh,
# e.g. BENCH_ARGS="--netem 5ms" (needs passwordless sudo).
BENCH_ARGS ?=
bench:           # benchmark v0-fanout vs HEAD and print a comparison table
	./scripts/bench.sh v0-fanout --label fanout $(BENCH_ARGS)
	./scripts/bench.sh HEAD --label pipeline $(BENCH_ARGS)
	@./scripts/bench.sh compare .bench/fanout.json .bench/pipeline.json
run-cluster:     # start cluster via docker compose
	./scripts/run-cluster.sh -m 1 -s 3 up -d --build
demo:            # build + run cluster + show logs
	./scripts/run-cluster.sh -m 1 -s 3 up -d --build && \
		sleep 5 && \
		docker compose -f scripts/docker-compose.yml logs -f

# func to check for a specific tool
define check_tool
	@which $(1) > /dev/null 2>&1 || ( \
		echo "Error: $(1) is not installed."; \
		exit 1)
endef

# checks if required tools are installed
check-buf:
	$(call check_tool,buf)

check-golangci-lint:
	$(call check_tool,golangci-lint)

fmt: go-fmt pb-fmt

go-fmt:
	gofmt -w .

pb-fmt:
	buf format -w

fmt-check: go-fmt-check pb-fmt-check

go-fmt-check:
	@if [ -n "$$(gofmt -l .)" ]; then \
		echo "Go code is not formatted. Run 'make go-fmt' to fix."; \
		gofmt -d .; \
		exit 1; \
	fi

pb-fmt-check:
	buf format --diff --exit-code

lint: go-lint pb-lint

go-lint: check-golangci-lint
	golangci-lint run --build-tags=integration ./...

pb-lint: check-buf
	buf lint

install-golangci-lint:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

clean: 
	@echo "Cleaning project directory..."
# 	check root
	@grep -q 'github.com/satyam709/distributed-fs' "go.mod" 2>/dev/null || { echo "go.mod not found: its not root aborting clean" ; exit 2; } 

# remove files
	rm -rf ./data/*
	rm -rf ./manifests_logs