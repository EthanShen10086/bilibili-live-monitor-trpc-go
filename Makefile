.PHONY: tools fmt fmt-check lint test test-integration verify hooks build smoke quality-test benchmark coverage-check

tools:
	python3 scripts/quality.py tools
fmt:
	python3 scripts/quality.py fmt
	gofmt -w .
fmt-check:
	python3 scripts/quality.py fmt-check
lint:
	python3 scripts/quality.py lint
	@unformatted=$$(gofmt -l .); if [ -n "$$unformatted" ]; then echo "以下文件未 gofmt:"; echo "$$unformatted"; exit 1; fi
	CGO_ENABLED=0 go vet ./...
	@echo "lint ok"
test:
	python3 scripts/quality.py test
test-integration:
	python3 scripts/quality.py integration
verify:
	python3 scripts/quality.py verify
hooks:
	python3 scripts/hooks.py install
build:
	CGO_ENABLED=0 go build -trimpath -o dist/monitor ./cmd/monitor
smoke: build
	go test -v -race -count=1 -run '^TestSmoke_' ./...
	python3 scripts/smoke.py
quality-test:
	python3 -m unittest discover -s scripts/tests -v
benchmark:
	go test ./internal/monitor -run '^$$' -bench BenchmarkSQLite -benchmem -benchtime=1s -count=3

.PHONY: install-hooks test-all

# 启用仓库 .githooks（pre-commit / pre-push 先串接本机全局 ~/.git-hooks，再执行仓库检查）。
install-hooks:
	git config core.hooksPath .githooks
	chmod +x .githooks/*
	@echo "已启用 .githooks（pre-commit / pre-push 会先串接本机全局 hook）"

# macOS: the race detector links with cgo; if the default SDK .tbd files cannot be
# parsed by the active linker (e.g. CommandLineTools SDK newer than Xcode), fall back to
# the SDK selected by xcrun. Linux CI is unaffected.
RACE_SDK := $(shell if [ "$$(uname -s)" = Darwin ] && [ -z "$$SDKROOT" ] && ! printf 'int main(void){return 0;}\n' | cc -x c - -o /dev/null >/dev/null 2>&1; then xcrun --sdk macosx --show-sdk-path 2>/dev/null; fi)

test-all:
	CGO_ENABLED=0 go test -count=1 ./...
	@race_sdk="$(value SDKROOT)"; if [ -z "$$race_sdk" ]; then race_sdk="$(RACE_SDK)"; fi; if [ -n "$$race_sdk" ]; then export SDKROOT="$$race_sdk"; fi; go test -race -count=1 ./...
	CGO_ENABLED=0 go vet ./...

coverage-check:
	@/bin/bash -o pipefail -c 'go test -coverprofile=/tmp/live-monitor-unit.cov ./internal/... | tee /tmp/live-monitor-unit.out'
	@python3 -c 'import re, subprocess, sys; out = open("/tmp/live-monitor-unit.out").read(); zeros = [l for l in out.splitlines() if "coverage: 0.0%" in l]; total = float(re.search(r"total:\s+\(statements\)\s+([0-9.]+)%", subprocess.check_output(["go", "tool", "cover", "-func=/tmp/live-monitor-unit.cov"], text=True)).group(1)); print(f"unit internal coverage: {total:.1f}% (floor: 52.0%)"); sys.exit(1) if zeros or total < 52.0 else None'
	@rm -f /tmp/live-monitor-unit.cov /tmp/live-monitor-unit.out
