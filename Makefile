GO ?= go
.DEFAULT_GOAL := build

.PHONY: run live docker build-pulse build deploy test race vet bench vendor clean

run: build-pulse
	@set -e; . ./scripts/credentials.sh; pulse_credentials; exec ./bin/pulse serve

live: build-pulse
	@set -e; . ./scripts/credentials.sh; pulse_credentials twelve; \
	PULSE_ADDR="$${LIVE_ADDR:-$$PULSE_ADDR}" PULSE_DATA="$${LIVE_DATA:-$${PULSE_DATA:-./data/live.db}}" \
	exec ./bin/pulse live

docker:
	@set -e; . ./scripts/credentials.sh; pulse_credentials; exec docker compose up --build -d

build-pulse:
	mkdir -p bin
	CGO_ENABLED=0 $(GO) build -buildvcs=false -trimpath -ldflags="-s -w" -o bin/pulse ./cmd/pulse

build: build-pulse
	$(GO) build -buildvcs=false -trimpath -o bin/replay ./cmd/replay
	$(GO) build -buildvcs=false -trimpath -o bin/loadgen ./cmd/loadgen

deploy:
	@GO="$(GO)" ./scripts/deploy.sh

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./internal/engine

vendor:
	$(GO) mod tidy
	$(GO) mod vendor

clean:
	rm -rf bin coverage.out coverage.html
