up:
	docker compose up -d
	@for name in dapr-iggy dapr-iggy-tls; do \
		for try in $$(seq 60); do \
			docker logs $$name 2>&1 | grep -q "server client listeners started" && continue 2; \
			sleep 1; \
		done; \
		echo "$$name did not start"; exit 1; \
	done

down:
	docker compose down

build:
	go build ./...

image:
	docker build -t dapr-iggy .

test:
	go test ./...

test_e2e:
	IGGY_E2E=1 go test -v -race -timeout 5m ./iggy

test_restart:
	IGGY_E2E=restart go test -v -race -timeout 5m -run TestServerRestart ./iggy

vet:
	go vet ./...

lint:
	golangci-lint run --config .golangci.yml

check: vet lint

.PHONY: up down build image test test_e2e test_restart vet lint check
