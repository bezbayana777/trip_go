-include .env
export

.PHONY: generate
generate:
	go tool oapi-codegen -generate types,chi-server -package api -o internal/generated/api.gen.go contracts/openapi/trip-service.openapi.yaml
	go build -o bin/protoc-gen-go$(shell go env GOEXE) google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o bin/protoc-gen-go-grpc$(shell go env GOEXE) google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc --plugin=protoc-gen-go=$(CURDIR)/bin/protoc-gen-go$(shell go env GOEXE) --plugin=protoc-gen-go-grpc=$(CURDIR)/bin/protoc-gen-go-grpc$(shell go env GOEXE) --go_out=internal/generated --go_opt=paths=source_relative --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative -I contracts/proto contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./...

.PHONY: migrate
migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

.PHONY: run
run:
	go run ./cmd/trip-service

.PHONY: down
down:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down


.PHONY: lint
lint:
	golangci-lint fmt --config=.golangci.yml
	golangci-lint run --config=.golangci.yml

.PHONY: test test-integration

test:
	CGO_ENABLED=1 go test -race -count=2 -coverprofile coverage.out -coverpkg "./internal/domain/...,./internal/usecase/..." ./...
	go tool cover -func coverage.out | awk '/^total:/ { found=1; print; gsub("%", "", $$3); if ($$3 + 0 < 50) exit 1 } END { if (!found) exit 1 }'

test-integration:
	CGO_ENABLED=1 go test -race -count=2 -v -tags=integration ./...
