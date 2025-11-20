.PHONY: help setup test build run clean docker-up docker-down migrate lint fmt vet coverage

# Variables
BINARY_NAME=saas-factory
GO=go
GOFLAGS=-v
DOCKER_COMPOSE=docker-compose
COVERAGE_FILE=coverage.out
COVERAGE_HTML=coverage.html

# Colors for output
GREEN=\033[0;32m
YELLOW=\033[1;33m
NC=\033[0m # No Color

help: ## Show this help message
	@echo "SaaS Factory - Available Commands"
	@echo "================================="
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  ${GREEN}%-15s${NC} %s\n", $$1, $$2}'

setup: ## Setup local development environment
	@echo "${YELLOW}Setting up local development environment...${NC}"
	@cp .env.example .env 2>/dev/null || true
	@$(GO) mod download
	@$(GO) mod tidy
	@$(MAKE) docker-up
	@echo "${GREEN}Setup complete! Edit .env file with your credentials.${NC}"

test: ## Run all tests
	@echo "${YELLOW}Running tests...${NC}"
	@$(GO) test $(GOFLAGS) ./...
	@echo "${GREEN}Tests completed!${NC}"

test-unit: ## Run unit tests only
	@echo "${YELLOW}Running unit tests...${NC}"
	@$(GO) test $(GOFLAGS) -short ./...

test-integration: ## Run integration tests
	@echo "${YELLOW}Running integration tests...${NC}"
	@$(GO) test $(GOFLAGS) -run Integration ./tests/integration/...

test-e2e: ## Run end-to-end tests
	@echo "${YELLOW}Running e2e tests...${NC}"
	@$(GO) test $(GOFLAGS) ./tests/e2e/...

coverage: ## Generate test coverage report
	@echo "${YELLOW}Generating coverage report...${NC}"
	@$(GO) test -coverprofile=$(COVERAGE_FILE) -covermode=atomic ./...
	@$(GO) tool cover -html=$(COVERAGE_FILE) -o $(COVERAGE_HTML)
	@echo "${GREEN}Coverage report generated: $(COVERAGE_HTML)${NC}"
	@$(GO) tool cover -func=$(COVERAGE_FILE) | grep total | awk '{print "Total coverage: " $$3}'

benchmark: ## Run benchmarks
	@echo "${YELLOW}Running benchmarks...${NC}"
	@$(GO) test -bench=. -benchmem ./...

build: ## Build all services
	@echo "${YELLOW}Building services...${NC}"
	@$(GO) build $(GOFLAGS) -o bin/orchestrator ./cmd/orchestrator
	@$(GO) build $(GOFLAGS) -o bin/research ./cmd/research
	@$(GO) build $(GOFLAGS) -o bin/api ./cmd/api
	@echo "${GREEN}Build complete! Binaries in ./bin/${NC}"

build-docker: ## Build Docker images
	@echo "${YELLOW}Building Docker images...${NC}"
	@docker build -t saas-factory/orchestrator:latest -f deployments/docker/orchestrator/Dockerfile .
	@docker build -t saas-factory/research:latest -f deployments/docker/research/Dockerfile .
	@docker build -t saas-factory/api:latest -f deployments/docker/api/Dockerfile .
	@echo "${GREEN}Docker images built!${NC}"

run: ## Run all services locally
	@echo "${YELLOW}Starting services...${NC}"
	@goreman start

run-orchestrator: ## Run orchestrator service
	@$(GO) run ./cmd/orchestrator

run-research: ## Run research service
	@$(GO) run ./cmd/research

run-api: ## Run API service
	@$(GO) run ./cmd/api

docker-up: ## Start Docker Compose services
	@echo "${YELLOW}Starting Docker Compose services...${NC}"
	@$(DOCKER_COMPOSE) up -d
	@echo "${GREEN}Services started!${NC}"
	@docker-compose ps

docker-down: ## Stop Docker Compose services
	@echo "${YELLOW}Stopping Docker Compose services...${NC}"
	@$(DOCKER_COMPOSE) down
	@echo "${GREEN}Services stopped!${NC}"

docker-logs: ## Show Docker Compose logs
	@$(DOCKER_COMPOSE) logs -f

migrate: ## Run database migrations
	@echo "${YELLOW}Running migrations...${NC}"
	@migrate -path ./migrations -database "postgresql://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@$(POSTGRES_HOST):$(POSTGRES_PORT)/$(POSTGRES_DB)?sslmode=disable" up
	@echo "${GREEN}Migrations complete!${NC}"

migrate-down: ## Rollback database migrations
	@echo "${YELLOW}Rolling back migrations...${NC}"
	@migrate -path ./migrations -database "postgresql://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@$(POSTGRES_HOST):$(POSTGRES_PORT)/$(POSTGRES_DB)?sslmode=disable" down 1

lint: ## Run linter
	@echo "${YELLOW}Running linter...${NC}"
	@golangci-lint run
	@echo "${GREEN}Linting complete!${NC}"

fmt: ## Format code
	@echo "${YELLOW}Formatting code...${NC}"
	@$(GO) fmt ./...
	@goimports -w .
	@echo "${GREEN}Formatting complete!${NC}"

vet: ## Run go vet
	@echo "${YELLOW}Running go vet...${NC}"
	@$(GO) vet ./...
	@echo "${GREEN}Vet complete!${NC}"

clean: ## Clean build artifacts
	@echo "${YELLOW}Cleaning...${NC}"
	@rm -rf bin/
	@rm -rf dist/
	@rm -f $(COVERAGE_FILE) $(COVERAGE_HTML)
	@$(GO) clean -cache
	@echo "${GREEN}Clean complete!${NC}"

install-tools: ## Install required development tools
	@echo "${YELLOW}Installing development tools...${NC}"
	@$(GO) install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	@$(GO) install golang.org/x/tools/cmd/goimports@latest
	@$(GO) install github.com/cosmtrek/air@latest
	@$(GO) install github.com/mattn/goreman@latest
	@$(GO) install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest
	@echo "${GREEN}Tools installed!${NC}"

generate: ## Generate code (mocks, etc.)
	@echo "${YELLOW}Generating code...${NC}"
	@$(GO) generate ./...
	@echo "${GREEN}Code generation complete!${NC}"

deps: ## Download and tidy dependencies
	@echo "${YELLOW}Managing dependencies...${NC}"
	@$(GO) mod download
	@$(GO) mod tidy
	@echo "${GREEN}Dependencies updated!${NC}"

security: ## Run security scan
	@echo "${YELLOW}Running security scan...${NC}"
	@gosec ./...
	@echo "${GREEN}Security scan complete!${NC}"

k8s-deploy: ## Deploy to Kubernetes
	@echo "${YELLOW}Deploying to Kubernetes...${NC}"
	@kubectl apply -k deployments/kubernetes/overlays/dev
	@echo "${GREEN}Deployment complete!${NC}"

k8s-delete: ## Delete from Kubernetes
	@echo "${YELLOW}Deleting from Kubernetes...${NC}"
	@kubectl delete -k deployments/kubernetes/overlays/dev
	@echo "${GREEN}Deletion complete!${NC}"

.DEFAULT_GOAL := help