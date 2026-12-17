GOCMD := go
GOBUILD := $(GOCMD) build
GOCLEAN := $(GOCMD) clean
GOTEST := $(GOCMD) test
GOFMT := $(GOCMD) fmt
GOVET := $(GOCMD) vet
BINARY_NAME := logwarts
BUILD_DIR := ./build

.PHONY: all
all: fmt vet test build ## Format code, vet, run tests, and build the project

# Format the code
.PHONY: fmt
fmt: ## Format the code using go fmt
	@echo "Formatting Go code..."
	@$(GOFMT) ./...

.PHONY: vet
vet: ## Report suspicious code with go vet
	@echo "Vetting Go code..."
	@$(GOVET) ./...

.PHONY: test
test: ## Run all tests with verbose output
	@echo "Running tests..."
	@$(GOTEST) -v ./...

.PHONY: vuln
vuln: ## Scan dependencies for known vulnerabilities with govulncheck
	@echo "Checking for vulnerabilities..."
	@GOTOOLCHAIN=$$($(GOCMD) env GOVERSION) $(GOCMD) run golang.org/x/vuln/cmd/govulncheck@latest ./...

.PHONY: build
build: ## Build the binary executable
	@echo "Building the project..."
	@$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) ./cmd/logwarts

.PHONY: clean
clean: ## Clean build artifacts and remove the binary
	@echo "Cleaning up..."
	@$(GOCLEAN)
	@rm -rf $(BUILD_DIR)

.PHONY: run
run: build ## Build and run the application
	@echo "Running the application..."
	@$(BUILD_DIR)/$(BINARY_NAME)

.PHONY: deps
deps: ## Install project dependencies
	@echo "Installing dependencies..."
	@$(GOCMD) mod download

.PHONY: update-deps
update-deps: ## Update project dependencies to their latest versions
	@echo "Updating dependencies..."
	@$(GOCMD) get -u ./...
	@$(GOCMD) mod tidy

.PHONY: check
check: fmt vet test ## Format code, vet, and run tests

.PHONY: tidy
tidy: ## Add missing and remove unused dependencies
	@echo "Tidying dependencies..."
	@$(GOCMD) mod tidy

.PHONY: symlink
symlink: build ## Create symlink in /usr/local/bin
	@echo "Symlinking logwarts..."
	@sudo ln -sf $(abspath $(BUILD_DIR))/$(BINARY_NAME) /usr/local/bin/$(BINARY_NAME)

.PHONY: help
help: ## Display this help message
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
