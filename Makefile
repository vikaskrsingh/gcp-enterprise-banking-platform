# ==============================================================================
# Enterprise Banking Lambda Architecture & Data Platform Makefile
# ==============================================================================

.PHONY: help install lint format test test-cov simulate generate-data stream smoke dq-check tf-init tf-plan tf-validate tf-apply deploy clean all

.DEFAULT_GOAL := help

help: ## Show this help menu
	@echo "Enterprise Banking Data Platform - Available Commands:"
	@echo "--------------------------------------------------------"
	@echo "  make install        Install all Python dependencies"
	@echo "  make test           Run unit and integration test suite"
	@echo "  make simulate       Execute full end-to-end data pipeline simulation"
	@echo "  make smoke          Run post-deployment smoke tests"
	@echo "  make generate-data  Generate sample batch files with control files & CDC"
	@echo "  make stream         Run real-time streaming transaction simulator"
	@echo "  make dq-check       Run Data Quality validation rules on sample data"
	@echo "  make lint           Check code formatting and run security scanners"
	@echo "  make format         Auto-format code using black"
	@echo "  make tf-init        Initialize Terraform working directory"
	@echo "  make tf-plan        Generate and show Terraform execution plan"
	@echo "  make tf-validate    Validate Terraform configuration files"
	@echo "  make tf-apply       Apply Terraform infrastructure changes"
	@echo "  make deploy         Execute master deployment script"
	@echo "  make clean          Clean temporary files and simulation caches"
	@echo "  make all            Run lint, test, simulation and smoke test"

install: ## Install python dependencies
	pip install -r requirements.txt

test: ## Run unit and integration tests
	python -m unittest discover tests

test-cov: ## Run tests with coverage
	pytest --cov=. tests/

simulate: ## Run end-to-end simulation
	python scripts/run_end_to_end_simulation.py

generate-data: ## Generate batch .csv.gz + .ctl and CDC files
	python scripts/generate_batch_files.py --output_dir sample_data/batch_lake

stream: ## Run streaming simulator
	python scripts/simulate_banking_stream.py --rate 10 --max_events 30

smoke: ## Run CI post-deployment smoke test
	python scripts/ci_smoke_test.py --environment=prod

dq-check: ## Run Data Quality validator
	python data_quality/dq_validator.py

lint: ## Run linters and security checks
	flake8 . --count --max-line-length=120 --exclude=.venv,__pycache__,.terraform,sample_data
	black --check .
	bandit -r cloud_functions/ dataflow/ vertex_ai/ -q

format: ## Format Python code
	black .

tf-init: ## Initialize Terraform
	cd terraform && terraform init

tf-plan: ## Terraform plan
	cd terraform && terraform plan

tf-validate: ## Terraform validate
	cd terraform && terraform validate

tf-apply: ## Terraform apply
	cd terraform && terraform apply -auto-approve

deploy: ## Run deployment script
	bash scripts/deploy_all.sh

clean: ## Clean build and runtime artifacts
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	rm -rf sample_data/simulation_run/ .pytest_cache/ .coverage

all: lint test simulate smoke ## Run all verification checks
