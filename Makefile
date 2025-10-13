#################################################################################
# GLOBALS
#################################################################################

PROJECT_NAME = reddit_stock
PYTHON_INTERPRETER = python3.10

#################################################################################
# COMMANDS
#################################################################################

## Install Python dependencies
.PHONY: requirements
requirements:
	$(PYTHON_INTERPRETER) -m pip install -U pip
	$(PYTHON_INTERPRETER) -m pip install -r requirements.txt

## Delete all compiled Python files
.PHONY: clean
clean:
	@echo "Cleaning build and cache files..."
	find . -type f -name "*.py[co]" -delete
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	rm -rf build dist .pytest_cache .ruff_cache
	@echo "Cleanup complete!"

## Lint using ruff (use `make format` to auto-fix)
.PHONY: lint
lint:
	ruff format --check
	ruff check

## Format source code with ruff
.PHONY: format
format:
	ruff check --fix
	ruff format

## Set up local virtual environment (.venv)
.PHONY: venv
venv:
	$(PYTHON_INTERPRETER) -m venv .venv
	@echo "Virtual environment created. Activate with: source .venv/bin/activate"

#################################################################################
# HELP
#################################################################################

.DEFAULT_GOAL := help

define PRINT_HELP_PYSCRIPT
import re, sys
lines = sys.stdin.read()
matches = re.findall(r'## (.*)\n([a-zA-Z_-]+):', lines)
print("Available commands:\n")
for desc, cmd in matches:
    print(f"{cmd:20} {desc}")
endef
export PRINT_HELP_PYSCRIPT

help:
	@$(PYTHON_INTERPRETER) -c "$$PRINT_HELP_PYSCRIPT" < $(MAKEFILE_LIST)
