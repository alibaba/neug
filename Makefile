SHELL := /bin/bash

ROOT_BUILD         := $(CURDIR)/build
BUILD_TYPE         ?= Release
BUILD_TEST         ?= OFF
NEUG_NATIVE_ARCH   ?= OFF
EXTRA_CMAKE_FLAGS  ?=

NPROC := $(shell { command -v nproc >/dev/null 2>&1 && nproc; } 2>/dev/null \
              || { command -v sysctl >/dev/null 2>&1 && sysctl -n hw.ncpu; } 2>/dev/null \
              || echo 4)
JOBS  ?= $(NPROC)

.PHONY: help check-tools check-nodejs-sdk cpp-build python-dev python-wheel python-clean node-dev node-pack node-clean clean dist-clean format-check full-check bump-version version-check

.DEFAULT_GOAL := help

check-tools:
	@command -v cmake >/dev/null 2>&1 || { echo >&2 "CMake is required but not found."; exit 1; }

cpp-build: check-tools  ## Build C++ core only (no Python bindings)
	cmake -S . -B $(ROOT_BUILD) -DCMAKE_BUILD_TYPE=$(BUILD_TYPE) -DBUILD_PYTHON=OFF -DBUILD_TEST=$(BUILD_TEST) -DNEUG_NATIVE_ARCH=$(NEUG_NATIVE_ARCH) $(EXTRA_CMAKE_FLAGS)
	cmake --build $(ROOT_BUILD) -j$(JOBS)

python-dev: check-tools  ## Install Python dev environment (bootstraps root build)
	@cd tools/python_bind && \
	$(MAKE) requirements && \
	$(MAKE) dev-full

python-wheel: check-tools  ## Build the neug python wheel package
	@cd tools/python_bind && $(MAKE) wheel

python-clean:  ## Clean Python build artifacts (does NOT touch <repo>/build)
	@cd tools/python_bind && $(MAKE) clean

NEUG_NODEJS_SOURCE_DIR ?= $(CURDIR)/tools/nodejs_bind

check-nodejs-sdk:
	@test -f "$(NEUG_NODEJS_SOURCE_DIR)/Makefile" || { \
	    printf '%s\n' \
	        "Node.js SDK checkout not found at $(NEUG_NODEJS_SOURCE_DIR)." \
	        'From the NeuG root, clone and check out the pinned SDK.' \
	        '  git clone https://github.com/neug-ai/neug-nodejs.git ../neug-nodejs' \
	        '  git -C ../neug-nodejs checkout --detach "$$(cat .github/nodejs-sdk-revision)"' \
	        'Then run one of the following commands.' \
	        '  make node-dev NEUG_NODEJS_SOURCE_DIR=../neug-nodejs' \
	        '  make node-pack NEUG_NODEJS_SOURCE_DIR=../neug-nodejs' >&2; \
	    exit 1; \
	}

node-dev: check-nodejs-sdk check-tools  ## Build Node.js binding (set NEUG_NODEJS_SOURCE_DIR)
	@$(MAKE) -C "$(NEUG_NODEJS_SOURCE_DIR)" dev NEUG_CORE_DIR="$(CURDIR)"

node-pack: check-nodejs-sdk check-tools  ## Create per-platform npm tarball (set NEUG_NODEJS_SOURCE_DIR)
	@$(MAKE) -C "$(NEUG_NODEJS_SOURCE_DIR)" pack NEUG_CORE_DIR="$(CURDIR)"

node-clean:  ## Clean Node.js build artifacts (does NOT touch <repo>/build)
	@if [ -f "$(NEUG_NODEJS_SOURCE_DIR)/Makefile" ]; then $(MAKE) -C "$(NEUG_NODEJS_SOURCE_DIR)" clean; fi

clean: python-clean node-clean  ## Clean Python + Node.js build artifacts (does NOT touch <repo>/build)

dist-clean: python-clean node-clean  ## Clean Python + Node.js artifacts AND the root build dir
	rm -rf $(ROOT_BUILD)

format-check:  ## Run format checks only (C++ and Python)
	@bash scripts/pre_commit_check.sh --format-only

full-check:  ## Run full checks (format + build + tests)
	@bash scripts/pre_commit_check.sh --full

bump-version:  ## Bump project version everywhere (usage: make bump-version VER=X.Y.Z)
	@test -n "$(VER)" || { echo >&2 "usage: make bump-version VER=X.Y.Z"; exit 1; }
	@python3 scripts/bump_version.py $(VER)

version-check:  ## Verify version strings are consistent across managed files
	@python3 scripts/bump_version.py --check

help:  ## Display this help information
	@echo -e "\033[1mAvailable commands:\033[0m"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' | \
		sort
