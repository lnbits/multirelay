.PHONY: check test-unit build package test-integration test-compose test-compose-package
CARGO ?= cargo
PYTHON ?= python3
LNBITS_CORE_PATH ?= ../../..
check:
	$(CARGO) fmt -- --check
	node --check static/app.js
	$(MAKE) test-unit
test-unit:
	$(CARGO) test --locked --lib
build:
	$(CARGO) build --locked --release --target wasm32-wasip2
	cp target/wasm32-wasip2/release/multirelay.wasm wasm/multirelay.wasm
package: build
	$(PYTHON) dev/package.py
test-integration: package
	PYTHONPATH="$(abspath $(LNBITS_CORE_PATH))" $(PYTHON) -m pytest -q -o addopts= --confcutdir=tests tests/test_integration.py
test-compose: package
	$(MAKE) test-compose-package
test-compose-package:
	PYTHONPATH="$(abspath $(LNBITS_CORE_PATH))" $(PYTHON) -m pytest -q -o addopts= --confcutdir=tests tests/test_strfry.py
