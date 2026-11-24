#
# Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
#

CARGO ?= cargo
MANIFEST := aistore/Cargo.toml

.DEFAULT_GOAL := check
.PHONY: check fmt fmt-check lint test

check: fmt-check lint test

fmt:
	$(CARGO) fmt --manifest-path $(MANIFEST)

fmt-check:
	$(CARGO) fmt --manifest-path $(MANIFEST) -- --check

lint:
	$(CARGO) clippy --manifest-path $(MANIFEST) --all-targets -- -D warnings

test:
	$(CARGO) test --manifest-path $(MANIFEST)
