.PHONY: dev test
dev:
	cargo build --locked
test:
	cargo test --locked --release
