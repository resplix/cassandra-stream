.PHONY: test e2e

test:
	cargo test --locked

e2e:
	cargo build --locked
	bash test/test-snapshot-restore.sh
