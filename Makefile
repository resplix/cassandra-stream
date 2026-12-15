.PHONY: test e2e test-fault

test:
	cargo test --locked

e2e:
	cargo build --locked
	bash test/test-snapshot-restore.sh

test-fault:
	cargo build --locked --example cassandra_fault_proxy --bin cassandra-stream
	python3 test/test-fault-resume.py
