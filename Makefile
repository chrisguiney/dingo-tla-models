.DEFAULT_GOAL := help
SHELL := bash

# Every model is a .cfg file under specs/. A config whose name ends in Bug.cfg
# is expected to FAIL (a mutation, a known bug, or a reachability probe).
CONFIGS := $(filter-out %Bug.cfg,$(wildcard specs/*/*.cfg))

.PHONY: help install hello hello-bug txsubmission-client chainsync-jumping metadata-migration-lock badgerutxo-chunked-apply badgerutxo-split-point indexer-fact-copy-order sqlite-wal-reset bark-blocked-send-wait connmanager-lifecycle chainsync-server-intersect chainsync-server-tip chainsync-reintersect-watchdog blockfetch-client node-lifecycle mempool-relay dmq-local-feeder dmq-pool-relay chainselection chainselection-catchup event-bus peergov ledgerstate-write models check clean

help: ## Show this list
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-20s %s\n", $$1, $$2}'

install: ## Download Java + TLA+ tools into .tools/ (no sudo)
	@scripts/install-tla.sh

hello: ## Check the hello-world model (proves the install works)
	cd specs/hello && ../../bin/tlc -config Hello.cfg Hello.tla

hello-bug: ## Watch TLC catch a bug and print the steps that cause it
	cd specs/hello && ../../bin/tlc -config HelloBug.cfg Hello.tla || true

txsubmission-client: ## Check Dingo's tx-submission client under a local stop
	@scripts/run-model.sh specs/txsubmission-client

chainsync-jumping: ## Check when Dingo replaces a silent chain-sync jumping dynamo
	@scripts/run-model.sh specs/chainsync-jumping

metadata-migration-lock: ## Check opening the metadata migration lock in a shared directory
	@scripts/run-model.sh specs/metadata-migration-lock

badgerutxo-chunked-apply: ## Check a chunked ledger batch in the live UTxO store under crash and replay
	@scripts/run-model.sh specs/badgerutxo-chunked-apply

badgerutxo-split-point: ## Check one block too big for a Badger transaction, applied and rolled back in parts
	@scripts/run-model.sh specs/badgerutxo-split-point

indexer-fact-copy-order: ## Check the IndexerDB fact copy of a segment that registers and credits an account
	@scripts/run-model.sh specs/indexer-fact-copy-order

sqlite-wal-reset: ## Check the SQLite WAL reset under a saturated writer and a long write-connection holder
	@scripts/run-model.sh specs/sqlite-wal-reset

bark-blocked-send-wait: ## Check a fixed wait on the Event Service stream shutdown under scheduler starvation
	@scripts/run-model.sh specs/bark-blocked-send-wait

connmanager-lifecycle: ## Check the connection manager's removal and client state left by a running callback
	@scripts/run-model.sh specs/connmanager-lifecycle

chainsync-server-intersect: ## Check where the chain-sync server serves from after a new intersection
	@scripts/run-model.sh specs/chainsync-server-intersect

chainsync-server-tip: ## Check the tip the chain-sync server reports while its ledger lags its chain
	@scripts/run-model.sh specs/chainsync-server-tip

chainsync-reintersect-watchdog: ## Check what the chain-sync re-intersect watchdog bounds while the client drains
	@scripts/run-model.sh specs/chainsync-reintersect-watchdog

blockfetch-client: ## Check which request's events the block-fetch client accepts into a batch
	@scripts/run-model.sh specs/blockfetch-client

node-lifecycle: ## Check node startup rollback and shutdown when Stop races Run
	@scripts/run-model.sh specs/node-lifecycle

mempool-relay: ## Check the mempool relay cursor, its wait, and the mempool lock order
	@scripts/run-model.sh specs/mempool-relay

dmq-local-feeder: ## Check the DMQ notification feeder's cursor name across reused descriptors
	@scripts/run-model.sh specs/dmq-local-feeder

dmq-pool-relay: ## Check DMQ pool admission, expiry, the peer cursor and the counter record order
	@scripts/run-model.sh specs/dmq-pool-relay

chainselection: ## Check which peer Dingo's chain selector follows as peers deliver, close and are removed
	@scripts/run-model.sh specs/chainselection

chainselection-catchup: ## Check whether the plausibility bound refuses an honest header while catching up
	@scripts/run-model.sh specs/chainselection-catchup

event-bus: ## Check Dingo's event bus delivery order, unsubscribe, stop and backpressure
	@scripts/run-model.sh specs/event-bus

peergov: ## Check the peer governor's dial workers, attach, close events, lock and established target
	@scripts/run-model.sh specs/peergov

ledgerstate-write: ## Check the ledger write path today and as the LedgerState refactor's single writer
	@scripts/run-model.sh specs/ledgerstate-write

models: ## Check every config of every model, Bug ones expected to fail
	@set -e; for d in specs/*/; do scripts/run-model.sh "$${d%/}"; done

check: ## Check every model that is expected to pass
	@set -e; for cfg in $(CONFIGS); do \
	  dir=$$(dirname $$cfg); name=$$(basename $$cfg .cfg); \
	  tla=$$(sed -n 's/^\\\* *SPEC: *//p' $$cfg); tla=$${tla:-$$name.tla}; \
	  echo "==> $$cfg"; \
	  (cd $$dir && ../../bin/tlc -config $$name.cfg $$tla); \
	done

clean: ## Delete TLC scratch output (keeps the installed tools)
	find specs -type d -name states -prune -exec rm -rf {} +
	find specs -name '*_TTrace_*' -delete
