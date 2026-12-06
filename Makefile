# ShopStream lab. Every target runs from the project root.

.PHONY: help env check up ready ps logs down clean topics clickstream-topic app-build connector connector-status db-insert db-update db-delete cdc-topics notifications-topic sink-show sink-reset batch-topic invoice-batch handoff lint test mutation e2e lab-reset dlq-topic dlq-list capstone kafka-users kafka-acls avro-connector schemas cluster-up cluster-status cluster-down cluster-clean cluster-test outbox-connector monitoring-up monitoring-down

help:            ## List targets
	@grep -E '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'

env:             ## Create .env from .env.example (won't overwrite)
	@[ -f .env ] && echo ".env already exists" || (cp .env.example .env && echo "created .env")

check:           ## M1: verify Docker, Compose and the Dockerised JDK/Maven
	@bash scripts/check-tools.sh

# --- M2: stack lifecycle ----------------------------------------------------
up:              ## Start the stack and wait until every healthcheck passes
	docker compose up -d --wait --wait-timeout 300
	@bash scripts/wait-ready.sh

ready:           ## Re-run the readiness checks against a running stack
	@bash scripts/wait-ready.sh

ps:              ## Show containers with health status
	docker compose ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'

logs:            ## Tail logs (all services, or: make logs s=connect)
	docker compose logs -f --tail=100 $(s)

down:            ## Stop and remove containers, KEEP volumes (topics, offsets, DB rows)
	docker compose --profile monitoring down

# --- M3: topics ---------------------------------------------------------------
topics:          ## List topics with partition counts
	@scripts/kafka.sh topics --describe 2>/dev/null | grep -E '^Topic:' | awk '{print $$2, "partitions="$$6, "rf="$$8}' | sort | column -t

clickstream-topic: ## Create shop.app.clickstream (3 partitions, 7-day retention) if missing
	scripts/kafka.sh topics --create --if-not-exists --topic shop.app.clickstream \
	  --partitions 3 --replication-factor 1 --config retention.ms=604800000

# --- M4: Java app (built and run in Docker) -----------------------------------
app-build:       ## Compile, test and package app/target/shopstream-app.jar (in Docker)
	scripts/app.sh build

# --- M5: Debezium CDC --------------------------------------------------------
connector:       ## Register (or update) the Debezium MySQL connector and wait for RUNNING
	@scripts/connector.sh register

connector-status: ## Connector/task state, plus the source offset (binlog position + GTIDs)
	@scripts/connector.sh status
	@scripts/connector.sh offsets

db-insert:       ## Source change: new customer + order 1005 (op=c)
	@scripts/db.sh sql/changes/01-insert.sql

db-update:       ## Source change: order 1005 PLACED->PAID->SHIPPED, product price (op=u)
	@scripts/db.sh sql/changes/02-update.sql

db-delete:       ## Source change: delete an order item and customer 5 (op=d + tombstone)
	@scripts/db.sh sql/changes/03-delete.sql

cdc-topics:      ## CDC topics with per-partition end offsets
	@scripts/kafka.sh get-offsets --topic-partitions 'shop\.cdc\..*' 2>/dev/null | sort

# --- M6: CDC consumers -----------------------------------------------------------
notifications-topic: ## Create shop.app.notifications (3 partitions) if missing
	scripts/kafka.sh topics --create --if-not-exists --topic shop.app.notifications \
	  --partitions 3 --replication-factor 1 --config retention.ms=604800000

sink-show:       ## Show the downstream read model and sent notifications
	@DB=sink scripts/db.sh -e "SELECT * FROM customer_order_summary ORDER BY customer_id; \
	  SELECT order_id, customer_id, status, total_amount, deleted FROM order_state ORDER BY order_id; \
	  SELECT customer_id, email, phone, deleted FROM customer_contacts ORDER BY customer_id; \
	  SELECT notification_id, channel, recipient, template FROM notifications_sent ORDER BY sent_at; \
	  SELECT consumer_group, COUNT(*) AS processed_events FROM processed_events GROUP BY consumer_group;"

sink-reset:      ## Empty the downstream sink tables (the read model can always be rebuilt from CDC)
	@DB=sink scripts/db.sh -e "TRUNCATE processed_events; TRUNCATE order_state; TRUNCATE customer_order_summary; \
	  TRUNCATE customer_contacts; TRUNCATE notifications_sent; TRUNCATE report_runs; \
	  CREATE TABLE IF NOT EXISTS invoice_ledger (invoice_id BIGINT PRIMARY KEY); TRUNCATE invoice_ledger;" \
	  && echo "sink tables emptied"

# --- M7: completion signal + handoff ------------------------------------------
batch-topic:     ## Create shop.app.batch-completed (compacted, key = batch id) if missing
	scripts/kafka.sh topics --create --if-not-exists --topic shop.app.batch-completed \
	  --partitions 1 --replication-factor 1 --config cleanup.policy=compact

invoice-batch:   ## Run the upstream invoice job: make invoice-batch BATCH=nightly-001
	@scripts/invoice-batch.sh $(BATCH)

handoff:         ## Full chain: job -> wait for verified completion -> one-shot report (BATCH=...)
	scripts/invoice-batch.sh $(BATCH)
	scripts/app.sh wait-batch --batch-id $(BATCH)
	scripts/app.sh report --batch-id $(BATCH)

# --- M9: failure handling --------------------------------------------------------
dlq-topic:       ## Create shop.dlq (3 partitions, 14-day retention) if missing
	scripts/kafka.sh topics --create --if-not-exists --topic shop.dlq \
	  --partitions 3 --replication-factor 1 --config retention.ms=1209600000

dlq-list:        ## List dead letters (source record + reason); make dlq-list G=projector to filter
	@scripts/app.sh dlq-list $(if $(G),--group $(G),)

# --- M10: capstone -------------------------------------------------------------
capstone:        ## Follow one order (insert/update/delete) through every hop and print the evidence
	scripts/capstone-demo.sh

# --- M11: security (SASL/SCRAM + ACLs on the SECURE listener kafka:29094) -------
kafka-users:     ## Create the lab's SCRAM users (admin, projector, notifier, reader); DEMO passwords
	scripts/kafka-security.sh users

kafka-acls:      ## List all ACLs
	scripts/kafka-security.sh acls

# --- M12: schema registry (Apicurio) + Avro CDC -----------------------------------
avro-connector:  ## Register the Avro/schema-registry Debezium connector (topics shop.avro.*)
	@CONNECTOR=avro scripts/connector.sh register

schemas:         ## List registered schemas (artifacts) and their latest versions
	@scripts/registry.sh list

# --- M15: lag monitoring (compose profile "monitoring") --------------------------------
monitoring-up:   ## Start the lag exporter (:9308) and Prometheus (:9090) with alert rules; needs make app-build
	docker compose --profile monitoring up -d --wait lag-exporter prometheus

monitoring-down: ## Stop the lag exporter and Prometheus
	docker compose --profile monitoring stop lag-exporter prometheus

# --- M14: transactional outbox ---------------------------------------------------------
outbox-connector: ## Create shop.outbox_events if missing and register the outbox event-router connector
	@scripts/outbox-setup.sh
	@CONNECTOR=outbox scripts/connector.sh register

# --- M13: 3-node cluster (separate compose project "shopstream-cluster") ----------
cluster-up:      ## Start the 3-node KRaft cluster (RF 3, min.insync.replicas 2)
	scripts/cluster.sh up

cluster-status:  ## Controller quorum + node states
	@scripts/cluster.sh status

cluster-down:    ## Stop the cluster, keep its data
	scripts/cluster.sh down

cluster-clean:   ## Stop the cluster and DELETE its volumes (the main lab is not touched)
	scripts/cluster.sh clean

cluster-test:    ## Cluster integration test: failover, min.insync.replicas, controller quorum (wipes the cluster)
	scripts/cluster-test.sh

# --- Quality: the same checks CI runs (.github/workflows/ci.yml) -------------
MVN = docker run --rm -v "$(CURDIR)/app":/src -v shopstream-m2:/root/.m2 -w /src $${MAVEN_IMAGE:-maven:3.9.16-eclipse-temurin-21} mvn -B -q

lint:            ## Checkstyle (Java) + ShellCheck (scripts) + compose and connector JSON validation
	$(MVN) checkstyle:check
	docker run --rm -v "$(CURDIR)":/mnt -w /mnt koalaman/shellcheck:v0.11.0 -x scripts/*.sh docker/mysql/init/*.sh
	docker compose config -q
	jq empty connect/shop-mysql-connector.json
	@echo "lint OK"

test:            ## Unit tests
	$(MVN) test

mutation:        ## PIT mutation testing (fails below the threshold in app/pom.xml); report in app/target/pit-reports
	$(MVN) test-compile org.pitest:pitest-maven:mutationCoverage

e2e:             ## End-to-end integration test against the running stack (resets lab state)
	scripts/e2e-test.sh

lab-reset:       ## Back to seed state without wiping volumes (connector, topics, groups, sink, shop rows)
	scripts/lab-reset.sh

clean:           ## Stop and DELETE volumes: all Kafka data and MySQL data are wiped
	@read -p "This deletes ALL Kafka topics/offsets and MySQL data. Type 'wipe' to continue: " a; \
	  [ "$$a" = wipe ] && docker compose --profile monitoring down -v --remove-orphans || echo "aborted"
