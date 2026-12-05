#!/usr/bin/env bash
# The UPSTREAM batch job: invoices every non-cancelled order that has no invoice yet.
#   scripts/invoice-batch.sh <batch-id>          run the job; signal COMPLETED with expected_count
#   scripts/invoice-batch.sh <batch-id> --fail   simulate a failed run; signal FAILED, no invoices
#
# The job is the only party that KNOWS when it's finished, so it publishes that fact itself:
#   1. batch_runs row = RUNNING            (its own small transaction: "I started")
#   2. ONE transaction: insert invoices + set batch_runs COMPLETED and expected_count = rows inserted
# Because (2) is atomic, the completion signal can never exist without the data, or vice versa.
# Debezium streams both the invoices and the batch_runs change from the binlog.
set -euo pipefail
cd "$(dirname "$0")/.."
id=${1:-}; mode=${2:-}
# Validate before the id goes anywhere near SQL (letters, digits, . _ -; max 20 so invoice numbers fit).
[[ $id =~ ^[A-Za-z0-9._-]{1,20}$ ]] || { echo "usage: $0 <batch-id: 1-20 chars [A-Za-z0-9._-]> [--fail]" >&2; exit 2; }

if [ "$mode" = --fail ]; then
  work="START TRANSACTION;
INSERT INTO invoices (order_id, batch_id, invoice_number, amount, status)
  SELECT o.id, '$id', CONCAT('INV-$id-', o.id), o.total_amount, 'ISSUED'
  FROM orders o LEFT JOIN invoices i ON i.order_id = o.id
  WHERE i.id IS NULL AND o.status <> 'CANCELLED';
ROLLBACK;   -- something went wrong: none of the invoices are kept
UPDATE batch_runs SET status = 'FAILED', completed_at = CURRENT_TIMESTAMP(3) WHERE batch_id = '$id';"
else
  work="START TRANSACTION;
INSERT INTO invoices (order_id, batch_id, invoice_number, amount, status)
  SELECT o.id, '$id', CONCAT('INV-$id-', o.id), o.total_amount, 'ISSUED'
  FROM orders o LEFT JOIN invoices i ON i.order_id = o.id
  WHERE i.id IS NULL AND o.status <> 'CANCELLED';
SET @n = ROW_COUNT();
UPDATE batch_runs SET status = 'COMPLETED', expected_count = @n, completed_at = CURRENT_TIMESTAMP(3)
  WHERE batch_id = '$id';
COMMIT;"
fi

# A re-used batch id fails here on the primary key: a batch id names ONE run, forever.
scripts/db.sh -e "INSERT INTO batch_runs (batch_id, job_name, status) VALUES ('$id', 'invoice-batch', 'RUNNING');" \
  || { echo "batch '$id' already exists: use a new batch id for a new run" >&2; exit 1; }
echo "batch '$id': RUNNING ... (working)"
sleep 2
scripts/db.sh -e "$work
SELECT batch_id, status, expected_count, completed_at FROM batch_runs WHERE batch_id = '$id';"
