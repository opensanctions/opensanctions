#!/usr/bin/env bash
# Run the EGRUL Spark job against the local warehouse.
#
# Arguments are passed to spark-submit after the defaults below, and the last value of an
# option wins, so they override them:
#
#   contrib/egrul/run.sh --master 'local[4]' -c spark.driver.memory=8g
set -euo pipefail

# The dataset .yml lookup and the Spark warehouse are relative to the repo root.
cd "$(dirname "$0")/../.."
# Spark needs a JVM it supports; the default on macOS may be much newer.
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 21)}

exec uv run --project contrib/egrul spark-submit --master 'local[*]' \
	-c spark.driver.memory=15g \
	`# The per-archive tables are thousands of small Parquet files; pack more per task.` \
	-c spark.sql.files.openCostInBytes=32m \
	`# Only ~13% of the relationship rows shuffled into the final join survive it, so let` \
	`# Spark bloom-filter the wide side first. The defaults are too small to trigger on` \
	`# tables this size. Unverified - check for BloomFilterMightContain in the plan.` \
	-c spark.sql.optimizer.runtime.bloomFilter.creationSideThreshold=2g \
	-c spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold=1g \
	"$@" \
	contrib/egrul/generate.py
