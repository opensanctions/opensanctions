
## Source-data format

The XML format we parse is defined by FNS (Russian Federal Tax Service).
See [`docs/README.md`](docs/README.md) for the vendored XSDs, FNS order
references, and pointers to upcoming format versions.

## How to run

The job has its own uv project in this folder, separate from zavod's environment. It
needs [uv](https://docs.astral.sh/uv/) and a JVM that Spark supports. On macOS:

	brew install uv openjdk@21 icu4c

Create the environment once. As for zavod (see [Dependencies on
macOS](https://zavod.opensanctions.org/install/#dependencies-on-macos)), pyicu must be
built from source against the system ICU library:

	cd contrib/egrul/
	PATH="$(brew --prefix icu4c)/bin:$PATH" uv sync --no-binary-package pyicu

If another virtualenv is active, uv warns that `VIRTUAL_ENV` doesn't match the project
environment and ignores it. That's expected.

New source archives arrive in `gs://egrul.opensanctions.org` on their own: a systemd
timer on the workspace VM (whose IP is allow-listed at the source) runs
`operations/workspace/sync-egrul.sh` daily at 03:00, which mirrors any new zips from
the source into the bucket. The job lists the bucket, so it needs Google Cloud
credentials (`gcloud auth application-default login`).

Run, from the repository root:

	# Use a persistent local cache of the source bucket
	mkdir -p ~/egrul.opensanctions.org-cache
	export LOCAL_BUCKET_CACHE_DIR="$HOME/egrul.opensanctions.org-cache"

	# Run the job! See the script for what the Spark tuning flags are for.
	contrib/egrul/run.sh

Arguments to `run.sh` go to `spark-submit` and override its defaults. For example, to
leave two cores free for other work on a Mac, with a 15 GB heap:

	contrib/egrul/run.sh --master "local[$(( $(sysctl -n hw.ncpu) - 2 ))]" -c spark.driver.memory=15g

The Hive tables go to `spark-warehouse/` and their metadata to `metastore_db/`, both in
the repository root.


## How current state is assembled

A yearly FULL archive lists every company; a daily archive lists only the companies that
changed that day. So a company's absence from an archive says nothing, but an ownership or
directorship absent from a record that *is* in that archive has ended — the registry
described the company and didn't mention it.

That makes end dates a per-company question, so the job doesn't fold archives into each
other. Instead it:

1. parses the archives into `archive_records`, partitioned by archive date,
2. reduces all of them to skinny appearance tables — which companies, ownerships and
   directorships each archive listed (`company_appearances`, `relationship_appearances`,
   `directorship_successor_starts`). These are bucketed by company id, which is what lets
   every later stage join, window and group without shuffling,
3. groups those by company to find each relationship's *tenures*: runs of consecutive
   appearances of its company that list it (`relationship_tenures`). The company's next
   appearance after a tenure is the archive that ended it, and the day before that is the
   end date,
4. joins the tenures back onto the records to pick up each relationship as the last
   archive that listed it described it, and writes `current_<last archive date>`.

All of these are Hive tables, so intermediate state can be queried with SQL. Only step 1 is
cached between runs, one partition per archive date — an archive's contents never change,
so parsing can be interrupted and resumed, and adding a day appends a partition without
touching the rest. Drop a partition to have it parsed again. Everything derived from the
records is rebuilt every run, because one new archive can end a relationship belonging to
any company anywhere in history.


## Provenance

Every row in the output CSVs has an `origin` field naming the source files it was
built from, as `<archive zip name>/<XML file name within the zip>`, comma-separated
if there is more than one. Combined with `seen_date` that's enough to find the file
in the source bucket. Rows with several origins are the ones assembled from more
than one archive: an ownership or directorship that ended carries both the archive
that last listed it and the archive that stopped listing it.


To see the source XML behind a record, feed an `origin` back to the debug tool:

	uv run --project contrib/egrul python contrib/egrul/debug/extract_entity.py \
		"$LOCAL_BUCKET_CACHE_DIR/egrul/EGRUL_408/15.03.2026/EGRUL408_2026-03-15_1.zip" \
		2630027580


## Copy finished data to internal-data bucket

Until this runs as a cronjobs, here is how:

    gcloud storage cp -r --gzip-local-all ~/egrul.opensanctions.org-cache/ru_egrul/processed/current_2025_01_14 gs://internal-data.opensanctions.org/ru_egrul/processed_2025-01-14
