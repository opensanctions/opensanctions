#!/usr/bin/env bash
# Roll one environment of kontrol out to an image digest: migrate the database,
# then move the sync job and the service, then label the image as live. Run by
# build-kontrol.yml as that environment's deploy account.
#
# A failed migration stops before the service moves, so the old revision keeps
# serving on the schema it knows.
set -euo pipefail

if [[ $# -ne 2 || ! "$1" =~ ^(test|prod)$ || ! "$2" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "usage: $0 <test|prod> <sha256:digest>" >&2
  exit 2
fi
env="$1"
digest="$2"

export CLOUDSDK_CORE_PROJECT="opensanctions-ops"
export CLOUDSDK_RUN_REGION="europe-west3"
repository="europe-west3-docker.pkg.dev/opensanctions-ops/kontrol/kontrol"
image="${repository}@${digest}"

gcloud run jobs update "kontrol-${env}-migrate" --image="${image}" --execute-now --wait
gcloud run jobs update "kontrol-${env}-sync" --image="${image}"
gcloud run services update "kontrol-${env}" --image="${image}"
gcloud artifacts docker tags add "${image}" "${repository}:${env}"
