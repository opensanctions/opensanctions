---
description: Deployment of kontrol — one image in Artifact Registry, test and prod on Cloud Run in operations/tf/intranet, deploys from the build workflow keyed on GitHub environments, schema migrations on rollout, the move from gosplan and zavod UI and what is deleted after it, the sync job, and keeping vulnerability exposure down
date: 2026-12-23
tags: [kontrol, deployment, terraform, cloud-run, github-environments, workload-identity, migrations, sync, security]
---

# Deployment

How kontrol is built, deployed and kept patched. Why kontrol has two databases
is in `kontrol/DESIGN.md`.

## Shape

- One image, `europe-west3-docker.pkg.dev/opensanctions-ops/kontrol/kontrol`, for
  both environments. Nothing environment-specific is baked in at build time.
- The source is public; the image is not. kontrol is useless without IAP,
  zavod's database and our keys, and Cloud Run would pull a ghcr image through
  the `opensanctions-ghcr` mirror anyway, whose caching is why zavod UI deploys
  by digest through a second repository.
- Per environment (`test`, `prod`): one Cloud Run service, the jobs `migrate`
  and `sync`, one database, one runtime service account.
- Everything is deployed by digest. The tags `test` and `prod` are moved after a
  rollout and only label what is live.

## In `operations/tf/intranet`

New files prefixed `kontrol_`, one concern each (`common`, `db`, `secrets`,
`service`, `jobs`, `network`, `registry`), with `zavod_ui.tf`'s `for_each` over
environments and `gosplan.tf`'s contents:

- `kontrol_envs`: test at kontrol.test.opensanctions.org, prod at
  kontrol.opensanctions.org, each with its zavod database (`var.etl_test_db_name`,
  `var.etl_prod_db_name`).
- A database and user per environment on the shared `production` instance, named
  `kontrol_test` and `kontrol_prod`, password from `random_password` as gosplan's.
- Secrets per environment, readable only by that environment's runtime account:
  `KONTROL_DATABASE_URL`, `HUBSPOT_API_KEY`, `HUBSPOT_PORTAL_ID`, an optional
  `GITHUB_TOKEN`; with reviews, `ZAVOD_DATABASE_URI` (password from the
  `etl_<env>` 1Password item, as `zavod_ui.tf` reads it) and `OPENAI_API_KEY`.
  Values come from new 1Password items `kontrol_test` and `kontrol_prod`.
  `HUBSPOT_PORTAL_ID` is `26189152` in both environments, the portal gosplan
  hard-codes in `lib/constants.ts`; it is an identifier, not a secret, and
  without it a customer page shows no "Open in HubSpot" link.
- `KONTROL_IAP_AUDIENCE` from the UI backend's `generated_id`. The network
  endpoint group names the service by string, as gosplan's does, to avoid the
  cycle.
- Service: ingress only from the load balancer, direct VPC egress on the
  `intranet` subnet, port 3000.
- `ignore_changes` on the image of the service and of the jobs: the workflow
  sets both. Terraform creates them on Google's placeholder images, so the
  first apply does not need an image in the registry.
- Two backends per environment: `-ui` with IAP for `var.intranet_iap_members`,
  `-api` without.
- `network.tf`: a host rule and path matcher per environment (`/api/` to the api
  backend, everything else to the ui backend, the HSTS header as gosplan's),
  certificates added to the proxy, DNS records.
- `google_service_account.intranet_scheduler` is declared in `gosplan.tf`. It
  moves to a shared file before kontrol uses it, so that removing gosplan does
  not take it along.
- Registry: `google_artifact_registry_repository.kontrol`, with the cleanup
  policies of `tf/everypolitician/registry.tf`: keep what is tagged `test` or
  `prod` and the ten most recent, delete untagged after 7 days and anything
  after 30.

A new `kontrol_github.tf`, after `tf/everypolitician/github.tf`:

- A workload identity pool and provider for the opensanctions repository,
  matched on `repository_id` (47451451), not on its name.
- The mapping adds `attribute.environment`. Condition: the environment is
  `kontrol-test`, or it is `kontrol-prod`, the ref is `refs/heads/main` and the
  job's workflow is `build-kontrol.yml` on `main`. The ref and workflow checks
  repeat GitHub's branch rule, so a changed repository setting alone cannot
  open prod, and no other workflow on `main` can declare the environment and
  get the account.
- Two deploy accounts, each bound to one environment's principal set, each with
  `run.developer` on its own service and jobs, `serviceAccountUser` on its own
  runtime account, and writer on the kontrol registry.

In the repository's settings on GitHub, which Terraform does not manage:

- environment `kontrol-prod`, deployment branches `main` only;
- environment `kontrol-test`, any branch;
- in each environment, the variables `GCP_WIF_PROVIDER` and `GCP_DEPLOY_SA`,
  from the Terraform outputs. A job reads only its own environment's, so it
  cannot name the other account. No secrets.

## Who can deploy what

| Caller | Test | Prod |
| --- | --- | --- |
| push to `main`, daily schedule | yes | yes, the digest test just took |
| dispatch from a branch, by a person or by the weekly dependency refresh | yes | no |
| pull request, from a branch or a fork | no | no |

- Deploying is running any image as the environment's runtime account, so it is
  worth that environment's secrets. Test is open to everyone with write access;
  prod to whoever can change `main`.
- A pull request run declares no environment and so gets no identity.
  `pull_request_target` is never used.

## Workflow

`build-kontrol.yml`:

- Triggers: push to `main`, pull request, `workflow_dispatch`, a daily
  `schedule`.
- `check`: as now, without `id-token`.
- `image`: on a pull request, build without pushing, in no environment.
- `deploy-test`, in `kontrol-test`: on `main`, the schedule or a dispatch.
  Authenticate, build, push, roll out.
- `deploy-prod`, in `kontrol-prod`, after `deploy-test`, on `main` only: roll
  out the digest `deploy-test` built. Nothing is rebuilt.
- Both roll out with `kontrol/scripts/rollout.sh <env> <digest>`.
- One concurrency group per environment, never cancelled: a run may be inside a
  migration.
- `id-token: write` on the two deploy jobs only, and the actions in them pinned
  by commit.

## Schema migrations on rollout

A rollout, per environment, in this order:

1. point the migrate job at the new digest;
2. execute it and wait;
3. point the sync job at the digest;
4. deploy the service;
5. move the environment's tag.

- A failed migration stops the run before the service rolls, and a failure on
  test stops it before prod.
- No migration reaches prod that did not run on test in the same workflow run.
- A migration must leave the previous version working: the old revision serves
  until the new one is up.
- Test has one database, and Kysely refuses to migrate when an executed
  migration is missing from the code. After a branch with a new migration was on
  test, `main` cannot deploy there until it holds that migration.
- The remedy is to reset test: drop, migrate from empty, sync. Test holds no
  plan data of its own, so nothing is lost. A manual job, `kontrol-test-reset`,
  does it.

## Moving over from gosplan and zavod UI

- `scripts/clone.ts` copies over two Postgres connections, without `pg_dump`,
  so it runs in the same image as a Cloud Run job inside the VPC:
  `kontrol-prod-clone`. That job reads gosplan's `DATABASE_URL` secret, granted
  to kontrol's prod runtime account for as long as the job exists.
- First rollout of prod: clone, migrate, service. Of test: migrate from empty,
  sync. Test never gets a copy of prod's plan data.
- Until the switch, gosplan's sync keeps running on its own database and
  kontrol's on its clone. People use kontrol for real reviews and positions,
  which are the same data as zavod UI's, and read planning only: plan data in
  kontrol is replaced at the switch.
- The first admin is granted by `node scripts/account.ts grant …`, run once as a
  job execution.
- The switch:
  1. stop gosplan's service and its scheduler;
  2. execute the clone job with `--replace`;
  3. check: sign in, save a review, edit a position, record a signal, call
     `/api/me` with a secret, run the sync;
  4. replace the path matchers of plan.opensanctions.org and
     review.opensanctions.org with redirects to kontrol;
  5. re-point the agents.
- Going back: start gosplan, restore its path matcher. Its database was only
  read.

## Thrown away after the migration

Two weeks after the switch, if nobody went back.

Deleted:

- in `opensanctions`: `ui/`, `build-ui.yml`, `ui-deps-refresh.yml`, the `/ui`
  dependabot entries, the `ghcr.io/opensanctions/zavod-ui` package;
- in `operations`: `gosplan/`, `build-gosplan.yml`, `deploy-zavod-ui.yml`,
  `tf/intranet/gosplan.tf` and `zavod_ui.tf` with their services, jobs,
  scheduler, runtime accounts, secrets and backends;
- gosplan's database and user, after a dump to the backup bucket;
- the 1Password items `gosplan_prod`, `zavod_ui_test` and `zavod_ui_prod`, once
  their values are in kontrol's;
- in kontrol: the `kontrol-prod-clone` job and its grant on gosplan's secret,
  `scripts/clone.ts`, `lib/clone.ts` and its test, the README's "Starting from
  gosplan".

Kept:

- certificates and DNS for plan.opensanctions.org and review.opensanctions.org,
  which now serve redirects;
- the url map's default redirect, pointed at kontrol in place of gosplan;
- `intranet_scheduler`, the intranet subnet and its firewall rules;
- migrations `0001` to `0012`: they are the start of kontrol's chain;
- the `opensanctions-ghcr` mirror and the operations deploy App: zavod's
  `build.yml` and `tf/etl` still use them.

## Sync job

- `kontrol-<env>-sync` runs `node scripts/sync.ts` hourly from Cloud Scheduler,
  at another minute than gosplan's `23`, and writes as the job account `sync`.
- It reads the catalogs, the crawler-planning issues and the territory list over
  the public internet, and writes only kontrol's database.
- A run that overlaps another exits cleanly: the sync holds an advisory lock and
  the second run reports the first. There are no retries; the next hour is the
  retry.
- Until the switch, gosplan's sync and kontrol's run side by side, each on its
  own database.
- The same operation is `POST /api/plan/sync`, for a `plan-editor`.

## Keeping exposure down

In the image and app already: `node:26-slim`, no npm or corepack at runtime, a
non-root user, dev dependencies pruned, `X-Frame-Options: DENY`, a dependabot
entry for `/kontrol`.

Added with the deployment:

- **Daily rebuild and rollout** of both environments. `BUILD_DATE` busts the
  `apt-get upgrade` layer and `pull: true` refreshes the base image; migrate has
  nothing to do.
- **Registry cleanup**, so old images stop reporting the vulnerabilities of the
  day they were built. Artifact Registry scanning is already on for the project
  (`tf/cloud/services.tf`).
- **A weekly rolling dependency PR** for `kontrol/`, from
  `kontrol-deps-refresh.yml`, after `ui-deps-refresh.yml`: it reaches the
  transitive fixes Dependabot cannot. It dispatches `build-kontrol.yml` on its
  branch, so the PR arrives checked and running on test. It takes only versions
  published at least 3 days ago, since they run on test unreviewed; Dependabot
  waits as long, so it does not ask for a version the refresh then refuses.
- **Pinned actions** in the deploy jobs, kept moving by the `github-actions`
  dependabot entry.
- **No stored Google credential**: each run exchanges its identity for a
  ten-minute token.
- **One environment per account**, deploy and runtime alike, so nothing test
  holds opens prod.
- **Network**: ingress only through the load balancer, UI behind IAP; egress
  from the subnet into the VPC limited to Postgres.

## Open

- Alerting on a failed sync or migrate execution. Neither tool has it today;
  everypolitician reports a Betterstack heartbeat.
- Whether kontrol gets its own Postgres role on zavod's database, limited to
  rows of `review`, `review_entity` and `position`, in place of the ETL user
  zavod UI borrows.
- Whether test gets a HubSpot key at all.
- `/api/` has neither IAP nor a rate limit; whether it gets a Cloud Armor policy
  (`tf/everypolitician/security_policy.tf`).
- A health endpoint for startup and liveness probes: kontrol has none, zavod UI
  has `/readyz/`.
- Whether test being deployable by everyone with write access is acceptable once
  it reads the test ETL database and holds an OpenAI key.
- Whether the final dump of gosplan's database is kept indefinitely or expires.

## Verification

- A run on another branch than `main` that declares `kontrol-prod` is refused by
  GitHub, and by Google when the branch rule is taken away.
- A pull request run requests no token.
- A dispatch from a branch deploys test and not prod; a push to `main` leaves
  both on one digest.
- A migration made to fail on test leaves prod's service and database as they
  were.
- Two sync executions started together: one works, the other reports it.
- After a daily run without commits, both services run an image built that day.
