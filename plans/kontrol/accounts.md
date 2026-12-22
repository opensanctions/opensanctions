---
description: Accounts in kontrol — user and job accounts after cadre's model, roles per area and the permissions they grant, IAP and bearer credentials, and how gosplan's users become accounts
date: 2026-12-22
tags: [kontrol, accounts, roles, authz, auth, iap, security]
---

# Accounts

Who may use kontrol and what they may do. Every call is made by an account, and
every operation checks the caller's permission on its resource.

The model is cadre's (`everypolitician/api`: `docs/security.md`,
`cadre/authz.py`, `cadre/model/account.py`). gosplan's simpler one (a `users`
table, one plaintext token each, no roles) is migrated into it.

## Two kinds of caller, one account

| | User | Job |
| --- | --- | --- |
| Made | on first IAP sign-in, by email; or ahead of it by an operator | by an admin or an operator |
| UI | yes, through IAP | no |
| API secret | optional, self-rotated on the account page | always, rotated by an admin |
| Ends | disabled by an admin; secret suspended when IAP sign-ins stop | disabled by an admin |

- A secret is `kontrol_…`, shown once, stored as its SHA-256 digest.
- A user's secret works only while they signed in through IAP within the last few
  days, so leaving the IAP group retires it without anyone acting. A job has no
  sign-in and is disabled by hand.
- Accounts are disabled, never deleted: they are the authors of source history,
  and their email or name is in zavod's `modified_by`.
- A job's name must not look like an email and must not equal zavod's
  `MODIFIED_BY_CRAWLER`, since it is written into `modified_by` beside them.

## The account

`account`, in kontrol's database:

- `id`, `kind` (`user` | `job`), `name`, `email` (unique, users only), `secret`
  (digest, unique, nullable), `roles` (text array, never empty), `disabled`,
  `signed_in_at` (users), `created_at`, `updated_at`.

## Permissions and roles

A permission is a whole resource and an action. Resources follow the areas of
`domain.md`: `plan`, `dataset`, `review`, `position`, and `account`. Actions:
`read`, `write`.

| Role | Grants | Typical holder |
| --- | --- | --- |
| `viewer` | read every resource except accounts | everyone IAP lets in |
| `review-editor` | write reviews | developers |
| `positions-editor` | write positions | developers, PEP researchers |
| `plan-editor` | write plan: sources, links, signals, aliases, territories, merges, run the sync | customer support, product, data management |
| `admin` | everything, including accounts | few |

- Roles exist only in code (`lib/core/authz.ts`), read from the account on every
  request, so a change takes effect at once. An account's permissions are the
  union of its roles'.
- Editor roles only write; everyone holds `viewer` beside them. Reading is one
  role, so a page that composes areas shows all of itself to everyone.
- `dataset` has no write role: only the sync writes it, as part of plan's sync.
- A job account holds exactly the editor roles its work needs.
- A new account is a `viewer`. The first account ever made becomes `admin`, so
  someone can grant the rest. No change may leave kontrol without an enabled
  admin.
- Any account reads every account's id and name, so authors show by name; the
  rest of an account is admin's. Every account reads itself at `/api/me`.
- Translation spends an OpenAI key and belongs to reading a review: it needs
  `review` `read`.

## From gosplan's users

One migration makes `account` from `users`:

- each user becomes a user account with `viewer` and `plan-editor`;
- each token is replaced by its digest, so tokens in use keep working;
- `signed_in_at` carries over, and with it the idle rule;
- `system@gosplan`, the author of the sync's writes, becomes a job account.

Every other role is granted by an admin in the UI, on `/accounts`, as in EP's
admin; there is no list of grants to prepare. People are pointed at kontrol once
they hold their roles; the old tools stay in use until then.

## Screens and tools

- `/account`, behind the avatar: who am I, my roles, rotate my secret.
- `/accounts`, for admins: list, create a job, change roles, disable, rotate.
  Built from EP's `AccountsTable`, `AccountActions`, `RoleFields`,
  `SecretDialog`, `MySecretButton`.
- `scripts/create-account.ts` for operators: make an account ahead of its first
  sign-in, with the roles it should start with.
- Local development acts as a named dev account when there is no IAP header.

## Open

- Audit of account changes (who granted what): cadre logs them as events; here
  nothing does yet. A small `account_event` table, or defer.
- How many idle days suspend a user's secret (gosplan: three).
- Test and prod have separate account sets; whether that is wanted or a nuisance.

## Verification

- Unit: the role-to-permission table; an account's permissions as the union of
  its roles; refusal of a disabled account, an unknown secret and a suspended
  user secret; "never without an admin".
- Over the OpenAPI document: every route refuses a call without an account, and
  a `viewer` is refused on every write.
- By role: a `plan-editor` records a signal and cannot save a review; a
  `review-editor` the reverse; a `viewer` reads both and writes neither.
- On a clone of gosplan's database: a token issued by gosplan authenticates
  after the migration.
