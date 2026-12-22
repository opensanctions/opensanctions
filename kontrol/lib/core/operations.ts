import { z } from 'zod'
import type { Operation, Tag } from './openapi.ts'
import { invalid, notFound } from './openapi.ts'
import { AccountChangesBody, AccountIdParams, AccountView, ErrorBody, JobCreated, Me, NewJobBody, NewSecret } from './schemas.ts'

export const tags: Tag[] = [
  { name: 'API', description: 'The calling account, and this document.' },
  { name: 'Accounts', description: 'For admins: the users and jobs that may call kontrol, their roles and secrets.' },
]

/** The operations that belong to no area. */
export const operations: Operation[] = [
  {
    method: 'get',
    path: '/api/me',
    operationId: 'getMe',
    permission: 'any',
    tag: 'API',
    summary: 'Get the calling account',
    description: 'Who the secret belongs to and which roles it holds. Use it to check a secret works.',
    responses: { 200: { description: 'The account.', schema: Me } },
  },
  {
    method: 'post',
    path: '/api/me/rotate',
    operationId: 'rotateMySecret',
    permission: 'any',
    tag: 'API',
    summary: 'Replace the calling account’s secret',
    description:
      'Returns a new secret, shown only in this response. The secret used for this request stops working at once. ' +
      "For users only: a job's secret is replaced by an admin.",
    responses: {
      200: { description: 'The new secret.', schema: NewSecret },
      403: { description: 'The caller is a job.', schema: ErrorBody },
    },
  },
  {
    method: 'get',
    path: '/api/openapi',
    operationId: 'getOpenApi',
    permission: 'any',
    tag: 'API',
    summary: 'Get this OpenAPI document',
    description: 'Returns this document, including the explanation of the model, workflows and rules.',
    responses: { 200: { description: 'The OpenAPI 3.1 document.', schema: z.object({}).loose() } },
  },
  {
    method: 'get',
    path: '/api/accounts',
    operationId: 'listAccounts',
    permission: 'account:read',
    tag: 'Accounts',
    summary: 'List accounts',
    description: 'Every account, enabled ones first, then by name. Not paged: there are few.',
    responses: { 200: { description: 'The accounts.', schema: z.array(AccountView) } },
  },
  {
    method: 'post',
    path: '/api/accounts',
    operationId: 'createJob',
    permission: 'account:write',
    tag: 'Accounts',
    summary: 'Create a job account',
    description:
      'Makes a job with its first secret, shown only in this response. Users are not made here: a user gets an ' +
      'account, as a viewer, when they first sign in to the web UI.',
    body: NewJobBody,
    responses: {
      201: { description: 'The job and its secret.', schema: JobCreated },
      400: invalid,
      409: { description: 'An account of that name exists.', schema: ErrorBody },
    },
  },
  {
    method: 'get',
    path: '/api/accounts/{id}',
    operationId: 'getAccount',
    permission: 'account:read',
    tag: 'Accounts',
    summary: 'Get an account',
    description: 'One account with its roles and whether it has a secret.',
    params: AccountIdParams,
    responses: { 200: { description: 'The account.', schema: AccountView }, 404: notFound('Account') },
  },
  {
    method: 'patch',
    path: '/api/accounts/{id}',
    operationId: 'updateAccount',
    permission: 'account:write',
    tag: 'Accounts',
    summary: "Change an account's roles, or disable it",
    description:
      'Replaces the roles, or disables or enables the account, from its next request on. A disabled account keeps ' +
      'its secret, which works again once it is enabled. Refused when it would leave no enabled admin.',
    params: AccountIdParams,
    body: AccountChangesBody,
    responses: {
      200: { description: 'The account after the change.', schema: AccountView },
      400: invalid,
      404: notFound('Account'),
      409: { description: 'The account is the last enabled admin.', schema: ErrorBody },
    },
  },
  {
    method: 'post',
    path: '/api/accounts/{id}/rotate',
    operationId: 'rotateJobSecret',
    permission: 'account:write',
    tag: 'Accounts',
    summary: "Replace a job's secret",
    description:
      "Returns a new secret for the job, shown only in this response; the old one stops working. A user's secret " +
      'cannot be replaced by anyone else, only revoked.',
    params: AccountIdParams,
    responses: {
      200: { description: 'The new secret.', schema: NewSecret },
      400: { description: 'The account is a user.', schema: ErrorBody },
      404: notFound('Account'),
    },
  },
  {
    method: 'delete',
    path: '/api/accounts/{id}/secret',
    operationId: 'revokeSecret',
    permission: 'account:write',
    tag: 'Accounts',
    summary: "Revoke an account's secret",
    description:
      'Takes the secret away, so nothing can call the API as the account. A user makes a new one on their Account ' +
      "page; a job's is made by replacing it.",
    params: AccountIdParams,
    responses: { 200: { description: 'The account, now without a secret.', schema: AccountView }, 404: notFound('Account') },
  },
]
