import type { Account } from './db.ts'
import { ForbiddenError } from './errors.ts'

export const RESOURCES = ['plan', 'dataset', 'review', 'position', 'resolver', 'account'] as const
export type Resource = (typeof RESOURCES)[number]

export const ACTIONS = ['read', 'write'] as const
export type Action = (typeof ACTIONS)[number]

/**
 * What an operation asks of its caller: an action on a whole resource, or `any` for an operation every enabled
 * account may call, whatever its roles.
 */
export type Permission = 'any' | `${Resource}:${Action}`

export const ADMIN = 'admin'

type RoleGroup = 'Read' | 'Edit' | 'Manage'

const everything = RESOURCES.flatMap((resource) => ACTIONS.map((action): Permission => `${resource}:${action}`))

/**
 * The roles and what each grants. Roles exist only here: an account names its roles, and they are read on every
 * request, so a change takes effect at once.
 *
 * The editor roles only write. Reading is two roles, since planning holds customers and the data areas do not.
 */
export const ROLES: Record<string, { grants: Permission[]; group: RoleGroup; note: string }> = {
  'plan-viewer': {
    grants: ['plan:read', 'dataset:read'],
    group: 'Read',
    note: 'Planning: sources, signals and customers',
  },
  'data-viewer': {
    grants: ['review:read', 'position:read', 'resolver:read', 'dataset:read'],
    group: 'Read',
    note: 'Reviews, positions and the resolver',
  },
  'plan-editor': {
    grants: ['plan:write'],
    group: 'Edit',
    note: 'Sources, links, signals, aliases, territories, merges, sync',
  },
  'review-editor': { grants: ['review:write'], group: 'Edit', note: 'Reviews: correct and accept extraction results' },
  'position-editor': { grants: ['position:write'], group: 'Edit', note: 'Positions: PEP decisions, scope and roles' },
  [ADMIN]: { grants: everything, group: 'Manage', note: 'Everything above, plus accounts' },
}

export const ROLE_NAMES = Object.keys(ROLES)

/** What a user holds from their first sign-in: they read every area. A job holds only what it is given. */
export const USER_ROLES = ['plan-viewer', 'data-viewer']

/** The roles as a form lists them: what reads, what edits, what manages. */
export const ROLE_GROUPS = (['Read', 'Edit', 'Manage'] as const).map((group) => ({
  group,
  roles: ROLE_NAMES.filter((role) => ROLES[role].group === group),
}))

/** Return what an account may do: the union of what its roles grant. A role this code does not know grants nothing. */
export function permissionsOf(account: Pick<Account, 'roles'>): Set<Permission> {
  return new Set(account.roles.flatMap((role) => ROLES[role]?.grants ?? []))
}

/** Say whether an account holds a permission. */
export function can(account: Pick<Account, 'roles'>, permission: Permission): boolean {
  return permission === 'any' || permissionsOf(account).has(permission)
}

/** Name the roles that grant a permission, least powerful first, to tell someone what to ask for. */
export function rolesGranting(permission: Permission): string[] {
  return ROLE_NAMES.filter((role) => permission !== 'any' && ROLES[role].grants.includes(permission))
}

/** Say which role a locked control needs, e.g. "Needs the plan-editor role". */
export function missingRole(permission: Permission): string {
  return `Needs the ${rolesGranting(permission)[0]} role`
}

/** Refuse an account that lacks a permission, naming the role that would grant it. */
export function require(account: Pick<Account, 'name' | 'roles'>, permission: Permission): void {
  if (can(account, permission)) return
  const [resource, action] = permission.split(':')
  throw new ForbiddenError(
    `Account ${account.name} may not ${action} ${resource}; that needs the role ${rolesGranting(permission)[0]}.`,
  )
}
