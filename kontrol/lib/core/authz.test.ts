import { expect, test } from 'vitest'
import { permissionsOf, require } from './authz.ts'
import { ForbiddenError } from './errors.ts'

test.each([
  { role: 'plan-viewer', grants: ['plan:read', 'dataset:read'] },
  { role: 'data-viewer', grants: ['review:read', 'position:read', 'resolver:read', 'dataset:read'] },
  { role: 'plan-editor', grants: ['plan:write'] },
  { role: 'review-editor', grants: ['review:write'] },
  { role: 'position-editor', grants: ['position:write'] },
  {
    role: 'admin',
    grants: [
      'plan:read',
      'plan:write',
      'dataset:read',
      'dataset:write',
      'review:read',
      'review:write',
      'position:read',
      'position:write',
      'resolver:read',
      'resolver:write',
      'account:read',
      'account:write',
    ],
  },
])('the role $role grants exactly its permissions', ({ role, grants }) => {
  expect([...permissionsOf({ roles: [role] })].sort()).toEqual([...grants].sort())
})

test('an account may do what any of its roles grants, and a role nobody defined grants nothing', () => {
  const account = { name: 'ada', roles: ['plan-editor', 'review-editor', 'retired-role'] }

  expect([...permissionsOf(account)].sort()).toEqual(['plan:write', 'review:write'])
  expect(() => require(account, 'plan:write')).not.toThrow()
  expect(() => require(account, 'any')).not.toThrow()
  expect(() => require(account, 'plan:read')).toThrow(ForbiddenError)
})
