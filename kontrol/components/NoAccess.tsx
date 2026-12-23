import Notice from '@/components/Notice'
import { rolesGranting } from '@/lib/core/authz'
import type { Resource } from '@/lib/core/authz'

const AREAS: Record<Resource, string> = {
  plan: 'planning',
  dataset: 'datasets',
  review: 'reviews',
  position: 'positions',
  resolver: 'the resolver',
  account: 'accounts',
}

/** Stand in for a page the signed-in account may not read, saying which role opens it. */
export default function NoAccess({ resource }: { resource: Resource }) {
  return (
    <Notice>
      Your account may not read {AREAS[resource]}. Ask an admin for the {rolesGranting(`${resource}:read`)[0]} role.
    </Notice>
  )
}
