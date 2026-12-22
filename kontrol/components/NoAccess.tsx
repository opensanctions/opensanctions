import Notice from '@/components/Notice'

/** Stand in for a page the signed-in account may not read, saying which role opens it. */
export default function NoAccess({ area, role }: { area: string; role: string }) {
  return (
    <Notice>
      Your account may not read {area}. Ask an admin for the {role} role.
    </Notice>
  )
}
