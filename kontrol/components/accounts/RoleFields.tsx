'use client'

import { ADMIN, ROLES, ROLE_NAMES } from '@/lib/core/authz'

/** Pick an account's roles, each with what it allows; a job is not offered `admin`. */
export default function RoleFields({
  kind,
  value,
  onChange,
}: {
  kind: 'user' | 'job'
  value: string[]
  onChange: (roles: string[]) => void
}) {
  return (
    <div className="d-flex flex-column gap-2">
      {ROLE_NAMES.map((role) => {
        const barred = kind === 'job' && role === ADMIN
        return (
          <label key={role} className="d-flex align-items-baseline gap-2">
            <input
              type="checkbox"
              className="form-check-input flex-shrink-0"
              checked={value.includes(role)}
              disabled={barred}
              onChange={(event) =>
                onChange(event.target.checked ? [...value, role] : value.filter((held) => held !== role))
              }
            />
            <span>
              <span className="font-monospace">{role}</span>{' '}
              <span className="text-body-secondary">{barred ? 'A job cannot be an admin.' : ROLES[role].note}</span>
            </span>
          </label>
        )
      })}
    </div>
  )
}
