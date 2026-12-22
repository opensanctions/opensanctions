import AccountActions from '@/components/accounts/AccountActions'
import NewJob from '@/components/accounts/NewJob'
import Code from '@/components/Code'
import DataTable from '@/components/DataTable'
import Frame from '@/components/Frame'
import NoAccess from '@/components/NoAccess'
import Stamp from '@/components/Stamp'
import Toolbar from '@/components/Toolbar'
import { listAccounts } from '@/lib/core/accounts'
import { pageAccess, secretSuspended } from '@/lib/core/auth'
import { getDb } from '@/lib/core/db'
import { formatCount } from '@/lib/core/format'
import type { AccountView } from '@/lib/core/schemas'

export const dynamic = 'force-dynamic'

/** Say what state an account's secret is in: a user's is suspended while they stay away from the UI. */
function secretState(account: AccountView): string {
  if (!account.has_secret) return 'none'
  return secretSuspended(account) ? 'suspended, idle' : 'active'
}

export default async function AccountsPage() {
  const access = await pageAccess('account:read', 'account:write')
  if (!access) return <NoAccess area="accounts" role="admin" />
  const accounts = await listAccounts(getDb())

  return (
    <>
      <Toolbar title="Accounts" meta={formatCount(accounts.length)}>
        <NewJob />
      </Toolbar>
      <div className="p-4">
        <Frame>
          <DataTable>
            <thead>
              <tr>
                <th>Account</th>
                <th>Kind</th>
                <th>Roles</th>
                <th>Last signed in</th>
                <th>Secret</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {accounts.map((account) => (
                <tr key={account.id} className={account.disabled ? 'opacity-50' : undefined}>
                  <td>
                    {account.name}
                    {account.disabled && <span className="badge ms-2">disabled</span>}
                    {account.id === access.account.id && <span className="badge ms-2">you</span>}
                  </td>
                  <td className="text-body-secondary">{account.kind}</td>
                  <td>
                    <Code>{account.roles.join(', ')}</Code>
                  </td>
                  <td className="text-body-secondary">{account.signed_in_at && <Stamp at={account.signed_in_at} />}</td>
                  <td className="text-body-secondary">{secretState(account)}</td>
                  <td>
                    <AccountActions
                      account={{
                        id: account.id,
                        kind: account.kind,
                        name: account.name,
                        roles: account.roles,
                        disabled: account.disabled,
                        has_secret: account.has_secret,
                      }}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </DataTable>
        </Frame>
      </div>
    </>
  )
}
