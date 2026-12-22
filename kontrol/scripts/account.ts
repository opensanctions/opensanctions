import { createAccount, findAccount, rotateSecret, updateAccount } from '../lib/core/accounts.ts'
import { getDb } from '../lib/core/db.ts'

const USAGE = `Usage:
  npm run account -- create <email> [roles]         make a user ahead of their first sign-in
  npm run account -- create --job <name> [roles]    make a job and print its secret
  npm run account -- grant <email|name> <roles>     replace an account's roles
  npm run account -- rotate <email|name>            print a new secret; the old one stops working
Roles are comma-separated, e.g. viewer,plan-editor. This is how the first admin is made: grant <email> viewer,admin.`

function roles(value: string | undefined, fallback: string[]): string[] {
  const list = (value ?? '').split(',').map((r) => r.trim()).filter(Boolean)
  return list.length > 0 ? list : fallback
}

const [command, ...args] = process.argv.slice(2)
const db = getDb()
try {
  if (command === 'create' && args[0] === '--job' && args[1]) {
    const account = await createAccount(db, { kind: 'job', name: args[1], roles: roles(args[2], ['viewer']) })
    console.log(await rotateSecret(db, account.id))
  } else if (command === 'create' && args[0]) {
    const account = await createAccount(db, { kind: 'user', name: args[0], roles: roles(args[1], ['viewer']) })
    console.log(`${account.name}: ${account.roles.join(', ')}`)
  } else if (command === 'grant' && args[0] && args[1]) {
    const account = await updateAccount(db, (await findAccount(db, args[0])).id, { roles: roles(args[1], []) })
    console.log(`${account.name}: ${account.roles.join(', ')}`)
  } else if (command === 'rotate' && args[0]) {
    console.log(await rotateSecret(db, (await findAccount(db, args[0])).id))
  } else {
    console.error(USAGE)
    process.exitCode = 1
  }
} catch (error) {
  console.error(error instanceof Error ? error.message : error)
  process.exitCode = 1
} finally {
  await db.destroy()
}
