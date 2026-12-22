import { getDb } from '../lib/core/db.ts'
import { ensureUser } from '../lib/core/users.ts'

const email = process.argv[2]
if (!email) {
  console.error('Usage: npm run create-user -- <email>')
  process.exit(1)
}
const db = getDb()
const user = await ensureUser(db, email)
console.log(user.api_token)
await db.destroy()
