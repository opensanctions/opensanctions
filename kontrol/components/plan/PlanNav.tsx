import PlanMenu from '@/components/plan/PlanMenu'
import { getDb } from '@/lib/core/db'
import { unlinkedCount } from '@/lib/plan/sources'

/** Put planning's menu in the app bar; its Linking queue entry counts the datasets waiting to be linked. */
export default async function PlanNav() {
  return <PlanMenu unlinked={await unlinkedCount(getDb())} />
}
