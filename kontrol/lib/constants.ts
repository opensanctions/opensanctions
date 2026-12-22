import { HUBSPOT_PORTAL_ID } from './settings.ts'

export const ISSUE_URL = 'https://github.com/opensanctions/crawler-planning/issues/'

export const NEW_ISSUE_URL = `${ISSUE_URL}new/choose`

export const NEW_ISSUE_HINT =
  'Opens a new crawler-planning issue on GitHub. It becomes a source on the next sync. No customer names: the repo is public.'

export const DATASET_URL = 'https://www.opensanctions.org/datasets/'

/** Link to a company record in the configured HubSpot portal, or null when no portal is configured. */
export function hubspotCompanyUrl(id: string): string | null {
  if (!HUBSPOT_PORTAL_ID) return null
  return `https://app.hubspot.com/contacts/${HUBSPOT_PORTAL_ID}/company/${encodeURIComponent(id)}`
}
