import { expect, test } from 'vitest'
import { linkLabel } from './format.ts'

test.for([
  { id: 'HubSpot', url: 'https://app.hubspot.com/contacts/1/ticket/2', label: 'Open HubSpot conversation' },
  { id: 'a Slack workspace', url: 'https://example.slack.com/archives/C1/p2', label: 'Open Slack thread' },
  { id: 'Slack itself', url: 'https://slack.com/archives/C1/p2', label: 'Open Slack thread' },
  { id: 'a host that only ends like Slack', url: 'https://notslack.com/archives/C1/p2', label: 'Open link (notslack.com)' },
  { id: 'any other host, without www', url: 'https://www.example.org/thread', label: 'Open link (example.org)' },
])("a signal link's label names where it leads: $id", ({ url, label }) => {
  expect(linkLabel(url)).toBe(label)
})
