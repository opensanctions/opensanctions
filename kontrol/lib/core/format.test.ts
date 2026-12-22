import { expect, test } from 'vitest'
import { linkLabel } from './format.ts'

test.each([
  ['https://app.hubspot.com/contacts/1/ticket/2', 'Open HubSpot conversation'],
  ['https://example.slack.com/archives/C1/p2', 'Open Slack thread'],
  ['https://slack.com/archives/C1/p2', 'Open Slack thread'],
  ['https://notslack.com/archives/C1/p2', 'Open link (notslack.com)'],
  ['https://www.example.org/thread', 'Open link (example.org)'],
])("a signal link's label names where %s leads", (url, label) => {
  expect(linkLabel(url)).toBe(label)
})
