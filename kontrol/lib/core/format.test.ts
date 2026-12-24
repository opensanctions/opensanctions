import { expect, test } from 'vitest'
import { formatCount, formatDay, formatTime, formatUrl, hostname, linkLabel } from './format.ts'

test.for([
  { id: 'HubSpot', url: 'https://app.hubspot.com/contacts/1/ticket/2', label: 'Open HubSpot conversation' },
  { id: 'a Slack workspace', url: 'https://example.slack.com/archives/C1/p2', label: 'Open Slack thread' },
  { id: 'Slack itself', url: 'https://slack.com/archives/C1/p2', label: 'Open Slack thread' },
  { id: 'a host that only ends like Slack', url: 'https://notslack.com/archives/C1/p2', label: 'Open link (notslack.com)' },
  { id: 'any other host, without www', url: 'https://www.example.org/thread', label: 'Open link (example.org)' },
])("a signal link's label names where it leads: $id", ({ url, label }) => {
  expect(linkLabel(url)).toBe(label)
})

test.for([
  { id: 'a time to the minute, in UTC', shown: formatTime('2026-12-07T03:04:59+02:00'), text: '2026-12-07 01:04' },
  { id: 'a time from a Date', shown: formatTime(new Date('2026-12-07T03:04:00Z')), text: '2026-12-07 03:04' },
  { id: 'no time as nothing', shown: formatTime(null), text: '' },
  { id: 'a day, in UTC', shown: formatDay('2026-12-07T23:30:00-02:00'), text: '2026-12-08' },
  { id: 'a count by thousands', shown: formatCount(83445000), text: '83,445,000' },
  { id: 'a small count as it is', shown: formatCount(999), text: '999' },
  { id: 'a URL without its scheme or www', shown: formatUrl('https://www.example.org/list?page=2'), text: 'example.org/list?page=2' },
  { id: 'a hostname without www', shown: hostname('http://www.example.org:8080/list'), text: 'example.org' },
  { id: 'what is not a URL as itself', shown: hostname('not a url'), text: 'not a url' },
])('a value is shown the way every screen shows it: $id', ({ shown, text }) => {
  expect(shown).toBe(text)
})
