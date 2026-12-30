import { expect, test } from 'vitest'
import { toggleTopic } from './topics.ts'

test.for([
  { id: 'a role it lacks is added', topics: ['gov.national'], topic: 'gov.head', after: ['gov.national', 'gov.head'] },
  { id: 'a role it has is taken away', topics: ['gov.national', 'gov.head'], topic: 'gov.head', after: ['gov.national'] },
  { id: 'a scope takes the place of another', topics: ['gov.national', 'gov.head'], topic: 'gov.state', after: ['gov.head', 'gov.state'] },
  { id: 'the scope it has is taken away', topics: ['gov.national'], topic: 'gov.national', after: [] },
  { id: "the crawler's topics are kept", topics: ['role.pep'], topic: 'gov.igo', after: ['role.pep', 'gov.igo'] },
] as const)('a topic is switched on or off: $id', ({ topics, topic, after }) => {
  expect(toggleTopic(topics, topic)).toEqual(after)
})
