import { Model, defaultModel } from '@opensanctions/followthemoney'
import { NO_TOPIC } from './schemas.ts'

// FollowTheMoney's model is large, so this module stays on the server: a client component is handed the labels.
const TOPIC = new Model(defaultModel).getType('topic')

/** Every topic's label as FollowTheMoney words it, by code, for a client component to name topics with. */
export function topicLabels(): Record<string, string> {
  return Object.fromEntries(TOPIC.values)
}

/** The words for a value of the topic filter: a topic by its FollowTheMoney label, an unknown one by its code. */
export function topicWord(topic: string): string {
  return topic === NO_TOPIC ? 'No topic' : (TOPIC.values.get(topic) ?? topic)
}
