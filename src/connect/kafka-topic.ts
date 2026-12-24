import { setTimeout as delay } from 'node:timers/promises';
import type { Admin } from 'kafkajs';

const LEADER_TIMEOUT_MS = 30_000;
const RETRY_DELAY_MS = 100;

/** Fetches topic offsets by partition number, waiting for brokers that do not lead a just-created topic yet. */
export async function fetchTopicOffsets(admin: Admin, topic: string): ReturnType<Admin['fetchTopicOffsets']> {
  const deadline = Date.now() + LEADER_TIMEOUT_MS;
  while (true) {
    try {
      const partitions = await admin.fetchTopicOffsets(topic);
      return partitions.sort((left, right) => left.partition - right.partition);
    } catch (error) {
      const retriable = error instanceof Error && 'retriable' in error && error.retriable === true;
      if (!retriable || Date.now() >= deadline) throw error;
      await delay(RETRY_DELAY_MS);
    }
  }
}
