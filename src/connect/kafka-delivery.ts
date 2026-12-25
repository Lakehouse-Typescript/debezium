import {
  Partitioners, type Message, type Producer, type ProducerBatch, type ProducerConfig,
  type ProducerRecord, type RecordMetadata, type TopicMessages,
} from 'kafkajs';
import { ConnectDataError } from './data.js';

/** Track the partition chosen by KafkaJS, including custom and keyless routing. */
export class KafkaDelivery {
  private readonly routes = new WeakMap<Message, number>();

  config(options: ProducerConfig = {}): ProducerConfig {
    const create = options.createPartitioner ?? Partitioners.DefaultPartitioner;
    return {
      ...options,
      createPartitioner: () => {
        const choose = create();
        return args => {
          // Retrying the same record on a different partition defeats idempotence.
          const prior = this.routes.get(args.message);
          if (prior !== undefined) return prior;
          const partition = choose(args);
          this.routes.set(args.message, partition);
          return partition;
        };
      },
    };
  }

  async send(producer: Producer, request: ProducerRecord): Promise<RecordMetadata[]> {
    const receipts = await producer.send(request);
    this.verify([request], receipts);
    return receipts;
  }

  async sendBatch(producer: Producer, request: ProducerBatch & { topicMessages: TopicMessages[] }): Promise<void> {
    // An interceptor can reuse the same message object for multiple records.
    const topicMessages = request.topicMessages.map(({ topic, messages }) => ({
      topic, messages: messages.map(message => ({ ...message })),
    }));
    const receipts = await producer.sendBatch({ ...request, topicMessages });
    if (request.acks !== 0) this.verify(topicMessages, receipts);
  }

  private verify(topics: TopicMessages[], receipts: RecordMetadata[]): void {
    const expected = new Map<string, Set<number>>();
    for (const { topic, messages } of topics) {
      const partitions = expected.get(topic) ?? new Set<number>();
      expected.set(topic, partitions);
      for (const message of messages) {
        const partition = this.routes.get(message) ?? message.partition;
        if (partition === undefined || !Number.isInteger(partition) || partition < 0) {
          throw new ConnectDataError(`Cannot verify Kafka receipt for unrouted message on ${topic}`);
        }
        partitions.add(partition);
      }
    }
    for (const { topicName, partition, errorCode } of receipts) {
      if (errorCode !== 0 || !expected.get(topicName)?.delete(partition)) {
        throw new ConnectDataError(`Invalid Kafka receipt for ${topicName} partition ${partition} (code ${errorCode})`);
      }
    }
    for (const [topic, partitions] of expected) {
      if (partitions.size) throw new ConnectDataError(`Missing Kafka receipts for ${topic} partitions ${[...partitions].join(', ')}`);
    }
  }
}
