import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDelivery } from '../dist/connect/kafka-delivery.js';

test('keyless records retain their custom routing across retries even when an interceptor reuses an object', async () => {
  const delivery = new KafkaDelivery();
  let calls = 0;
  const route = delivery.config({ createPartitioner: () => () => calls++ }).createPartitioner();
  const message = { value: 'event' };
  const batch = { topicMessages: [{ topic: 'orders', messages: [message, message] }] };
  await assert.rejects(delivery.sendBatch({
    async sendBatch({ topicMessages }) {
      const routed = () => topicMessages[0].messages.map(message => route({ topic: 'orders', message }));
      assert.deepEqual(routed(), [0, 1]);
      assert.deepEqual(routed(), [0, 1]);
      return [{ topicName: 'orders', partition: 0, errorCode: 0 }];
    },
  }, batch), /Missing Kafka receipts for orders partitions 1/);
  assert.equal(calls, 2);
});

test('a partial snapshot barrier fails the store write', async () => {
  const delivery = new KafkaDelivery();
  const producer = { send: async () => [{ topicName: 'offsets', partition: 1, errorCode: 0 }] };
  await assert.rejects(delivery.send(producer, {
    topic: 'offsets', messages: [{ partition: 0, value: 'barrier' }, { partition: 1, value: 'barrier' }],
  }), /Missing Kafka receipts for offsets partitions 0/);
});

test('only explicitly unacknowledged sends can resolve with empty receipts', async () => {
  const delivery = new KafkaDelivery();
  const batch = { topicMessages: [{ topic: 'orders', messages: [{ partition: 2, value: 'ok' }] }] };
  const producer = { sendBatch: async () => [] };
  await assert.rejects(delivery.sendBatch(producer, batch), /Missing Kafka receipts/);
  await delivery.sendBatch(producer, { ...batch, acks: 0 });
});
