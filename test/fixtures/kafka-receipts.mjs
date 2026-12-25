export function acknowledge(sink, batch) {
  const route = sink.delivery.config({ createPartitioner: () => ({ message }) => message.partition ?? 0 }).createPartitioner();
  return batch.topicMessages.flatMap(({ topic, messages }) =>
    [...new Set(messages.map(message => route({ message, topic })))].map(partition => ({ topicName: topic, partition, errorCode: 0 })));
}
