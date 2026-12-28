import { ConnectDataError } from '../connect/data.js';
import type { ConnectorConfig } from '../connect/connector.js';
import type { DebeziumServerSink } from './debezium-server.js';
import { HttpServerSink } from './http-sink.js';
import { createKafkaJsServerSinkFromConfig } from './kafka-js-sink.js';
import { KinesisServerSink } from './kinesis-sink.js';
import { SqsServerSink } from './sqs-sink.js';
import { SnsServerSink } from './sns-sink.js';
import { RedisServerSink } from './redis-sink.js';
import { NatsJetStreamServerSink } from './nats-jetstream-sink.js';
import { RabbitMqServerSink } from './rabbitmq-sink.js';
import { RabbitMqStreamServerSink } from './rabbitmq-stream-sink.js';
import { IcebergServerSink } from './iceberg-sink.js';
import { JdbcServerSink } from './jdbc-sink.js';
import { InfinispanServerSink } from './infinispan-sink.js';
import { EventHubsServerSink } from './eventhubs-sink.js';
import { ElasticsearchServerSink } from '../elasticsearch/server-sink.js';
import { PubSubServerSink } from './pubsub-sink.js';
import { PulsarServerSink } from './pulsar-sink.js';
import { QdrantServerSink } from './qdrant-sink.js';

export interface DebeziumServerSinkRegistration<R = unknown> {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly create: (config: ConnectorConfig) => DebeziumServerSink<R>;
}

interface StoredSinkRegistration {
  readonly name: string;
  readonly aliases: readonly string[];
  readonly create: (config: ConnectorConfig) => DebeziumServerSink<unknown>;
}

/** Selects Debezium Server sinks by their configured name. */
export class DebeziumServerSinkRegistry {
  private readonly registrations = new Map<string, StoredSinkRegistration>();

  register<R>(registration: DebeziumServerSinkRegistration<R>): this {
    if (typeof registration !== 'object' || registration === null || Array.isArray(registration)) {
      throw new ConnectDataError('Debezium Server sink registration must be an object');
    }
    if (typeof registration.name !== 'string' || registration.name.trim().length === 0) {
      throw new ConnectDataError('Debezium Server sink name must be a non-empty string');
    }
    if (typeof registration.create !== 'function') {
      throw new ConnectDataError(`Debezium Server sink ${registration.name} must provide a factory`);
    }
    const aliases = Object.freeze([...(registration.aliases ?? [])]);
    if (aliases.some((alias) => typeof alias !== 'string' || alias.trim().length === 0)) {
      throw new ConnectDataError(`Debezium Server sink ${registration.name} has an empty alias`);
    }
    const names = [registration.name, ...aliases];
    if (new Set(names).size !== names.length) {
      throw new ConnectDataError(`Debezium Server sink ${registration.name} repeats a name or alias`);
    }
    for (const name of names) {
      if (this.registrations.has(name)) throw new ConnectDataError(`Debezium Server sink name ${name} is already registered`);
    }
    const stored: StoredSinkRegistration = Object.freeze({
      name: registration.name,
      aliases,
      create: (config: ConnectorConfig) => registration.create(config) as DebeziumServerSink<unknown>,
    });
    for (const name of names) this.registrations.set(name, stored);
    return this;
  }

  has(name: string): boolean {
    return this.registrations.has(name);
  }

  create<R = unknown>(name: string, config: ConnectorConfig): DebeziumServerSink<R> {
    const registration = this.registrations.get(name);
    if (registration === undefined) throw new ConnectDataError(`Debezium Server sink ${name} is not registered`);
    const sink = registration.create(config);
    if (typeof sink !== 'object' || sink === null || typeof sink.writeBatch !== 'function' || typeof sink.close !== 'function') {
      throw new ConnectDataError(`Debezium Server sink ${registration.name} returned an invalid sink`);
    }
    return sink as DebeziumServerSink<R>;
  }

  list(): readonly { readonly name: string; readonly aliases: readonly string[] }[] {
    const unique = new Set(this.registrations.values());
    return Object.freeze([...unique].map((registration) => Object.freeze({
      name: registration.name,
      aliases: registration.aliases,
    })));
  }
}

export function createBuiltInDebeziumServerSinkRegistry(): DebeziumServerSinkRegistry {
  return new DebeziumServerSinkRegistry()
    .register({
      name: 'iceberg',
      create: (config) => IcebergServerSink.fromConfig(config),
    })
    .register({
      name: 'jdbc',
      create: (config) => JdbcServerSink.fromConfig(config),
    })
    .register({
      name: 'infinispan',
      create: (config) => InfinispanServerSink.fromConfig(config),
    })
    .register({
      name: 'eventhubs',
      create: (config) => EventHubsServerSink.fromConfig(config),
    })
    .register({
      name: 'pubsub',
      create: (config) => PubSubServerSink.fromConfig(config),
    })
    .register({
      name: 'pulsar',
      create: (config) => PulsarServerSink.fromConfig(config),
    })
    .register({
      name: 'qdrant',
      create: (config) => QdrantServerSink.fromConfig(config),
    })
    .register({
      name: 'http',
      create: (config) => HttpServerSink.fromConfig(config),
    })
    .register({
      name: 'kafka',
      create: createKafkaJsServerSinkFromConfig,
    })
    .register({
      name: 'kinesis',
      create: (config) => KinesisServerSink.fromConfig(config),
    })
    .register({
      name: 'sqs',
      create: (config) => SqsServerSink.fromConfig(config),
    })
    .register({
      name: 'sns',
      create: (config) => SnsServerSink.fromConfig(config),
    })
    .register({
      name: 'redis',
      create: (config) => RedisServerSink.fromConfig(config),
    })
    .register({
      name: 'nats-jetstream',
      create: (config) => NatsJetStreamServerSink.fromConfig(config),
    })
    .register({
      name: 'rabbitmq',
      create: (config) => RabbitMqServerSink.fromConfig(config),
    })
    .register({
      name: 'rabbitmqstream',
      create: (config) => RabbitMqStreamServerSink.fromConfig(config),
    })
    .register({
      name: 'elasticsearch',
      aliases: ['elasticsearch-sink'],
      create: (config) => ElasticsearchServerSink.fromConfig(config),
    });
}
