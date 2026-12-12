import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import type { ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import type { KafkaConfig } from 'kafkajs';
import type { ConnectorConfig } from './connector.js';
import { ConnectDataError } from './data.js';
import { KafkaJsSourceOffsetStore } from './kafka-source-offset-store.js';
import { RedisSourceOffsetStore } from './redis-source-offset-store.js';
import {
  KafkaConnectFileSourceOffsetStore,
  MemorySourceOffsetStore,
  type SourceOffsetStore,
} from './offset-store.js';

const require = createRequire(import.meta.url);
const javaKeyStore = require('jks-js') as typeof import('jks-js');
const DEFAULT_KAFKA_OFFSET_STORE = 'org.apache.kafka.connect.storage.KafkaOffsetBackingStore';
const REDIS_OFFSET_STORES = new Set([
  'redis',
  'io.debezium.storage.redis.offset.RedisOffsetBackingStore',
  'io.debezium.storage.redis.offset.RedisOffsetStoreProvider',
]);
const MEMORY_OFFSET_STORES = new Set([
  'memory',
  'org.apache.kafka.connect.storage.MemoryOffsetBackingStore',
]);
const FILE_OFFSET_STORES = new Set([
  'file',
  'FileOffsetBackingStore',
  'org.apache.kafka.connect.storage.FileOffsetBackingStore',
]);

/** Creates the built-in offset store selected by Kafka Connect worker properties. */
export function createKafkaConnectSourceOffsetStoreFactory(
  workerConfig: Readonly<Record<string, unknown>> = {},
): (connectorName: string, config: ConnectorConfig) => Promise<SourceOffsetStore> {
  let fileStore: Promise<KafkaConnectFileSourceOffsetStore> | undefined;
  let fileStoreReferences = 0;
  let fileStoreCloseBarrier = Promise.resolve();

  return async (connectorName) => {
    const storageClass = readString(workerConfig['offset.storage']) ?? DEFAULT_KAFKA_OFFSET_STORE;
    if (MEMORY_OFFSET_STORES.has(storageClass)) return new MemorySourceOffsetStore();
    if (FILE_OFFSET_STORES.has(storageClass)) {
      const filename = readString(workerConfig['offset.storage.file.filename']);
      if (filename === undefined) {
        throw new ConnectDataError('offset.storage.file.filename is required when Kafka Connect file offset storage is selected');
      }
      await fileStoreCloseBarrier;
      const opening = fileStore ??= KafkaConnectFileSourceOffsetStore.open(filename);
      fileStoreReferences++;
      try {
        const store = await opening;
        let released = false;
        return store.forConnector(connectorName, async () => {
          if (released) return;
          released = true;
          fileStoreReferences--;
          if (fileStoreReferences !== 0 || fileStore !== opening) return;
          fileStore = undefined;
          fileStoreCloseBarrier = fileStoreCloseBarrier.then(async () => {
            await store.close();
          });
          await fileStoreCloseBarrier;
        });
      } catch (error) {
        fileStoreReferences--;
        if (fileStore === opening) fileStore = undefined;
        throw error;
      }
    }
    if (REDIS_OFFSET_STORES.has(storageClass)) {
      return RedisSourceOffsetStore.fromConfig(toStringConfig(workerConfig), connectorName);
    }
    if (![
      DEFAULT_KAFKA_OFFSET_STORE,
      'KafkaOffsetBackingStore',
      'kafka',
    ].includes(storageClass)) {
      throw new ConnectDataError(
        `Offset storage ${storageClass} is not registered; provide createSourceOffsetStore or configure Kafka, Redis, file, or memory offset storage`,
      );
    }

    const kafka = kafkaConfig(workerConfig, connectorName);
    return KafkaJsSourceOffsetStore.open({
      kafka,
      topic: readString(workerConfig['offset.storage.topic']) ?? 'connect-offsets',
      connectorName,
      createTopic: {
        partitions: readTopicSize(workerConfig['offset.storage.partitions'], 25, 'offset.storage.partitions'),
        replicationFactor: readTopicSize(
          workerConfig['offset.storage.replication.factor'],
          3,
          'offset.storage.replication.factor',
        ),
      },
    });
  };
}

function kafkaConfig(workerConfig: Readonly<Record<string, unknown>>, connectorName: string): KafkaConfig {
  const brokers = readStringList(workerConfig['bootstrap.servers']);
  if (brokers.length === 0) {
    throw new ConnectDataError('bootstrap.servers is required when Kafka Connect worker config selects Kafka offset storage');
  }
  const protocol = (readString(workerConfig['security.protocol']) ?? 'PLAINTEXT').toUpperCase();
  if (!['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].includes(protocol)) {
    throw new ConnectDataError(`security.protocol ${protocol} is not supported by the built-in Kafka offset store`);
  }
  const useTls = protocol === 'SSL' || protocol === 'SASL_SSL';
  const useSasl = protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
  const saslMechanism = readString(workerConfig['sasl.mechanism'])?.toUpperCase();
  const credentials = saslCredentials(workerConfig);
  let sasl: KafkaConfig['sasl'];
  if (useSasl) {
    if (credentials === undefined || saslMechanism === undefined) {
      throw new ConnectDataError('SASL Kafka offset storage requires sasl.mechanism and credentials');
    }
    if (saslMechanism === 'PLAIN') {
      sasl = { mechanism: 'plain', ...credentials };
    } else if (saslMechanism === 'SCRAM-SHA-256') {
      sasl = { mechanism: 'scram-sha-256', ...credentials };
    } else if (saslMechanism === 'SCRAM-SHA-512') {
      sasl = { mechanism: 'scram-sha-512', ...credentials };
    } else {
      throw new ConnectDataError(`SASL mechanism ${saslMechanism} is not supported by the built-in Kafka offset store`);
    }
  } else if (saslMechanism !== undefined || credentials !== undefined) {
    throw new ConnectDataError('Kafka SASL settings require a SASL security.protocol');
  }

  const ssl = useTls ? tlsConfig(workerConfig) : undefined;
  return {
    clientId: readString(workerConfig['client.id']) ?? `${connectorName}-offset-storage`,
    brokers,
    requestTimeout: readInteger(workerConfig['request.timeout.ms'], 40_000, 'request.timeout.ms'),
    ...(ssl === undefined ? {} : { ssl }),
    ...(sasl === undefined ? {} : { sasl }),
  };
}

function saslCredentials(
  workerConfig: Readonly<Record<string, unknown>>,
): Readonly<{ username: string; password: string }> | undefined {
  const username = readString(workerConfig['sasl.username']) ?? jaasValue(workerConfig['sasl.jaas.config'], 'username');
  const password = readString(workerConfig['sasl.password']) ?? jaasValue(workerConfig['sasl.jaas.config'], 'password');
  if (username === undefined && password === undefined) return undefined;
  if (username === undefined || password === undefined) {
    throw new ConnectDataError('Kafka SASL offset storage requires both username and password');
  }
  return { username, password };
}

function jaasValue(value: unknown, name: 'username' | 'password'): string | undefined {
  const config = readString(value);
  if (config === undefined) return undefined;
  const match = new RegExp(`\\b${name}\\s*=\\s*([\"'])(.*?)\\1`).exec(config);
  return match?.[2];
}

function tlsConfig(workerConfig: Readonly<Record<string, unknown>>): TlsConnectionOptions {
  const rejectUnauthorized = readString(workerConfig['ssl.endpoint.identification.algorithm'])?.toLowerCase() !== 'none';
  const caPath = readString(workerConfig['ssl.truststore.location']);
  const caPem = readString(workerConfig['ssl.ca.pem']);
  const certificatePath = readString(workerConfig['ssl.keystore.location']);
  const certificatePem = readString(workerConfig['ssl.cert.pem']);
  const privateKeyPem = readString(workerConfig['ssl.key.pem']);
  const truststoreType = (readString(workerConfig['ssl.truststore.type']) ?? 'JKS').toUpperCase();
  const keystoreType = (readString(workerConfig['ssl.keystore.type']) ?? 'JKS').toUpperCase();
  const tls: TlsConnectionOptions = { rejectUnauthorized };

  if (caPem !== undefined) tls.ca = caPem;
  else if (caPath !== undefined) {
    if (normalizeStoreType(truststoreType) === 'PKCS12') {
      throw new ConnectDataError('PKCS12 truststores must be provided as PEM through ssl.ca.pem');
    }
    const entries = readJks(caPath, readString(workerConfig['ssl.truststore.password']));
    const authorities = Object.values(entries).flatMap((entry) => entry.ca === undefined ? [] : [entry.ca]);
    if (authorities.length === 0) throw new ConnectDataError(`No trusted certificate entries were found in ${caPath}`);
    tls.ca = authorities;
  }

  if (certificatePem !== undefined || privateKeyPem !== undefined) {
    if (certificatePem === undefined || privateKeyPem === undefined) {
      throw new ConnectDataError('ssl.cert.pem and ssl.key.pem must be configured together');
    }
    tls.cert = certificatePem;
    tls.key = privateKeyPem;
  } else if (certificatePath !== undefined) {
    if (normalizeStoreType(keystoreType) === 'PKCS12') {
      tls.pfx = readFileSync(certificatePath);
      const passphrase = readString(workerConfig['ssl.keystore.password']);
      if (passphrase !== undefined) tls.passphrase = passphrase;
    } else {
      const entries = readJks(certificatePath, readString(workerConfig['ssl.keystore.password']));
      const certificate = Object.values(entries).find((entry) => entry.cert !== undefined && entry.key !== undefined);
      if (certificate?.cert === undefined || certificate.key === undefined) {
        throw new ConnectDataError(`No private key and certificate entry was found in ${certificatePath}`);
      }
      tls.cert = certificate.cert;
      tls.key = certificate.key;
    }
  }

  return tls;
}

function readJks(path: string, password: string | undefined): import('jks-js').JksResult {
  try {
    return javaKeyStore.toPem(readFileSync(path), password ?? '');
  } catch (error) {
    throw new ConnectDataError(`Could not read Kafka TLS key store ${path}`, { cause: error });
  }
}

function normalizeStoreType(value: string): 'JKS' | 'PKCS12' {
  if (value === 'JKS') return 'JKS';
  if (['PKCS12', 'PKCS#12', 'P12', 'PFX'].includes(value)) return 'PKCS12';
  throw new ConnectDataError('Kafka TLS key store type must be JKS or PKCS12');
}

function readString(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConnectDataError('Kafka Connect worker configuration values must be strings');
  return value.trim().length === 0 ? undefined : value.trim();
}

function readStringList(value: unknown): string[] {
  if (Array.isArray(value)) {
    if (!value.every((entry) => typeof entry === 'string')) {
      throw new ConnectDataError('bootstrap.servers must contain strings');
    }
    return value.map((entry) => entry.trim()).filter(Boolean);
  }
  const text = readString(value);
  return text === undefined ? [] : text.split(',').map((broker) => broker.trim()).filter(Boolean);
}

function readInteger(value: unknown, defaultValue: number, name: string): number {
  if (value === undefined || value === null || value === '') return defaultValue;
  const number = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(number) || number < 1) throw new ConnectDataError(`${name} must be a positive integer`);
  return number;
}

function readTopicSize(value: unknown, defaultValue: number, name: string): number {
  if (value === undefined || value === null || value === '') return defaultValue;
  const number = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(number) || (number < 1 && number !== -1)) {
    throw new ConnectDataError(`${name} must be a positive integer or -1`);
  }
  return number;
}

function toStringConfig(config: Readonly<Record<string, unknown>>): ConnectorConfig {
  return Object.freeze(Object.fromEntries(Object.entries(config).flatMap(([key, value]) => {
    if (value === undefined || value === null) return [];
    if (typeof value === 'string') return [[key, value]];
    if (typeof value === 'number' || typeof value === 'boolean') return [[key, String(value)]];
    return [];
  })));
}
