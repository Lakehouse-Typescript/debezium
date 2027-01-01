import manifest from '../../package.json' with { type: 'json' };

/** Version reported by connectors, the REST API and every event's source block. */
export const DEBEZIUM_VERSION = manifest.version;
