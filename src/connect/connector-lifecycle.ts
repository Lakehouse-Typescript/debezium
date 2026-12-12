import { ConnectDataError } from './data.js';

type LifecycleState = 'STOPPED' | 'STARTING' | 'RUNNING';

/** Serializes connector start, connector-only restart, and shutdown operations. */
export class ConnectorLifecycle<Context> {
  private state: LifecycleState = 'STOPPED';
  private context: Context | null = null;
  private operation: Promise<void> = Promise.resolve();

  start(context: Context, start: (context: Context) => Promise<void> | void): Promise<void> {
    return this.enqueue(async () => {
      if (this.state !== 'STOPPED') throw new ConnectDataError('Connector lifecycle has already started');
      this.context = context;
      this.state = 'STARTING';
      await start(context);
      this.state = 'RUNNING';
    });
  }

  restart(
    stop: () => Promise<void> | void,
    start: (context: Context) => Promise<void> | void,
  ): Promise<void> {
    return this.enqueue(async () => {
      if ((this.state !== 'RUNNING' && this.state !== 'STARTING') || this.context === null) {
        throw new ConnectDataError('Connector is not running and cannot be restarted independently of its tasks');
      }
      const context = this.context;
      this.state = 'STOPPED';
      await stop();
      this.state = 'STARTING';
      await start(context);
      this.state = 'RUNNING';
    });
  }

  stop(stop: () => Promise<void> | void): Promise<void> {
    return this.enqueue(async () => {
      if (this.state === 'STOPPED') return;
      this.state = 'STOPPED';
      await stop();
    });
  }

  private enqueue<T extends void>(operation: () => Promise<T> | T): Promise<T> {
    const next = this.operation.then(operation);
    this.operation = next.then(() => undefined, () => undefined);
    return next;
  }
}
