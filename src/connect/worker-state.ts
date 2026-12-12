export type WorkerTaskState = 'FAILED' | 'PAUSED' | 'RUNNING' | 'STARTING' | 'STOPPED';

export interface WorkerTaskStateChange {
  readonly taskId: number;
  readonly state: WorkerTaskState;
  readonly error?: unknown;
}
