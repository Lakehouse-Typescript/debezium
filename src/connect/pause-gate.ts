/** Holds task work at record boundaries while keeping connector resources open. */
export class PauseGate {
  private currentState = false;
  private resumed = Promise.resolve();
  private releaseResume: (() => void) | undefined;

  get isPaused(): boolean {
    return this.currentState;
  }

  pause(): void {
    if (this.currentState) return;
    this.currentState = true;
    this.resumed = new Promise<void>((resolve) => {
      this.releaseResume = resolve;
    });
  }

  resume(): void {
    if (!this.currentState) return;
    this.currentState = false;
    this.releaseResume?.();
    this.releaseResume = undefined;
  }

  async wait(signal: AbortSignal): Promise<void> {
    if (!this.currentState || signal.aborted) return;
    await new Promise<void>((resolve) => {
      let settled = false;
      const finish = (): void => {
        if (settled) return;
        settled = true;
        signal.removeEventListener('abort', finish);
        resolve();
      };
      this.resumed.then(finish);
      signal.addEventListener('abort', finish, { once: true });
      if (signal.aborted) finish();
    });
  }
}
