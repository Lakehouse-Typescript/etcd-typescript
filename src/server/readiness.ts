type State = "starting" | "ready" | "closed";

export class ClientReadiness {
  private state: State = "starting";
  private readonly waiters = new Set<(ready: boolean) => void>();

  get ready(): boolean { return this.state === "ready"; }
  get closed(): boolean { return this.state === "closed"; }

  whenReady(waiter: (ready: boolean) => void): () => void {
    if (this.state !== "starting") {
      waiter(this.ready);
      return () => {};
    }
    this.waiters.add(waiter);
    return () => { this.waiters.delete(waiter); };
  }

  markReady(): void { if (this.state === "starting") this.finish("ready"); }
  close(): void { if (this.state !== "closed") this.finish("closed"); }

  private finish(state: State): void {
    this.state = state;
    const waiters = [...this.waiters];
    this.waiters.clear();
    for (const waiter of waiters) waiter(this.ready);
  }
}
