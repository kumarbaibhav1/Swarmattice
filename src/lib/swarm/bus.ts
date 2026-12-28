import type { SwarmEvent } from "./types";
import { publishSwarmEvent } from "./kafka";
import {
  appendRunEvent,
  finishRunSession,
  persistRunEvent,
  type RunStatus,
  type SwarmEventEnvelope,
} from "./session";

// Parallel Activities of one run share a worker process but not a bus. Sharing
// one delivery lane per run keeps their Kafka messages in sequence order, so the
// browser does not see a gap (and replay) every time two agents stream at once.
const runLanes = new Map<string, Promise<void>>();

function enqueueForRun(runId: string, work: () => Promise<void>) {
  const tail = (runLanes.get(runId) ?? Promise.resolve()).then(work, work);
  runLanes.set(runId, tail);
  const release = () => {
    if (runLanes.get(runId) === tail) runLanes.delete(runId);
  };
  tail.then(release, release);
  return tail;
}

/**
 * Async event queue that lets many parallel agents push events while a single
 * consumer (the HTTP stream) drains them in order. This is what makes concurrent
 * agent token streams interleave live in the UI.
 *
 * The iterator yields envelopes rather than bare events so the HTTP stream can
 * label every frame with its sequence. The browser runs two transports over the
 * same run, and the sequence is what lets it switch between them without
 * replaying or skipping an event.
 */
export class EventBus implements AsyncIterable<SwarmEventEnvelope> {
  private queue: SwarmEventEnvelope[] = [];
  private waiters: {
    resolve: (result: IteratorResult<SwarmEventEnvelope>) => void;
    reject: (reason: Error) => void;
  }[] = [];
  private closing = false;
  private closed = false;
  private terminalError: Error | null = null;
  private sequence = 0;
  private delivery = Promise.resolve();
  private deliveryFailure: unknown;
  private closePromise: Promise<void> | null = null;

  constructor(
    private readonly runId: string,
    private readonly ownerId: string,
    /**
     * `durableSequence` is for Temporal Activities. Several of them, on any
     * worker, write to one run, so Redis numbers the events instead of this
     * object, and nothing is buffered for a local reader.
     */
    private readonly options: { durableSequence?: boolean } = {},
  ) {}

  emit(event: SwarmEvent) {
    if (this.closing || this.closed) return;
    if (this.options.durableSequence) {
      const occurredAt = Date.now();
      this.delivery = enqueueForRun(this.runId, () => this.append(event, occurredAt));
      return;
    }
    const envelope: SwarmEventEnvelope = {
      version: 1,
      id: `${this.runId}:${++this.sequence}`,
      runId: this.runId,
      sequence: this.sequence,
      occurredAt: Date.now(),
      ownerId: this.ownerId,
      event,
    };
    // Parallel workers can emit simultaneously; serial delivery preserves their
    // local emission order in both Redis and Kafka.
    this.delivery = this.delivery.catch(() => undefined).then(() => this.deliver(envelope));
    // If the HTTP stream is already waiting for the next event, resolve it
    // immediately. Otherwise, buffer the event until a reader asks for it.
    const waiter = this.waiters.shift();
    if (waiter) waiter.resolve({ value: envelope, done: false });
    else this.queue.push(envelope);
  }

  /** Waits for every emitted event to be stored; throws if one could not be. */
  async flush() {
    await this.delivery;
    if (this.deliveryFailure) throw this.deliveryFailure;
  }

  close(status: Exclude<RunStatus, "running"> = "completed") {
    if (this.closePromise) return this.closePromise;
    this.closing = true;
    this.closePromise = this.finish(status);
    return this.closePromise;
  }

  private async finish(status: Exclude<RunStatus, "running">) {
    try {
      await this.delivery;
      if (this.deliveryFailure) {
        await finishRunSession(this.runId, "failed");
        throw this.deliveryFailure;
      }
      await finishRunSession(this.runId, status);
    } catch (error) {
      this.terminalError = error instanceof Error ? error : new Error(String(error));
      console.error("Required durable swarm event delivery failed", this.terminalError);
    } finally {
      this.closed = true;
      // Keep SSE open until persistence and Kafka acknowledgement complete, then
      // wake pending readers. A durability error rejects the iterator so the API
      // can send a visible terminal error to the browser.
      let waiter;
      while ((waiter = this.waiters.shift())) {
        if (this.terminalError) waiter.reject(this.terminalError);
        else waiter.resolve({ value: undefined as never, done: true });
      }
    }
    if (this.terminalError) throw this.terminalError;
  }

  private async deliver(envelope: SwarmEventEnvelope) {
    let persisted: boolean;
    try {
      // Redis is the canonical recoverable record, so losing a write here is
      // genuinely terminal: the run's history would have a hole in it.
      persisted = await persistRunEvent(envelope);
    } catch (error) {
      this.deliveryFailure ??= error;
      console.error("Failed to persist swarm event", error);
      return;
    }

    // Redis already had this sequence. Skip Kafka too, otherwise Redis would be
    // idempotent while consumers still received a duplicate event.
    if (!persisted) return;
    await this.mirror(envelope);
  }

  private async append(event: SwarmEvent, occurredAt: number) {
    let envelope: SwarmEventEnvelope | null;
    try {
      envelope = await appendRunEvent({
        version: 1,
        runId: this.runId,
        ownerId: this.ownerId,
        occurredAt,
        event,
      });
    } catch (error) {
      this.deliveryFailure ??= error;
      console.error("Failed to persist swarm event", error);
      return;
    }
    // null: the run is already finished, so this is a late or repeated event.
    if (envelope) await this.mirror(envelope);
  }

  private async mirror(envelope: SwarmEventEnvelope) {
    try {
      await publishSwarmEvent(envelope);
    } catch (error) {
      // Kafka mirrors events to downstream consumers; it is not the source of
      // truth. Redis has already accepted this event, so a broker outage must
      // not fail a run the user is watching succeed — it only costs telemetry.
      console.error("Kafka mirror publish failed; run unaffected", error);
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<SwarmEventEnvelope> {
    return {
      next: () => {
        // Drain already-buffered events first.
        if (this.queue.length) return Promise.resolve({ value: this.queue.shift()!, done: false });
        if (this.closed) {
          if (this.terminalError) return Promise.reject(this.terminalError);
          return Promise.resolve({ value: undefined as never, done: true });
        }
        // No event yet: suspend the reader until emit() resolves this promise.
        return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
      },
    };
  }
}
