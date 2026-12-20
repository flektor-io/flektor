import type {
  WorkerActivationFrame,
  WorkerActivationReference,
  WorkerCompletion,
  WorkerHello,
} from './worker.js';
import type {
  ProtocolWorkerFactory,
  ProtocolWorkerOptions,
  ProtocolWorkerSession,
} from './protocol-worker.js';

export type PendingCompletion = Omit<WorkerCompletion, 'sessionId'>;

export type ProtocolWorkerSessionState = {
  factory: ProtocolWorkerFactory;
  hello: WorkerHello;
  maxSlots: number;
  options: ProtocolWorkerOptions;
  fences: Map<string, bigint>;
  leases: Map<string, WorkerActivationReference>;
  active: Map<string, Promise<void>>;
  controllers: Map<string, AbortController>;
  pendingCompletions: Map<string, PendingCompletion>;
  sendCurrent: (
    buildFrame: (hello: WorkerHello) => WorkerActivationFrame,
  ) => Promise<void>;
  isDraining: () => boolean;
  setCurrentSession: (session: ProtocolWorkerSession | undefined) => void;
};

export async function flushPendingCompletions(
  state: ProtocolWorkerSessionState,
): Promise<void> {
  for (const [activationId, completion] of state.pendingCompletions) {
    try {
      await state.sendCurrent((hello) => ({
        completion: { ...completion, sessionId: hello.sessionId },
      }));
    } catch {
      return;
    }
    state.pendingCompletions.delete(activationId);
    state.leases.delete(activationId);
    state.fences.delete(activationId);
    state.controllers.delete(activationId);
    state.active.delete(activationId);
    try {
      await state.sendCurrent(() => ({
        flowControl: { availableSlots: freeSlots(state) },
      }));
    } catch {
      return;
    }
  }
}

export function freeSlots(state: ProtocolWorkerSessionState): number {
  return Math.max(0, state.maxSlots - state.active.size);
}
