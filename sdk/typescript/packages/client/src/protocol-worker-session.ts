import { hostOperatorFailure, isHostOperatorError } from '@flektor-io/core';
import type { WorkerActivation } from './worker.js';
import type { BlobRef, ProtocolWorkerHandler } from './protocol-worker.js';
import { CLIENT_ERROR_CONTRACT_VERSION } from './negotiation.js';
import {
  flushPendingCompletions,
  freeSlots,
  type PendingCompletion,
  type ProtocolWorkerSessionState,
} from './protocol-worker-session-state.js';
export type { ProtocolWorkerSessionState } from './protocol-worker-session-state.js';

export async function runProtocolWorkerSession(
  state: ProtocolWorkerSessionState,
  handler: ProtocolWorkerHandler,
  signal: AbortSignal,
): Promise<'renew' | 'disconnected' | 'closed'> {
  const { factory, hello, options, fences, leases, active, controllers } =
    state;
  const sessionController = new AbortController();
  const sessionSignal = combinedSignal(signal, sessionController.signal);
  const session = await factory(sessionSignal);
  let heartbeatError: unknown;
  let renewalRequested = false;
  let renewalTimer: ReturnType<typeof setTimeout> | undefined;
  const heartbeatSends = new Set<Promise<void>>();
  const heartbeat = setInterval(() => {
    const pending = state
      .sendCurrent((currentHello) => ({
        heartbeat: {
          workerId: currentHello.workerId,
          workerInstanceId: currentHello.workerInstanceId,
          sessionId: currentHello.sessionId,
          availableSlots: freeSlots(state),
          draining: state.isDraining() || currentHello.draining === true,
          activeLeases: [...leases.values()],
        },
      }))
      .catch((error: unknown) => {
        heartbeatError = error;
        sessionController.abort(error);
        void Promise.resolve(session.close()).catch(() => undefined);
      });
    heartbeatSends.add(pending);
    void pending.finally(() => heartbeatSends.delete(pending));
  }, options.heartbeatIntervalMs ?? 5_000);
  const consumeSession = async () => {
    await session.send({
      hello: {
        ...hello,
        capabilities: [
          ...new Set([
            ...hello.capabilities,
            'flektor.worker.credential-renewal.v1',
          ]),
        ],
        draining: state.isDraining() || hello.draining === true,
        reconnectManifest: [...leases.values()],
      },
    });
    state.setCurrentSession(session);
    await flushPendingCompletions(state);
    options.onReady?.();
    for await (const frame of session) {
      if (sessionSignal.aborted) return;
      if ('credentialRenewal' in frame) {
        clearTimeout(renewalTimer);
        renewalTimer = undefined;
        if (frame.credentialRenewal.nextNotAfterUnixMs !== undefined) {
          renewalTimer = setTimeout(() => {
            renewalRequested = true;
            sessionController.abort(new Error('worker credential renewal'));
            void Promise.resolve(session.close()).catch(() => undefined);
          }, frame.credentialRenewal.renewAfterMs);
        }
        continue;
      }
      if ('cancel' in frame) {
        const lease = leases.get(frame.cancel.activationId);
        if (
          lease?.leaseToken === frame.cancel.leaseToken &&
          lease.fence === frame.cancel.fence
        ) {
          controllers
            .get(frame.cancel.activationId)
            ?.abort(frame.cancel.reason);
        }
        continue;
      }
      if (!('activation' in frame)) {
        if ('error' in frame) {
          throw new Error(
            `worker stream rejected the session (${frame.error.code})`,
          );
        }
        continue;
      }
      const activation = frame.activation;
      const last = fences.get(activation.activationId);
      if (last !== undefined && activation.fence < last) {
        await state.sendCurrent(() => ({
          error: {
            code: 'WORKER_STALE_STREAM',
            message: 'stale activation fence',
          },
        }));
        await state.sendCurrent((currentHello) => ({
          receipt: {
            activationId: activation.activationId,
            sessionId: currentHello.sessionId,
            leaseToken: activation.leaseToken,
            fence: activation.fence,
            accepted: false,
            error: {
              code: 'WORKER_STALE_STREAM',
              message: 'stale activation fence',
            },
          },
        }));
        continue;
      }
      const retainedLease = leases.get(activation.activationId);
      if (
        retainedLease?.leaseToken === activation.leaseToken &&
        retainedLease.fence === activation.fence
      ) {
        continue;
      }
      if (state.isDraining() || hello.draining) {
        await state.sendCurrent((currentHello) => ({
          receipt: {
            activationId: activation.activationId,
            sessionId: currentHello.sessionId,
            leaseToken: activation.leaseToken,
            fence: activation.fence,
            accepted: false,
            error: {
              code: 'WORKER_DRAINING',
              message: 'worker is draining and cannot accept new activations',
              retryable: true,
            },
          },
        }));
        continue;
      }
      if (active.size >= state.maxSlots) {
        await state.sendCurrent((currentHello) => ({
          receipt: {
            activationId: activation.activationId,
            sessionId: currentHello.sessionId,
            leaseToken: activation.leaseToken,
            fence: activation.fence,
            accepted: false,
            error: {
              code: 'WORKER_CONCURRENCY_LIMIT',
              message: 'worker concurrency limit reached',
              retryable: true,
            },
          },
        }));
        continue;
      }
      fences.set(activation.activationId, activation.fence);
      leases.set(activation.activationId, {
        activationId: activation.activationId,
        leaseToken: activation.leaseToken,
        fence: activation.fence,
      });
      const activationController = new AbortController();
      controllers.set(activation.activationId, activationController);
      const activationSignal = combinedSignal(
        signal,
        activationController.signal,
      );
      active.set(activation.activationId, Promise.resolve());
      const task = complete(activation, handler, activationSignal)
        .then(async (completion) => {
          state.pendingCompletions.set(activation.activationId, completion);
          await flushPendingCompletions(state);
        })
        .catch(() => undefined);
      active.set(activation.activationId, task);
      await state.sendCurrent((currentHello) => ({
        receipt: {
          activationId: activation.activationId,
          sessionId: currentHello.sessionId,
          leaseToken: activation.leaseToken,
          fence: activation.fence,
          accepted: true,
        },
      }));
      await state.sendCurrent(() => ({
        flowControl: { availableSlots: freeSlots(state) },
      }));
    }
  };
  let sessionError: unknown;
  try {
    await consumeSession();
  } catch (error) {
    sessionError = error;
  } finally {
    clearTimeout(renewalTimer);
    clearInterval(heartbeat);
    await Promise.all(heartbeatSends);
    await session.close();
    state.setCurrentSession(undefined);
    if (signal.aborted) {
      for (const controller of controllers.values()) controller.abort();
      await Promise.all(active.values());
    }
  }
  if (renewalRequested && !signal.aborted) return 'renew';
  if (heartbeatError !== undefined) throw heartbeatError;
  if (sessionError !== undefined) throw sessionError;
  return signal.aborted ? 'closed' : 'disconnected';
}

function complete(
  activation: WorkerActivation,
  handler: ProtocolWorkerHandler,
  signal: AbortSignal,
): Promise<PendingCompletion> {
  return handler(activation, signal).then(
    (result) => ({
      activationId: activation.activationId,
      leaseToken: activation.leaseToken,
      fence: activation.fence,
      result: isBlobRef(result)
        ? new TextEncoder().encode(JSON.stringify(result))
        : result,
    }),
    (error: unknown) => ({
      activationId: activation.activationId,
      leaseToken: activation.leaseToken,
      fence: activation.fence,
      error: activationError(error, signal.aborted),
    }),
  );
}

function activationError(error: unknown, cancelled: boolean) {
  const reported =
    !cancelled && isHostOperatorError(error)
      ? hostOperatorFailure(error.code, error.message, error.retryable)
      : undefined;
  const retryable = reported?.retryable ?? !cancelled;
  return {
    code: cancelled ? 'CONSUMER_CANCELLED' : 'NODE_FAILED',
    scope: 'engine',
    category: cancelled ? 'cancelled' : 'internal',
    pausable: false,
    phase: 'node_run',
    message: cancelled
      ? 'Worker activation was cancelled'
      : reported === undefined
        ? 'Worker handler failed; throw a HostOperatorError to report a code and a message'
        : `${reported.code}: ${reported.message}`,
    retryable,
    terminal: !retryable,
    errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
  };
}

function isBlobRef(value: Uint8Array | BlobRef): value is BlobRef {
  return !(value instanceof Uint8Array);
}

function combinedSignal(first: AbortSignal, second: AbortSignal): AbortSignal {
  const controller = new AbortController();
  const abort = (event: Event) =>
    controller.abort((event.target as AbortSignal).reason);
  if (first.aborted) controller.abort(first.reason);
  else first.addEventListener('abort', abort, { once: true });
  if (second.aborted) controller.abort(second.reason);
  else second.addEventListener('abort', abort, { once: true });
  return controller.signal;
}
