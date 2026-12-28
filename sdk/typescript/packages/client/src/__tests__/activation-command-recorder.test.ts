import { expect, test } from 'bun:test';
import {
  ActivationCommandRecorder,
  PendingCodeCall,
} from '../activation-command-recorder.js';

test('rejects invalid state keys and content types', async () => {
  // Arrange
  const recorder = new ActivationCommandRecorder({
    replayCommands: [],
    invocationId: 'invocation-1',
    notifications: [],
  });

  // Act
  const invalidKey = recorder.record(42 as unknown as string, null);
  const invalidContentType = recorder.record(
    'state',
    null,
    42 as unknown as string,
  );

  // Assert
  await expect(invalidKey).rejects.toThrow('Code state key must be non-empty');
  await expect(invalidContentType).rejects.toThrow(
    'Code state content type must be non-empty',
  );
});

test('records stable Code run boundaries and suspends until completion', async () => {
  // Arrange
  const recorder = new ActivationCommandRecorder({
    replayCommands: [],
    invocationId: 'invocation-1',
    notifications: [],
  });

  // Act
  const result = recorder.run('charge-card');

  // Assert
  expect(recorder.recordedCommands()).toEqual([
    {
      index: 0,
      name: 'Run',
      boundaryId: null,
      payload: {
        command: 'run',
        name: 'charge-card',
        completion_id: 1,
        effect_id:
          'effect:90471a73b6ac992676e7c0c0ba1dd76fea7395a8398336cba9de193243af37ea',
      },
      requiredCapabilities: [],
    },
  ]);
  await expect(result.wait()).rejects.toBeInstanceOf(PendingCodeCall);
  expect(recorder.suspensionRequested()).toBe(true);
});

test('replays a Code sleep completion from the engine notification', async () => {
  // Arrange
  const recorder = new ActivationCommandRecorder({
    replayCommands: [
      {
        index: 0,
        name: 'Sleep',
        boundaryId: null,
        payload: {
          command: 'sleep',
          duration_ms: 5_000,
          completion_id: 1,
          name: 'pause',
        },
        requiredCapabilities: [],
      },
    ],
    invocationId: 'invocation-1',
    notifications: [{ completionId: 1, result: { type: 'void' } }],
  });

  // Act
  const result = recorder.sleep(5_000, 'pause');

  // Assert
  expect(await result.wait()).toBeNull();
  recorder.validateReplayComplete();
  expect(recorder.recordedCommands()).toHaveLength(0);
});

test('records an awakeable and promise completion in engine command form', async () => {
  // Arrange
  const recorder = new ActivationCommandRecorder({
    replayCommands: [],
    invocationId: 'invocation-1',
    notifications: [],
  });

  // Act
  const token = recorder.promiseCreateAwakeable('approval', 60_000);
  await expect(token.wait()).rejects.toBeInstanceOf(PendingCodeCall);
  await recorder.promiseComplete('approval', {
    kind: 'value',
    value: { approved: true },
  });

  // Assert
  expect(recorder.recordedCommands()).toEqual([
    {
      index: 0,
      name: 'CreateAwakeable',
      boundaryId: null,
      payload: {
        command: 'create_awakeable',
        name: 'approval',
        ttl_ms: 60_000,
        completion_id: 1,
      },
      requiredCapabilities: [],
    },
    {
      index: 1,
      name: 'CompletePromise',
      boundaryId: null,
      payload: {
        command: 'complete_promise',
        name: 'approval',
        value: {
          type: 'value',
          bytes: Array.from(new TextEncoder().encode('{"approved":true}')),
          content_type: 'application/json',
        },
      },
      requiredCapabilities: [],
    },
  ]);
});

test('replays a resolved Code promise from the engine notification', async () => {
  // Arrange
  const bytes = Array.from(new TextEncoder().encode('{"approved":true}'));
  const recorder = new ActivationCommandRecorder({
    replayCommands: [
      {
        index: 0,
        name: 'GetPromise',
        boundaryId: null,
        payload: {
          command: 'get_promise',
          name: 'approval',
          completion_id: 1,
        },
        requiredCapabilities: [],
      },
    ],
    invocationId: 'invocation-1',
    notifications: [
      {
        completionId: 1,
        result: { type: 'value', bytes, contentType: 'application/json' },
      },
    ],
  });

  // Act
  const result = recorder.promiseGet<{ approved: boolean }>('approval');

  // Assert
  expect(await result.wait()).toEqual({ approved: true });
  recorder.validateReplayComplete();
  expect(recorder.recordedCommands()).toHaveLength(0);
});
