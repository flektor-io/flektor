import { Flektor } from '@flektor-io/sdk';

const requiredEnvironment = (key: string): string => {
  const value = process.env[key];
  if (!value) throw new Error(`${key} is required`);
  return value;
};

const app = await Flektor.connect({
  endpoint: requiredEnvironment('FLEKTOR_ENDPOINT'),
  token: requiredEnvironment('FLEKTOR_TOKEN'),
});

try {
  const execution = {
    executionId: requiredEnvironment('FLEKTOR_EXECUTION_ID'),
    runId: requiredEnvironment('FLEKTOR_RUN_ID'),
  };
  const update = await app.executions.update(execution, 'setStatus', {
    status: 'approved',
  });
  const query = await app.executions.query<Record<string, never>, string>(
    execution,
    'status',
    {},
  );
  const result = await app.executions.updateResult<string>(
    execution,
    update.updateId,
  );
  const signal = await app.executions.signal(execution, 'approve', {
    source: 'typescript-example',
  });
  if (
    query.payload !== 'approved' ||
    result.output !== 'approved' ||
    !signal.accepted
  ) {
    throw new Error('workflow message response did not match the example');
  }
  console.log(`messages example passed at revision ${query.observedRevision}`);
} finally {
  await app.close();
}
