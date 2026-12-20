import { expect, test } from 'bun:test';
import { unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createPortCallContext } from '@flektor-io/contracts';
import { FileJobQueue } from '../queue.js';

test('file queue delivers, retries and acknowledges jobs', async () => {
  const path = join(tmpdir(), `flektor-queue-${crypto.randomUUID()}.json`);
  const queue = new FileJobQueue({ path });
  const context = createPortCallContext();
  try {
    await queue.enqueue(context, {
      id: 'job-1',
      queue: 'orders',
      payload: { id: 1 },
    });
    const [delivery] = await queue.receiveBatch(context, 1);
    expect(delivery?.job.payload).toEqual({ id: 1 });
    const deliveryContext = {
      ...context,
      deliveryId: delivery?.deliveryId ?? '',
    };
    await delivery?.control.retry(deliveryContext, new Error('retry'), 0);
    const [retried] = await queue.receiveBatch(context, 1);
    await retried?.control.ack({
      ...context,
      deliveryId: retried?.deliveryId ?? '',
    });
    expect(await queue.receiveBatch(context, 1)).toEqual([]);
  } finally {
    await unlink(path).catch(() => undefined);
  }
});
