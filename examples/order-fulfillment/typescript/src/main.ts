// A shop order: reserve stock, wait for approval, charge and ship.
//
// Try: --reject, --no-courier or --crash.
import { readFile } from 'node:fs/promises';
import { setTimeout } from 'node:timers/promises';
import { defineHostOperator, Flektor, Workflow } from '@flektor-io/sdk';
import type { Order } from './domain.ts';
import {
  chargeCustomer,
  createShipment,
  hasFlag,
  log,
  refundCustomer,
  releaseStock,
  reserveStock,
  scoreRisk,
} from './operations.ts';

const order: Order = {
  orderId: 'order-42',
  customer: 'ada',
  items: [
    { sku: 'monitor', quantity: 1, price: 890 },
    { sku: 'keyboard', quantity: 2, price: 120 },
  ],
};

const app = await Flektor.create({
  scope: { organization: 'local', project: 'shop', environment: 'development' },
  hostOperators: [
    defineHostOperator({
      kind: 'APP.INVENTORY:RESERVE',
      effect: 'idempotent_by_key',
      run: reserveStock,
    }),
    defineHostOperator({
      kind: 'APP.INVENTORY:RELEASE',
      effect: 'idempotent_by_key',
      run: releaseStock,
    }),
    defineHostOperator({
      kind: 'APP.RISK:SCORE',
      effect: 'idempotent_by_key',
      run: scoreRisk,
    }),
    defineHostOperator({
      kind: 'APP.PAYMENT:CHARGE',
      effect: 'idempotent_by_key',
      run: chargeCustomer,
    }),
    defineHostOperator({
      kind: 'APP.PAYMENT:REFUND',
      effect: 'idempotent_by_key',
      run: refundCustomer,
    }),
    defineHostOperator({
      kind: 'APP.SHIPPING:CREATE',
      effect: 'idempotent_by_key',
      run: createShipment,
    }),
  ],
  durability: process.env.FLEKTOR_DATABASE_URL
    ? {
        backend: 'postgres',
        connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
        schema: 'flektor',
      }
    : { backend: 'stateless' },
});

try {
  const source = await readFile(
    new URL('../../workflow.yaml', import.meta.url),
    'utf8',
  );
  const registration = await app.register(Workflow.fromYAML(source));

  // The same request finds the same execution after a restart.
  const execution = await app.start(registration, order, {
    requestId: order.orderId,
    idempotencyKey: order.orderId,
  });

  // The total is 1,130, so the order waits for a person. This pause stands for
  // the minutes or days that the person needs.
  await setTimeout(1_000);

  if (hasFlag('--crash')) {
    log('crash', 'the process is gone');
    process.kill(process.pid, 'SIGKILL');
  }

  const approved = !hasFlag('--reject');

  await app.events.publish({
    eventId: 'review-order-42',
    eventName: 'order.reviewed',
    correlationKey: order.orderId,
    payload: { approved },
  });
  log('review', approved ? 'approved' : 'rejected');

  const result = await execution.result();
  log(result.status, JSON.stringify(result.output ?? {}));
} finally {
  await app.close();
}
