import { readFile } from 'node:fs/promises';
import { setTimeout } from 'node:timers/promises';
import {
  defineHostOperator,
  Flektor,
  HostOperatorError,
  type JsonObject,
  Workflow,
} from '@flektor-io/sdk';

// Try: --crash, --reject, or --no-courier.
const option = (name: string) => process.argv.includes(`--${name}`);
const log = (step: string, detail: string) =>
  console.log(`${step.padEnd(9)} ${detail}`);

// A step is a function of your application. Flektor decides when it runs.
const step = (
  kind: string,
  summary: string,
  run: (input: JsonObject, attempt: number) => JsonObject,
) =>
  defineHostOperator({
    kind,
    summary,
    version: '1.0.0',
    effect: 'idempotent_by_key',
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
    example: {},
    run: (input, context) => run(input as JsonObject, context.attempt),
  });

const steps = [
  step('APP.INVENTORY:RESERVE', 'Reserve stock', ({ items }) => {
    log('reserve', `${(items as JsonObject[]).length} products`);
    return { reservation: 'res-7' };
  }),
  step('APP.INVENTORY:RELEASE', 'Release stock', ({ reservation }) => {
    log('release', `${reservation}`);
    return {};
  }),
  step('APP.RISK:SCORE', 'Score the risk', ({ customer }) => {
    log('risk', `${customer} scores 12`);
    return { score: 12 };
  }),
  // A real payment sends `context.effectKey` to the provider as its idempotency
  // key. The key stays the same in every retry, so the customer pays once.
  step('APP.PAYMENT:CHARGE', 'Charge the customer', ({ total }, attempt) => {
    if (attempt < 3) {
      log('charge', `attempt ${attempt}, provider unavailable`);
      throw new HostOperatorError('APP.PAYMENT.UNAVAILABLE', true);
    }
    log('charge', `attempt ${attempt}, ${total} accepted`);
    return { receipt: 'pay-31' };
  }),
  step('APP.PAYMENT:REFUND', 'Refund the customer', ({ receipt }) => {
    log('refund', `${receipt}`);
    return {};
  }),
  step('APP.SHIPPING:CREATE', 'Create a shipment', ({ reservation }) => {
    if (option('no-courier')) {
      log('ship', 'no courier serves this address');
      throw new HostOperatorError('APP.SHIPPING.UNSERVED');
    }
    log('ship', `${reservation} leaves the warehouse`);
    return { tracking: 'trk-90' };
  }),
];

const app = await Flektor.create({
  // The `local` organization accepts these steps without an operator allow-set.
  scope: { organization: 'local', project: 'shop', environment: 'development' },
  hostOperators: steps,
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
    new URL('./workflow.yaml', import.meta.url),
    'utf8',
  );
  const registration = await app.register(Workflow.fromYAML(source));

  // The same request finds the same execution after a restart.
  const execution = await app.start(
    registration,
    {
      orderId: 'order-42',
      customer: 'ada',
      items: [
        { sku: 'monitor', quantity: 1, price: 890 },
        { sku: 'keyboard', quantity: 2, price: 120 },
      ],
    },
    { requestId: 'order-42', idempotencyKey: 'order-42' },
  );

  // The total is 1,130, so the order waits for a person. This pause stands for
  // the minutes or days that the person needs.
  await setTimeout(1_000);
  if (option('crash')) {
    log('crash', 'the process is gone');
    process.kill(process.pid, 'SIGKILL');
  }
  const approved = !option('reject');
  await app.events.publish({
    eventId: 'review-order-42',
    eventName: 'order.reviewed',
    correlationKey: 'order-42',
    payload: { approved },
  });
  log('review', approved ? 'approved' : 'rejected');

  const result = await execution.result();
  log(result.status, result.output ? JSON.stringify(result.output) : '');
} finally {
  await app.close();
}
