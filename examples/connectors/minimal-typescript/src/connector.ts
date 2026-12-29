// The connector: the operations that a workflow can call.
import { defineHostOperator } from '@flektor-io/sdk';

type Destination = { city: string };

export const estimateDelivery = defineHostOperator({
  kind: 'APP.SHIPPING:ESTIMATE_DELIVERY',
  summary: 'Says when an order arrives in a city.',
  effect: 'idempotent',
  inputSchema: {
    type: 'object',
    properties: { city: { type: 'string' } },
    required: ['city'],
  },
  outputSchema: {
    type: 'object',
    properties: { message: { type: 'string' } },
    required: ['message'],
  },
  example: { city: 'Madrid' },
  run: ({ city }: Destination) => {
    const days = city === 'Madrid' ? 'tomorrow' : 'in three days';
    const message = `Your order arrives in ${city} ${days}.`;
    console.log(message);

    return { message };
  },
});
