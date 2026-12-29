import { Flektor, Workflow } from '@flektor-io/sdk';
import { estimateDelivery } from './connector.ts';

const workflow = Workflow.fromYAML(`
apiVersion: "1.0.0"
workflow:
  id: "delivery-estimate"
  entry: ["estimate"]
nodes:
  - id: "estimate"
    operation: "APP.SHIPPING:ESTIMATE_DELIVERY"
    input: { city: "@event.city" }
edges: []
`);

const app = await Flektor.create({
  scope: {
    organization: 'local',
    project: 'shop',
    environment: 'development',
  },
  hostOperators: [estimateDelivery],
});

try {
  const registration = await app.register(workflow);
  const execution = await app.start(registration, { city: 'Madrid' });
  await execution.result();
} finally {
  await app.close();
}
