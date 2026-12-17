import { readFile } from 'node:fs/promises';
import { Flektor, Workflow } from '@flektor-io/sdk';

const source = await readFile(new URL('../workflow.yaml', import.meta.url), 'utf8');
const workflow = Workflow.fromYAML(source);
const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'quickstart',
    environment: 'development',
  },
});

try {
  const registration = await app.register(workflow);
  const result = await app.run(registration, { orderId: 42 });
  console.log(JSON.stringify(result.output));
} finally {
  await app.close();
}
