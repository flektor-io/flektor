// A new user receives a link. The account is activated if the click arrives in
// time, and expires if it does not.
//
// Try: --ignore-email.
import { readFile } from 'node:fs/promises';
import { setTimeout } from 'node:timers/promises';
import { defineHostOperator, Flektor, Workflow } from '@flektor-io/sdk';
import type { Signup } from './domain.ts';
import {
  activateAccount,
  expireAccount,
  sendVerification,
} from './operations.ts';

const app = await Flektor.create({
  scope: {
    organization: 'local',
    project: 'signup',
    environment: 'development',
  },
  hostOperators: [
    defineHostOperator({
      kind: 'APP.EMAIL:SEND_VERIFICATION',
      effect: 'idempotent_by_key',
      run: sendVerification,
    }),
    defineHostOperator({
      kind: 'APP.ACCOUNT:ACTIVATE',
      effect: 'idempotent_by_key',
      run: activateAccount,
    }),
    defineHostOperator({
      kind: 'APP.ACCOUNT:EXPIRE',
      effect: 'idempotent_by_key',
      run: expireAccount,
    }),
  ],
});

try {
  const source = await readFile(
    new URL('../../workflow.yaml', import.meta.url),
    'utf8',
  );
  const registration = await app.register(Workflow.fromYAML(source));

  const signup: Signup = { userId: 'user-9', email: 'ada@example.com' };
  const execution = await app.start(registration, signup);

  // The time that the user takes to open the email and click the link.
  await setTimeout(1_000);

  if (!process.argv.includes('--ignore-email')) {
    await app.events.publish({
      eventId: 'verified-user-9',
      eventName: 'email.verified',
      correlationKey: signup.userId,
    });
  }

  const result = await execution.result();
  console.log(`signup ${result.status}`);
} finally {
  await app.close();
}
