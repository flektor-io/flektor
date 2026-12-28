// An expense waits for a manager. Meanwhile, the application asks for its
// status, marks it as "in review" and finally approves it.
//
// Messages that change an execution need PostgreSQL: set FLEKTOR_DATABASE_URL.
import { readFile } from 'node:fs/promises';
import { setTimeout } from 'node:timers/promises';
import { type ExecutionHandle, Flektor, Workflow } from '@flektor-io/sdk';

type Expense = { expenseId: string; employee: string; amount: number };

type Review = { status: string; reviewer: string };

const app = await Flektor.create({
  scope: {
    organization: 'acme',
    project: 'expenses',
    environment: 'development',
  },
  durability: {
    backend: 'postgres',
    connection: { type: 'secret_ref', ref: 'env:FLEKTOR_DATABASE_URL' },
    schema: 'flektor',
  },
});

const printStatus = async (expense: ExecutionHandle) => {
  const { payload } = await expense.query<Record<string, never>, string>(
    'status',
    {},
  );
  console.log(`status: ${payload}`);
};

// The expense is processed in the background, so ask until it has a status to report.
const printFirstStatus = async (expense: ExecutionHandle) => {
  const deadline = Date.now() + 10_000;

  while (true) {
    try {
      return await printStatus(expense);
    } catch (error) {
      if (Date.now() > deadline) throw error;
      await setTimeout(100);
    }
  }
};

try {
  const source = await readFile(
    new URL('../../workflow.yaml', import.meta.url),
    'utf8',
  );
  const registration = await app.register(Workflow.fromYAML(source));

  const expense: Expense = {
    expenseId: 'expense-7',
    employee: 'ada',
    amount: 320,
  };
  const execution = await app.start(registration, expense);

  await printFirstStatus(execution);

  const review: Review = { status: 'in review', reviewer: 'grace' };
  await execution.update('startReview', review);
  await printStatus(execution);

  await execution.signal('approve', {
    approvedBy: review.reviewer,
  });

  const result = await execution.result();
  console.log(result.status, JSON.stringify(result.output ?? {}));
} finally {
  await app.close();
}
