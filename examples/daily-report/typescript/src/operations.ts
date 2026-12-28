// The business of the report. Each function is one step of the workflow.
import type { Delivery, NoInput, SalesSummary } from './domain.ts';

export const summarizeSales = (_: NoInput): SalesSummary => {
  console.log('summarizing the sales of yesterday');

  return { orders: 18, revenue: 4_250 };
};

export const sendReport = ({ orders, revenue }: SalesSummary): Delivery => {
  console.log(
    `sent to sales@example.com: ${orders} orders, ${revenue} in revenue`,
  );

  return { sentTo: 'sales@example.com' };
};
