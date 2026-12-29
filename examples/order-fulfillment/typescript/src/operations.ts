// The business of the shop. Each function is one step of the workflow.
import { type HostOperatorContext, HostOperatorError } from '@flektor-io/sdk';
import type {
  Charge,
  Done,
  Payment,
  Reservation,
  Risk,
  RiskRequest,
  Shipment,
  StockRequest,
} from './domain.ts';

export const hasFlag = (flag: string) => process.argv.includes(flag);

export const log = (step: string, detail: string) =>
  console.log(`${step.padEnd(9)} ${detail}`);

export const reserveStock = ({ items }: StockRequest): Reservation => {
  log('reserve', `${items.length} products`);

  return { reservation: 'res-7' };
};

export const releaseStock = ({ reservation }: Reservation): Done => {
  log('release', reservation);

  return {};
};

export const scoreRisk = ({ customer }: RiskRequest): Risk => {
  log('risk', `${customer} scores 12`);

  return { score: 12 };
};

/**
 * A real provider receives `context.effectKey`. The key stays the same in every
 * retry, so the customer pays once.
 */
export const chargeCustomer = (
  { total }: Charge,
  { attempt }: HostOperatorContext,
): Payment => {
  if (attempt < 3) {
    log('charge', `attempt ${attempt}, provider unavailable`);

    throw new HostOperatorError(
      'APP.PAYMENT.UNAVAILABLE',
      'the provider is unavailable',
      { retryable: true },
    );
  }

  log('charge', `attempt ${attempt}, ${total} accepted`);

  return { receipt: 'pay-31' };
};

export const refundCustomer = ({ receipt }: Payment): Done => {
  log('refund', receipt);

  return {};
};

export const createShipment = ({ reservation }: Reservation): Shipment => {
  if (hasFlag('--no-courier')) {
    log('ship', 'no courier serves this address');

    throw new HostOperatorError(
      'APP.SHIPPING.UNSERVED',
      'no courier serves this address',
    );
  }

  log('ship', `${reservation} leaves the warehouse`);

  return { tracking: 'trk-90' };
};
