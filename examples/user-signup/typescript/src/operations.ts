// The business of the signup. Each function is one step of the workflow.
import type {
  Account,
  AccountStatus,
  Email,
  VerificationRequest,
} from './domain.ts';

export const sendVerification = ({ email }: VerificationRequest): Email => {
  console.log(`verification link sent to ${email}`);

  return { sentTo: email };
};

export const activateAccount = ({ userId }: Account): AccountStatus => {
  console.log(`account ${userId} activated`);

  return { status: 'active' };
};

export const expireAccount = ({ userId }: Account): AccountStatus => {
  console.log(`account ${userId} expired, nobody clicked the link`);

  return { status: 'expired' };
};
