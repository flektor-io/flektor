export type Signup = { userId: string; email: string };

export type VerificationRequest = { email: string };

export type Email = { sentTo: string };

export type Account = { userId: string };

export type AccountStatus = { status: 'active' | 'expired' };
