import { timingSafeEqual } from 'node:crypto';

export function matchesPortBridgeToken(
  presentedToken: string | undefined,
  expectedToken: Buffer,
): boolean {
  const presented = Buffer.from(presentedToken ?? '', 'utf8');
  return (
    presented.length === expectedToken.length &&
    timingSafeEqual(presented, expectedToken)
  );
}
