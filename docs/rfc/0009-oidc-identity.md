# RFC 0009: OIDC caller identity

- **Status:** Draft. Added for completeness; the owner did not ask for it
- **Target:** 0.1.3, to be confirmed
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md)

## Summary

`infrastructure/identity/oidc` is composed only by the `flektor-server` profile. A Host that an SDK
starts, and that serves callers over the network, cannot verify tokens of an identity provider.

## Proposal

Add an `identity` section with the fields of the server profile (`issuer`, `jwksUrl`, `caFile`) and
`callers` with scope grants. The Host builds `OidcIdentityVerifier` for the control listener. The
audience stays the control protocol. A non-loopback listener without a verifier or a token is
refused, as today.

## Testing

Key rotation, expired token, wrong audience, unknown subject, provider outage with cached keys, and
end to end from both SDKs.

## Open questions

- Does an embedded Host need this, or is `flektor-server` the only supported network entry point? In
  the second case, close this RFC.
