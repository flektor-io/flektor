## Summary

Describe the change and the user-visible behavior.

For a change across several owners, attach the [review record](../docs/development/integration.md)
including the pinned base, head, tree, affected owners and outstanding checks.

## Change type

- [ ] Bug fix
- [ ] Feature
- [ ] Documentation or tooling
- [ ] Refactor

## Public API and contract impact

Does this change affect a published API, serialized format, digest, protocol, feature default, or generated SDK?

- [ ] No
- [ ] Yes; explain the impact and the evidence that validates the new contract.

Impact and validation:

## Validation

List the commands you ran, their results, and the number of tests. A maintainer needs `./scripts/check.sh`
before merge; CI can supply it.

- Changed owners (`./scripts/check.sh plan`):
- Commands and results:
- Checks not run, and why:
- Known limits:
- Steps to reproduce, for a bug fix:

## DCO sign-off

- [ ] Every commit includes `Signed-off-by` matching its author or committer.
