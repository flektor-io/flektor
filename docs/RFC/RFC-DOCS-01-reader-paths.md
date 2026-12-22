# RFC DOCS-01 · Organize documentation around reader tasks

**Proposed · P1 · Documentation and contributor experience**

## Context and problem

Flektor has library consumers, extension authors, operators and engine contributors.
[The main README](../../README.md) leads to quickstarts. [The documentation index](../README.md)
already groups goals. [Feature references](../features/README.md) contain detailed
capabilities, while [the contributor path](../development/contributor-path.md) explains
repository work. Readers should be able to reach a runnable task before learning internal
module structure. Contributors still need precise source ownership.

## Starting point and prerequisites

**First task** — Test four journeys from the root README.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).
- Use the tested mode and recovery matrix from [DEPLOY-04](RFC-DEPLOY-04-execution-matrix.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Record the current link path and stumbling points for running an order, adding an
   operation, deploying with recovery and finding the planner owner. Test both rendered
   Markdown and repository navigation. Preserve existing links before moving pages.
2. Create a short entry map for getting started, learning concepts, solving tasks,
   deploying, looking up APIs and contributing. Give each destination one owner and
   canonical page. Use links for deeper detail. Keep feature identifiers available in
   reference pages so existing engineering evidence remains traceable.
3. Write a ten-minute architecture overview using one order. Show SDK, Host, Runtime,
   Core, provider and storage responsibilities, then trace the result back. Include
   a textual equivalent for every diagram. Link the [glossary](../reference/glossary.md)
   for lease, fence, journal, replay and scope. Use the deployment matrix for choices.
4. Add task paths for HTTP, retry, idempotency, human approval and stuck executions.
   Start by linking verified material. Do not advertise tutorials that do not exist.

## Acceptance criteria

Give a fresh reader the four tasks without repository context. Record clicks, completion,
wrong turns and unanswered questions. Target a relevant starting page within three
links from the root for each. Check keyboard navigation, descriptive link text and
working prior URLs. Keep any unrun usability study explicitly pending.

## Scope and rollback

Change navigation before relocating sources. Preserve old entry points or redirects
and restore the previous map if tasks become harder to locate. Avoid duplicating the
technical inventory or replacing detailed contributor references.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
