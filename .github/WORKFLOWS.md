# GitHub workflows and repository configuration

## Owns

Continuous integration, release workflows, and repository templates.

## Depends on

Repository scripts and documented release policy.

## Does not own

Application behavior or local developer settings.

The scheduled [devcontainer workflow](workflows/devcontainer.yml) builds the pinned local
development image and runs its environment and stable checks.
