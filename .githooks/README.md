# Git hooks

Optional local hooks. Install them with `scripts/install_security_pre_push.sh`, which sets `core.hooksPath` and leaves an existing value unchanged. Remove them with `git config --local --unset core.hooksPath`.

## Owns

- `pre-push`: runs `scripts/internal/security_static.py --pre-push` before a push.

## Depends on

Python and the tools described in [scripts/README.md](../scripts/README.md).

## Does not own

CI workflows, security policy or scanner configuration; those remain under `.github/`, `security/` and `scripts/`.
