#!/usr/bin/env python3
"""Reject assistant attribution in branches, identities, commit messages and pull requests."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping


BRANCH_TYPES = ("feat", "fix", "docs", "refactor", "perf", "test", "ci", "build", "chore", "rfc")
MAINTENANCE_BOTS = frozenset({"dependabot[bot]"})
# Branch names of pull requests opened before this instant are noted, not reported.
BRANCH_CUTOVER = "2026-12-28T00:00:00Z"
BRANCH = re.compile(rf"(?:{'|'.join(BRANCH_TYPES)})/[a-z0-9]+(?:-[a-z0-9]+)*")

# Known assistant identities. Vendor words alone are not attribution, and "Claude" alone is a
# person's name: it is rejected only with a model or product suffix or an assistant address.
ASSISTANT_NAME = re.compile(
    r"claude[ -](?:code|opus|sonnet|haiku|fable)(?:[ -][0-9]+(?:\.[0-9]+)*)?(?: \(.*\))?"
    r"|claude\[bot\]|(?:openai )?codex|chatgpt(?:-codex-connector)?(?:\[bot\])?"
    r"|(?:github )?copilot|copilot-swe-agent(?:\[bot\])?|cursor ?agent|devin ai"
    r"|devin-ai-integration(?:\[bot\])?|aider(?: \(.*\))?|gemini(?:-code-assist)?(?:\[bot\])?",
    re.IGNORECASE,
)
ASSISTANT_EMAIL = re.compile(
    r"(?:noreply|claude)@anthropic\.com|(?:noreply|codex)@openai\.com|cursoragent@cursor\.com"
    r"|aider@aider\.chat"
    r"|(?:[0-9]+\+)?(?:claude|copilot|chatgpt-codex-connector|devin-ai-integration"
    r"|gemini-code-assist)(?:\[bot\])?@users\.noreply\.github\.com",
    re.IGNORECASE,
)
ASSISTANT_LOGIN = re.compile(
    r"(?:claude|codex|copilot|copilot-swe-agent|chatgpt-codex-connector|devin-ai-integration"
    r"|cursoragent|gemini-code-assist)(?:\[bot\])?",
    re.IGNORECASE,
)

_PRODUCTS = r"(?:claude|codex|chatgpt|github copilot|copilot|cursor|devin|aider|gemini)"
_CREDIT_TRAILER = re.compile(
    r"\s*(?:co-authored-by|signed-off-by|assisted-by|generated-by|authored-by)\s*:\s*"
    r"(?P<name>[^<]*?)\s*(?:<(?P<email>[^<>]*)>)?\s*",
    re.IGNORECASE,
)
_SESSION = re.compile(
    r"\s*claude-session\s*:|.*https?://claude\.ai/code/(?:session_|project/)", re.IGNORECASE
)
# A promotional footer starts its line, possibly after an emoji or Markdown emphasis.
_FOOTER = re.compile(
    rf"[\W_]*(?:generated|created|written|authored|made) (?:with|by|using) \[?{_PRODUCTS}\b",
    re.IGNORECASE,
)
_BRANDED_SLUG = re.compile(
    rf"(?:claude|codex|chatgpt|copilot|cursor|devin|aider|gemini)(?:-|$)"
    r"|.*(?:generated-by|made-with|co-authored)"
)


def is_assistant(name: str, email: str) -> bool:
    return bool(ASSISTANT_NAME.fullmatch(name.strip()) or ASSISTANT_EMAIL.fullmatch(email.strip()))


def branch_errors(branch: str) -> list[str]:
    if not BRANCH.fullmatch(branch):
        return [f"name the branch type/slug, with a type of {', '.join(BRANCH_TYPES)}"]
    if _BRANDED_SLUG.match(branch.partition("/")[2]):
        return ["name the branch after the change, not after an assistant"]
    return []


def identity_errors(role: str, name: str, email: str) -> list[str]:
    if is_assistant(name, email):
        return [f"the {role} is an assistant; configure the identity of the responsible person"]
    return []


def commit_errors(commits: Iterable[Any]) -> list[str]:
    """Check the author, committer and message of each commit read by the DCO checker."""
    errors = []
    for commit in commits:
        label = f"commit {commit.sha[:12]}"
        errors += identity_errors(f"author of {label}", commit.author_name, commit.author_email)
        errors += identity_errors(
            f"committer of {label}", commit.committer_name, commit.committer_email)
        errors += text_errors(f"message of {label}", commit.message)
    return errors


def pull_request_errors(event: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    """Check the branch, actor, title and body of a `pull_request` event.

    Returns findings and notes. Every field comes from the fork or its author, so it is data only.
    """
    pull_request = event["pull_request"]
    branch = str(pull_request["head"]["ref"])
    login = str(pull_request["user"]["login"])
    errors, notes = [], []
    if _is_maintenance_bot(pull_request):
        notes.append("verified maintenance bot: the branch name rule does not apply")
    elif str(pull_request.get("created_at", "")) < BRANCH_CUTOVER:
        notes.extend(f"opened before the cutover, so only noted: {error}"
                     for error in branch_errors(branch))
    else:
        errors += branch_errors(branch)
    if ASSISTANT_LOGIN.fullmatch(login):
        errors.append("an assistant account opened the pull request; use the responsible person's account")
    errors += text_errors("pull request title", str(pull_request.get("title") or ""))
    errors += text_errors("pull request body", str(pull_request.get("body") or ""))
    return errors, notes


def _is_maintenance_bot(pull_request: Mapping[str, Any]) -> bool:
    # GitHub sets the account type and login, and only the bot can push to this repository under
    # them. A display name, commit author or branch prefix alone grants nothing.
    head, base = pull_request["head"], pull_request["base"]
    return (
        pull_request["user"]["type"] == "Bot"
        and pull_request["user"]["login"] in MAINTENANCE_BOTS
        and (head.get("repo") or {}).get("full_name") == base["repo"]["full_name"]
    )


def text_errors(surface: str, text: str) -> list[str]:
    """Find assistant credits in a commit message or in a pull request title or body.

    Quotes and fenced blocks are skipped, so a diagnostic can cite one. Messages never repeat
    the matched line, which can carry a private address.
    """
    errors = []
    fenced = False
    for number, line in enumerate(text.splitlines(), start=1):
        if line.lstrip().startswith("```"):
            fenced = not fenced
            continue
        if fenced or line.lstrip().startswith(">"):
            continue
        credit = _CREDIT_TRAILER.fullmatch(line)
        if credit and is_assistant(credit.group("name"), credit.group("email") or ""):
            errors.append(f"{surface} line {number} credits an assistant in a trailer; remove it")
        elif _SESSION.match(line):
            errors.append(f"{surface} line {number} links an assistant session; remove it")
        elif _FOOTER.match(line):
            errors.append(f"{surface} line {number} is a generated-by footer; remove it")
    return errors
