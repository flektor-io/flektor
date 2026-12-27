#!/usr/bin/env python3
"""Reject assistant attribution in branches, identities, commit messages and pull requests."""

from __future__ import annotations

import re


BRANCH_TYPES = ("feat", "fix", "docs", "refactor", "perf", "test", "ci", "build", "chore", "rfc")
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
