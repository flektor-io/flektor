#!/usr/bin/env python3
"""Prepare, validate and publish one reviewed Flektor contribution."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from check_commit_messages import CommitLinter
from check_dco import DcoChecker
from commit_history import GitCommit
from contribution_policy import (
    ASSISTANT_LOGIN,
    branch_errors,
    commit_errors,
    identity_errors,
    text_errors,
)


MAIN = "refs/remotes/origin/main"
IDENTITY = re.compile(r"(.*) <([^<>]*)> [0-9]+ [+-][0-9]{4}")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def run(*args: str) -> None:
    subprocess.run(args, check=True)


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True).rstrip("\n")


def require_none(errors: list[str]) -> None:
    require(not errors, "\n".join(errors))


def clean() -> None:
    require(not git("status", "--porcelain", "--untracked-files=all"),
            "Use a clean worktree. Leave unrelated changes in their original worktree.")


def remote_tip(branch: str) -> str:
    result = git("ls-remote", "--heads", "origin", f"refs/heads/{branch}")
    return result.partition("\t")[0]


def start(branch: str) -> None:
    if "/" not in branch:
        slug = re.sub(r"[^a-z0-9]+", "-", branch.lower()).strip("-") or "short-description"
        raise ValueError(f"Name the branch type/slug, for example start fix/{slug}")
    require_none(branch_errors(branch))
    clean()
    run("git", "fetch", "--prune", "origin")
    require(not remote_tip(branch), "This task branch already exists on origin.")
    base = git("rev-parse", "--verify", MAIN)
    run("git", "switch", "--no-track", "-c", branch, base)
    run("git", "config", "--local", f"branch.{branch}.flektorBase", base)
    print(f"Started {branch} at {base}")


def current() -> tuple[str, str, str]:
    branch = git("branch", "--show-current")
    require(not branch_errors(branch),
            "Run start first. Only type/slug task branches are eligible. To keep unpublished work "
            "of an old branch and its recorded base, rename it with git branch -m <old> <type/slug>.")
    base = git("config", "--local", "--default", "", "--get", f"branch.{branch}.flektorBase")
    require(bool(base), "Only a local branch created by start can be published.")
    head = git("rev-parse", "HEAD")
    run("git", "merge-base", "--is-ancestor", base, head)
    run("git", "merge-base", "--is-ancestor", base, MAIN)
    require(not git("rev-list", "--merges", f"{base}..{head}"), "Unexpected merge on task branch.")
    return branch, base, head


def verify_history(base: str, head: str) -> None:
    dco = DcoChecker(Path.cwd())
    valid = dco.check(base, head)
    require(valid, dco.report())
    linter = CommitLinter(Path.cwd())
    errors = linter.violations(base, head)
    require(not errors, linter.report(errors))
    verify_attribution(base, head)
    run("git", "diff", "--check", base, head)


def verify_attribution(base: str, head: str) -> None:
    require_none(commit_errors(DcoChecker(Path.cwd()).commits(base, head)))


def verify_identity() -> None:
    errors = []
    for role in ("AUTHOR", "COMMITTER"):
        match = IDENTITY.fullmatch(git("var", f"GIT_{role}_IDENT"))
        require(match is not None, "Configure your own Git identity first.")
        errors += identity_errors(role.lower(), match.group(1), match.group(2))
    require_none(errors)


def validate(suite: list[str]) -> None:
    run("git", "diff", "--check", "HEAD")
    run(os.environ.get("FLEKTOR_CONTRIBUTE_BASH", "bash"), "./scripts/check.sh", *suite)


def checked_tip(branch: str, head: str) -> None:
    tip = git("config", "--local", "--default", "", "--get", f"branch.{branch}.flektorValidated")
    require(tip == head, "Unexpected local commit. Only a validated submit can be published.")


def candidate_tree(head: str, paths: list[str]) -> str:
    require(not git("diff", "--cached", "--name-only"), "The index already contains changes.")
    modified = git("diff", "--no-renames", "--name-only", "-z", "HEAD")
    new = git("ls-files", "--others", "--exclude-standard", "-z")
    changed = set((modified + new).split("\0")) - {""}
    require(bool(paths) and changed == set(paths),
            "Pass every changed file by exact repository-relative name after --. Check git status.")
    # Snapshot Git's normalized contents without disturbing the contributor's index on test failure.
    with tempfile.TemporaryDirectory() as directory:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(directory) / "index"))
        subprocess.run(["git", "read-tree", head], env=env, check=True)
        subprocess.run(["git", "--literal-pathspecs", "add", "--", *paths], env=env, check=True)
        return subprocess.check_output(["git", "write-tree"], env=env, text=True).strip()


def submit(message: str, suite: list[str], paths: list[str]) -> None:
    branch, base, head = current()
    require(not suite or suite[0] in {"auto", "stable", "all", "affected", "docs", "scripts"},
            "Choose auto, stable, all, affected, docs or scripts for submission.")
    suite = suite or ["auto"]
    require(len(message.splitlines()) == 1 and message == message.strip(), "Use one subject line.")
    linter = CommitLinter(Path.cwd())
    errors = linter._commit_violations(GitCommit(head, 0, (), message))
    require(not errors, linter.report(errors))
    for key in ("user.name", "user.email"):
        require(bool(git("config", "--get", key).strip()), "Configure your own Git identity first.")
    require(not any(f"GIT_{role}_{field}" in os.environ
                    for role in ("AUTHOR", "COMMITTER") for field in ("NAME", "EMAIL")),
            "Remove Git identity overrides before signing off.")
    verify_identity()
    require_none(text_errors("commit message", message))
    verify_history(base, head)
    if head != base:
        checked_tip(branch, head)
    tree = candidate_tree(head, paths)
    validate(suite + ["--reuse"] if suite == ["auto"] else suite)
    require(current() == (branch, base, head), "Branch changed during validation.")
    require(candidate_tree(head, paths) == tree, "Changes during validation. Review and retry.")
    run("git", "--literal-pathspecs", "add", "--", *paths)
    run("git", "diff", "--cached", "--check")
    run("git", "diff", "--cached", "--stat")
    require(git("write-tree") == tree, "Staged contents differ from the validated tree.")
    run("git", "commit", "-s", "-m", message)
    require(git("rev-parse", "HEAD^{tree}") == tree and git("rev-parse", "HEAD^") == head,
            "Commit contents changed. Inspect before push.")
    try:
        verify_attribution(head, "HEAD")
    except ValueError as error:
        # The commit is local and was created above, so undoing it keeps the files and loses nothing.
        run("git", "reset", "-q", head)
        raise ValueError(f"{error}\nThe new commit was undone and your files are kept. "
                         "Check your Git hooks and submit again.") from error
    run("git", "config", "--local", f"branch.{branch}.flektorValidated", git("rev-parse", "HEAD"))
    push()


def push() -> None:
    clean()
    run("git", "fetch", "--prune", "origin")
    branch, base, head = current()
    require(base != head, "No contribution to publish.")
    checked_tip(branch, head)
    verify_history(base, head)
    require(len(git("remote", "get-url", "--push", "--all", "origin").splitlines()) == 1,
            "Expected one push destination for origin.")
    require(git("remote", "get-url", "--push", "origin") == git("remote", "get-url", "origin"),
            "Fetch and push destinations differ. Verify origin.")
    require(current() == (branch, base, head), "Branch changed before push.")
    run("git", "push", "--no-follow-tags", "--recurse-submodules=no", "-u", "origin",
        f"refs/heads/{branch}:refs/heads/{branch}")
    require(remote_tip(branch) == head, "Remote branch does not match the checked commit.")
    print(f"Published {branch} at {head}")


def verify_account() -> None:
    account = json.loads(subprocess.check_output(["gh", "api", "user"], text=True))
    login = str(account.get("login", ""))
    require(account.get("type") == "User" and not ASSISTANT_LOGIN.fullmatch(login),
            "The active gh account is not a person's account. Keep the body file as a local draft "
            "and let the responsible person open the pull request.")
    expected = git("config", "--default", "", "--get", "flektor.githubAccount")
    require(not expected or login.lower() == expected.lower(),
            "The active gh account differs from flektor.githubAccount. Run gh auth switch.")


def draft_pull_request() -> None:
    """Write an editable description from the whole branch and its evidence. Publish nothing."""
    _, base, head = current()
    require(base != head, "No contribution to describe.")
    verify_history(base, head)
    target = Path(git("rev-parse", "--git-path", "flektor-pr-draft.md")).resolve()
    require(not target.exists(),
            f"A draft exists at {target}. Publish it with pr <file>, or delete it to prepare another.")
    target.write_text(draft_body(base, head), encoding="utf-8")
    print(f"Draft written to {target}. Edit it, then run ./scripts/contribute.sh pr {target}")


def draft_body(base: str, head: str) -> str:
    changes = git("log", "--reverse", "--format=- %s", f"{base}..{head}")
    paths = git("diff", "--name-only", "--no-renames", base, head).splitlines()
    evidence = ["No receipt. List the commands you ran, their results and test counts."]
    receipt_path = Path("target/evidence/auto.json")
    if receipt_path.is_file():
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        parent = git("rev-list", "--parents", "-n", "1", head).split()[1:]
        current_evidence = (
            not receipt.get("stale")
            and receipt["content_tree"] == git("rev-parse", f"{head}^{{tree}}")
            and (receipt["head"] == head or parent == [receipt["head"]])
        )
        if current_evidence:
            evidence = [
                f"- `{item['command']}`: {item['outcome']}"
                + (f", {item['tests']} tests" if item["runs_tests"] else "")
                for item in receipt["commands"]
            ]
            evidence.append(f"- Checked tree: `{receipt['content_tree']}`")
        else:
            evidence = ["The last receipt is stale. Run ./scripts/contribute.sh check again."]
    template = Path(".github/PULL_REQUEST_TEMPLATE.md").read_text(encoding="utf-8")
    sections = {
        "## Summary": [changes, "", "Changed paths:", ""] + [f"- `{path}`" for path in paths],
        "## Validation": [f"Head: `{head}`", "", *evidence, "- CI for this SHA: pending"],
    }
    lines = []
    for line in template.splitlines():
        lines.append(line)
        if line in sections:
            lines += ["", *sections[line]]
    return "\n".join(lines) + "\n"


def open_pull_request(branch: str, base: str, head: str, body: Path) -> None:
    require(body.is_file() and bool(body.read_text(encoding="utf-8").strip()),
            "Supply a completed PR template.")
    verify_history(base, head)
    title = git("log", "-1", "--format=%s")
    require_none(text_errors("pull request title", title)
                 + text_errors("pull request body", body.read_text(encoding="utf-8")))
    verify_account()
    run("gh", "pr", "create", "--base", "main", "--head", branch,
        "--title", title, "--body-file", str(body))


def main() -> None:
    os.chdir(Path(__file__).resolve().parents[2])
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("start", help="create type/slug from origin/main").add_argument("branch")
    commands.add_parser("status", help="show current branch and changes")
    commands.add_parser("validate", help="run a check.sh suite").add_argument("suite", nargs=argparse.REMAINDER)
    commands.add_parser("check", help="select and run the checks of this branch")
    publish = commands.add_parser("submit", help="validate, sign off, commit and push")
    publish.add_argument("message")
    publish.add_argument("suite", nargs=argparse.REMAINDER, metavar="[suite ...] -- file ...")
    commands.add_parser("push", help="retry publication of a checked local commit")
    commands.add_parser(
        "pr", help="prepare a draft, or open a PR with a completed one").add_argument(
            "body", type=Path, nargs="?")
    commands.add_parser("monitor", help="watch the PR checks")
    args = sys.argv[1:]
    paths = []
    if args[:1] == ["submit"] and "--" in args:
        split = args.index("--")
        args, paths = args[:split], args[split + 1:]
    options = parser.parse_args(args)
    if options.action == "start":
        start(options.branch)
    elif options.action == "status":
        run("git", "status", "--short", "--branch")
    elif options.action == "validate":
        validate(options.suite)
    elif options.action == "check":
        validate(["auto"])
    elif options.action == "pr" and options.body is None:
        draft_pull_request()
    elif options.action == "submit":
        require(bool(paths), "Separate the check suite and explicit file names with --.")
        submit(options.message, options.suite, paths)
    elif options.action == "push":
        push()
    else:
        branch, base, head = current()
        checked_tip(branch, head)
        require(base != head and remote_tip(branch) == head, "Publish the current commit first.")
        if options.action == "pr":
            open_pull_request(branch, base, head, options.body)
        else:
            run("gh", "pr", "checks", branch, "--watch", "--fail-fast")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Contribution stopped. {error}")
