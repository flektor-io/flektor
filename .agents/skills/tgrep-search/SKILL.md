---
name: tgrep-search
description: Use tgrep for broad or repeated code searches in large local repositories, with bounded output and ripgrep fallback.
---

# Tgrep Search

Use this skill when a task requires discovering code across multiple directories or repeating searches in a local repository.

## Search workflow

- Check once with `command -v tgrep`. If it is unavailable, use `rg`.
- Prefer `tgrep` for broad or repeated searches when an index or server is available.
- Put option flags before the pattern and paths, for example `tgrep -F -l -- "pattern" .`.
- Use `-F` for literal strings and omit it for regular expressions.
- Start with `-l` to identify candidate files, then read only the relevant files.
- Narrow searches with explicit directories, `-g` globs, or `-t` file types.
- Bound context with `-m` and `-C` instead of returning an unbounded full-repository result.
- Use `--stats` when diagnosing query planning or measuring search latency, not by default.

## Index and correctness

- Check `tgrep status .` before relying on an existing index for a long analysis.
- Prefer an existing server or index. If repeated broad searches justify building one, use `tgrep index .` or `tgrep serve .` and keep the generated index outside tracked files; use `--index-path` when the default location is not ignored.
- Do not modify `.gitignore` only to support this skill.
- Keep the repository's default ignore behavior. Use `rg` when the task explicitly needs hidden, ignored, binary, encoding-sensitive, raw-byte, or single-file search behavior.
- After a branch switch or bulk filesystem change, recheck the index or fall back to `rg` if results may be stale.
- Treat search output as file discovery. Inspect the matching source before drawing conclusions.
