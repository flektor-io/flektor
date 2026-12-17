#!/usr/bin/env python3
"""Generate concise decision records and compatibility pointers for closed RFCs."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
RFC_ROOT = ROOT / "docs/RFC"
DECISION_ROOT = ROOT / "docs/architecture/decisions"
SOURCE_PATH = DECISION_ROOT / "records.json"
INDEX_PATH = DECISION_ROOT / "README.md"
EXCLUDED_IDS = {"DEV-00", "DEV-04", "DEV-05", "CONC-02"}
STATUS_PREFIX = re.compile(
    r"(?i)^(?:implemented|implementation complete|complete|completed|rejected|cancelled|canceled)\b"
)
COMMIT_TOKEN = re.compile(r"(?<![0-9a-f])([0-9a-f]{7,40})(?![0-9a-f])", re.IGNORECASE)
ATX_HEADING = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$")
HTML_ANCHOR = re.compile(r"<a\s+[^>]*?id=[\"']([^\"']+)[\"'][^>]*>", re.IGNORECASE)


class DecisionRecordError(ValueError):
    """Raised when a source RFC cannot be represented as a decision record."""


def _git(*arguments: str) -> str:
    result = subprocess.run(
        ["git", *arguments], cwd=ROOT, check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def _status(source: str) -> str | None:
    lines = source.splitlines()
    for index, line in enumerate(lines[:20]):
        if line.startswith("**Status:**"):
            parts = [line.removeprefix("**Status:**").strip()]
            for continuation in lines[index + 1 :]:
                if not continuation.strip():
                    break
                parts.append(continuation.strip())
            return " ".join(parts)
    return None


def _record_id(path: Path) -> str:
    name = path.stem
    if not name.startswith("RFC-"):
        raise DecisionRecordError(f"unexpected RFC filename: {path.name}")
    match = re.match(r"([A-Z]+-\d{2})\b", name.removeprefix("RFC-"))
    if match is None:
        raise DecisionRecordError(f"RFC filename has no category and number: {path.name}")
    return match[1]


def _visible_lines(lines: list[str]) -> list[str]:
    result = []
    fence: tuple[str, int] | None = None
    for line in lines:
        match = re.match(r"^\s*(`{3,}|~{3,})", line)
        if match:
            marker = match[1]
            if fence is None:
                fence = (marker[0], len(marker))
            elif marker[0] == fence[0] and len(marker) >= fence[1]:
                fence = None
            result.append("")
        elif fence is None:
            result.append(line)
        else:
            result.append("")
    return result


def legacy_anchors(source: str) -> list[str]:
    """Return the checker-compatible explicit and generated anchors in source order."""
    anchors: list[str] = []
    seen: set[str] = set()
    occurrences: dict[str, int] = {}
    for line in _visible_lines(source.splitlines()):
        for match in HTML_ANCHOR.finditer(line):
            value = match[1]
            if value not in seen:
                anchors.append(value)
                seen.add(value)
        heading = ATX_HEADING.match(line)
        if heading is None:
            continue
        text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", heading[1])
        text = re.sub(r"<[^>]+>", "", text)
        text = re.sub(r"`([^`]*)`", r"\1", text)
        text = text.casefold()
        slug = "".join(character for character in text if character.isalnum() or character in "-_ ")
        base = "-".join(slug.split())
        occurrence = occurrences.get(base, 0)
        occurrences[base] = occurrence + 1
        value = base if occurrence == 0 else f"{base}-{occurrence}"
        if value not in seen:
            anchors.append(value)
            seen.add(value)
    return anchors


def _section(source: str, names: set[str]) -> str:
    lines = source.splitlines()
    start = None
    for index, line in enumerate(lines):
        match = ATX_HEADING.match(line)
        if match and match[1].strip().casefold() in {name.casefold() for name in names}:
            start = index + 1
            break
    if start is None:
        return ""
    result = []
    for line in lines[start:]:
        if ATX_HEADING.match(line):
            break
        result.append(line)
    return "\n".join(result).strip()


def _plain_text(source: str) -> str:
    source = re.sub(r"<a\s+[^>]*?id=[\"'][^\"']+[\"'][^>]*>\s*</a>", "", source, flags=re.IGNORECASE)
    source = re.sub(r"!\[([^\]]*)\]\([^)]*\)", r"\1", source)
    source = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", source)
    source = re.sub(r"`([^`]*)`", r"\1", source)
    source = re.sub(r"(?m)^\s*[-*+]\s+", "", source)
    source = re.sub(r"(?m)^\s*\d+[.)]\s+", "", source)
    source = re.sub(r"(?m)^\s*>\s?", "", source)
    source = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("|"))
    source = re.sub(r"\s+", " ", source)
    return source.strip()


def _excerpt(source: str, limit: int = 85) -> str:
    words = _plain_text(source).split()
    if not words:
        return ""
    if len(words) <= limit:
        return " ".join(words)
    return " ".join(words[:limit]).rstrip(" ,;:") + "…"


def _first_paragraph(source: str) -> str:
    for paragraph in re.split(r"\n\s*\n", source.strip()):
        if not paragraph.strip() or paragraph.lstrip().startswith(("#", "|", "<!--")):
            continue
        cleaned = _plain_text(paragraph)
        label_only = re.fullmatch(r"\*{1,2}[^*]+:\*{1,2}", paragraph.strip())
        if cleaned and not cleaned.endswith(":") and label_only is None:
            return paragraph
    return ""


def _evidence_excerpt(source: str, status: str) -> str:
    paragraphs = re.split(r"\n\s*\n", source)
    result_pattern = re.compile(r"\b(?:passed|failed|blocked|ran|coverage|test results|validation results)\b", re.IGNORECASE)
    for paragraph in reversed(paragraphs):
        if result_pattern.search(paragraph) and not paragraph.lstrip().startswith(("#", "|")):
            excerpt = _excerpt(paragraph, 100)
            if excerpt:
                return excerpt
    return _excerpt(status, 100)


def _commit_for(path: Path, source: str) -> str:
    status = _status(source) or ""
    for candidate in COMMIT_TOKEN.findall(status):
        resolved = subprocess.run(
            ["git", "rev-parse", "--verify", f"{candidate}^{{commit}}"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if resolved.returncode == 0:
            return resolved.stdout.strip()
    return _git("log", "-1", "--format=%H", "--", path.relative_to(ROOT).as_posix())


def _eligible(path: Path, status: str | None) -> bool:
    if status is None or not STATUS_PREFIX.match(status):
        return False
    identifier = _record_id(path)
    if identifier in EXCLUDED_IDS or identifier.startswith("PERF-"):
        return False
    if re.search(
        r"\bacceptance(?: validation)?\s+(?:(?:is|remains|still)\s+)?pending\b"
        r"|\bdo not treat\b[^.\n]{0,120}\bacceptance\b[^.\n]{0,80}\bcomplete until\b",
        status,
        re.IGNORECASE,
    ):
        return False
    return not re.search(
        r"\bWP\s*\d+[^.\n]*(?:remains? gated|remains? open|not implemented)\b",
        status,
        re.IGNORECASE,
    )


def eligible_ids() -> set[str]:
    return {
        _record_id(path)
        for path in sorted(RFC_ROOT.glob("RFC-*.md"))
        if _eligible(path, _status(path.read_text(encoding="utf-8")))
    }


def extract_record(path: Path, source: str) -> dict[str, object]:
    status = _status(source)
    if status is None or not _eligible(path, status):
        raise DecisionRecordError(f"RFC is not eligible for a decision record: {path.relative_to(ROOT)}")
    title_match = re.match(r"^#\s+RFC\s+[^:]+:\s*(.+)$", source, re.MULTILINE)
    if title_match is None:
        raise DecisionRecordError(f"missing RFC title in {path.relative_to(ROOT)}")
    summary = _section(source, {"Summary", "Context", "Problem"})
    design = _section(source, {"Decided design", "Decision", "Decision and design", "Outcome"})
    if not design:
        design = _section(source, {"Implementation record", "Implementation notes"})
    consequences = _section(
        source,
        {"Consequences", "Compatibility and performance impact", "Compatibility", "Risks and mitigations"},
    )
    outcome = "Cancelled" if status.casefold().startswith(("cancelled", "canceled")) else (
        "Rejected" if status.casefold().startswith("rejected") else "Implemented"
    )
    return {
        "id": _record_id(path),
        "title": title_match[1].strip(),
        "status": status,
        "outcome": outcome,
        "source": path.relative_to(ROOT).as_posix(),
        "commit": _commit_for(path, source),
        "context": _excerpt(_first_paragraph(summary) or status, 80),
        "decision": _excerpt(design, 105) or _excerpt(status, 105),
        "evidence": _evidence_excerpt(source, status),
        "consequences": _excerpt(consequences or "No additional compatibility consequence is recorded in the RFC.", 75),
        "legacyAnchors": legacy_anchors(source),
    }


def collect_records() -> list[dict[str, object]]:
    records = []
    for path in sorted(RFC_ROOT.glob("RFC-*.md")):
        source = path.read_text(encoding="utf-8")
        if _eligible(path, _status(source)):
            records.append(extract_record(path, source))
    return records


def _load_records() -> list[dict[str, object]]:
    try:
        data = json.loads(SOURCE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise DecisionRecordError(f"cannot read {SOURCE_PATH.relative_to(ROOT)}: {error}") from error
    if data.get("formatVersion") != 1 or not isinstance(data.get("records"), list):
        raise DecisionRecordError("decision record source must use formatVersion 1 and a records array")
    return data["records"]


def _record_path(record: dict[str, object]) -> Path:
    return DECISION_ROOT / f"{record['source'].removeprefix('docs/RFC/RFC-')}"


def render_record(record: dict[str, object]) -> str:
    source_path = str(record["source"])
    source_name = Path(source_path).name
    record_filename = source_name.removeprefix("RFC-")
    return "\n".join(
        [
            f"# {record['id']}: {record['title']}",
            "",
            f"**Outcome:** {record['outcome']}.",
            "",
            f"**Context:** {record['context']}",
            "",
            f"**Decision:** {record['decision']}",
            "",
            f"**Evidence:** {record['evidence']}",
            "",
            f"**Consequences:** {record['consequences']}",
            "",
            f"**Source:** [`{source_path}`](../../RFC/{source_name}). **Related commit:** [\"{str(record['commit'])[:12]}\"](https://github.com/flektor-io/flektor/commit/{record['commit']}).",
            "",
        ]
    )


def render_pointer(record: dict[str, object]) -> str:
    filename = Path(str(record["source"])).name
    target = Path(filename.removeprefix("RFC-")).with_suffix(".md").as_posix()
    lines = [
        f"# RFC {record['id']}: {record['title']}",
        "",
        f"**Status:** {record['status']}",
        "",
        f"This closed RFC is summarized in the [decision record](../architecture/decisions/{target}). The full proposal and implementation history remain available in Git history.",
        "",
        "## Preserved legacy anchors",
        "",
        "These anchors keep existing links to this RFC path working.",
        "",
    ]
    lines.extend(f'<a id="{anchor}"></a>' for anchor in record["legacyAnchors"])
    return "\n".join(lines) + "\n"


def render_index(records: list[dict[str, object]]) -> str:
    lines = [
        "# Decision records",
        "",
        "This index is generated by `python3 scripts/internal/generate_decision_records.py --write`; do not edit it directly.",
        "The records summarize closed RFCs. Each former RFC path remains as a pointer and keeps its legacy heading anchors.",
        "`records.json` is the reviewed source for these concise records; extend it with `--add` when another eligible RFC closes.",
        "",
        "| RFC | Outcome | Record | Related commit |",
        "| --- | --- | --- | --- |",
    ]
    for record in records:
        filename = Path(str(record["source"])).name.removeprefix("RFC-")
        lines.append(
            f"| {record['id']} | {record['outcome']} | [{record['title']}]({filename}) | [`{str(record['commit'])[:12]}`](https://github.com/flektor-io/flektor/commit/{record['commit']}) |"
        )
    return "\n".join(lines) + "\n"


def outputs(records: list[dict[str, object]]) -> dict[Path, str]:
    generated = {INDEX_PATH: render_index(records)}
    for record in records:
        generated[_record_path(record)] = render_record(record)
        generated[ROOT / str(record["source"])] = render_pointer(record)
    return generated


def stale_record_paths(records: list[dict[str, object]]) -> list[Path]:
    expected = {_record_path(record) for record in records}
    return sorted(
        path
        for path in DECISION_ROOT.glob("*.md")
        if path != INDEX_PATH and path not in expected
    )


def initialize() -> int:
    if SOURCE_PATH.exists():
        raise DecisionRecordError(f"{SOURCE_PATH.relative_to(ROOT)} already exists; refusing to replace the source inventory")
    records = collect_records()
    if not records:
        raise DecisionRecordError("no closed RFCs matched the decision record policy")
    SOURCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    SOURCE_PATH.write_text(
        json.dumps({"formatVersion": 1, "records": records}, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(f"Initialized {SOURCE_PATH.relative_to(ROOT)} with {len(records)} decision records.")
    return 0


def add_new_records() -> int:
    records = _load_records()
    known = {str(record["id"]) for record in records}
    additions = []
    for path in sorted(RFC_ROOT.glob("RFC-*.md")):
        source = path.read_text(encoding="utf-8")
        if not _eligible(path, _status(source)):
            continue
        identifier = _record_id(path)
        if identifier in known:
            continue
        if "## Preserved legacy anchors" in source:
            raise DecisionRecordError(f"missing source data for existing pointer {path.relative_to(ROOT)}")
        additions.append(extract_record(path, source))
    records.extend(additions)
    records.sort(key=lambda record: str(record["id"]))
    SOURCE_PATH.write_text(
        json.dumps({"formatVersion": 1, "records": records}, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(f"Added {len(additions)} closed RFC decision record(s).")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--initialize", action="store_true", help="extract decision record inputs from full RFCs")
    modes.add_argument("--add", action="store_true", help="append newly closed RFCs to the decision record source")
    modes.add_argument("--write", action="store_true", help="write decision records and RFC pointers")
    modes.add_argument("--check", action="store_true", help="check generated decision records and pointers")
    arguments = parser.parse_args()
    try:
        if arguments.initialize:
            return initialize()
        if arguments.add:
            return add_new_records()
        records = _load_records()
        generated = outputs(records)
        if arguments.write:
            for path in stale_record_paths(records):
                path.unlink()
            for path, contents in generated.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents, encoding="utf-8")
            print(f"Wrote {len(records)} decision records and preserved {sum(len(record['legacyAnchors']) for record in records)} legacy anchors.")
            return 0
        recorded_ids = {str(record["id"]) for record in records}
        missing_ids = sorted(eligible_ids() - recorded_ids)
        extra_ids = sorted(recorded_ids - eligible_ids())
        if missing_ids or extra_ids:
            print(
                f"decision record source does not match closed RFC inventory; missing={missing_ids}, extra={extra_ids}. Run `python3 scripts/internal/generate_decision_records.py --add` for newly closed RFCs.",
                file=sys.stderr,
            )
            return 1
        stale = [path for path, contents in generated.items() if not path.exists() or path.read_text(encoding="utf-8") != contents]
        stale.extend(stale_record_paths(records))
        if stale:
            for path in stale:
                print(f"stale generated decision file: {path.relative_to(ROOT)}", file=sys.stderr)
            print("Repair with: python3 scripts/internal/generate_decision_records.py --write", file=sys.stderr)
            return 1
        print(f"Decision records are current ({len(records)} records).")
        return 0
    except DecisionRecordError as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
