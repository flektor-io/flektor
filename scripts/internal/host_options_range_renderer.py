"""Render TypeScript HostOptions numeric constraints from the schema."""

from __future__ import annotations

import json


class HostOptionsRangeRenderer:
    def _render_ranges(self) -> list[str]:
        ranges = self._ranges()
        if not ranges:
            return []
        lines = [f"export const {name}_{suffix} = {value} as const;" for name, value, suffix in ranges]
        lines.extend([
            "",
            "export type HostOptionsRangeConstraint = {",
            "  readonly path: string;",
            "  readonly minimum?: number;",
            "  readonly maximum?: number;",
            "  readonly integer: boolean;",
            "};",
            "",
            "export const HOST_OPTIONS_RANGE_CONSTRAINTS: readonly HostOptionsRangeConstraint[] = [",
        ])
        for constraint in self._range_constraints():
            fields = [f"path: {json.dumps(constraint['path'])}"]
            fields.extend(
                f"{key}: {str(constraint[key]).lower() if isinstance(constraint[key], bool) else constraint[key]}"
                for key in ("minimum", "maximum", "integer")
                if key in constraint
            )
            lines.append(f"  {{ {', '.join(fields)} }},")
        lines.append("];")
        return lines
