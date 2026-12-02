"""Readable text for an engine report (see engine.validate_frame)."""

from typing import Any, Dict, List


def format_report(report: Dict[str, Any], show_matches: bool = True, max_ids: int = 3) -> str:
    """
    Format a report: status line, each failure with sample row ids, and the
    columns every glob matched (so an over-broad glob is visible).
    """
    lines: List[str] = [
        f"{report['layer']} {report['form']}: {report['status']} "
        f"(rows={report['rows']}, checks run={len(report['results'])}, failed={len(report['errors'])})"
    ]
    for error in report["errors"]:
        ids = error.get("invalid_uids") or []
        sample = f" rows e.g. {ids[:max_ids]}" if ids else ""
        lines.append(
            f"  FAIL {error['rule']} [{error['field']}] invalid={error['invalid_count']}: "
            f"{error.get('message') or ''}{sample}"
        )
    if show_matches:
        for rule, entries in report["matches"].items():
            for entry, cols in entries.items():
                if any(ch in entry for ch in "*") or len(cols) != 1 or cols[0].lower() != entry.lower():
                    shown = ", ".join(cols) if cols else "(nothing)"
                    lines.append(f"  match {rule}: {entry} -> {shown}")
    return "\n".join(lines)
