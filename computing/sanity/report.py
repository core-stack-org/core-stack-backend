"""Readable text for an engine report (see engine.validate_frame)."""

from typing import Any, Dict, List


def _row(entry: Dict[str, Any]) -> str:
    if "values" in entry:
        shown = ", ".join(f"{k}={v!r}" for k, v in entry["values"].items())
    else:
        shown = repr(entry.get("value"))
    return f"{entry['row']}: {shown}"


def format_report(report: Dict[str, Any], show_matches: bool = True, max_rows: int = 5) -> str:
    """
    Format a report: status line, each failure with its first failing rows
    (row id: offending value), and the columns every glob matched (so an
    over-broad glob is visible).
    """
    lines: List[str] = [
        f"{report['layer']} {report['form']}: {report['status']} "
        f"(rows={report['rows']}, checks run={len(report['results'])}, failed={len(report['errors'])})"
    ]
    for error in report["errors"]:
        lines.append(
            f"  FAIL {error['rule']} [{error['field']}] invalid={error['invalid_count']}: "
            f"{error.get('message') or ''}"
        )
        rows = error.get("invalid_rows") or []
        if rows:
            more = error["invalid_count"] - len(rows[:max_rows])
            lines.append("       " + " | ".join(_row(e) for e in rows[:max_rows])
                         + (f" | ... {more} more" if more > 0 else ""))
    if show_matches:
        for rule, entries in report["matches"].items():
            for entry, cols in entries.items():
                if any(ch in entry for ch in "*") or len(cols) != 1 or cols[0].lower() != entry.lower():
                    shown = ", ".join(cols) if cols else "(nothing)"
                    lines.append(f"  match {rule}: {entry} -> {shown}")
    return "\n".join(lines)
