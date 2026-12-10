"""JSON/result report persistence for acceptance runs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict


def write_reports(report: Dict[str, Any], output_path: Path) -> Dict[str, Path]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False),
        encoding="utf-8",
    )
    result = {
        "passed": report["passed"],
        "quick": report.get("quick", False),
        "gates": report["gates"],
        "metrics": report["metrics"],
        "report": str(output_path.resolve()),
        "generated_at": report["generated_at"],
    }
    result_path = output_path.with_name("result.json")
    result_path.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return {"report": output_path, "result": result_path}
