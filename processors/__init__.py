from pathlib import Path
from typing import Any, Callable, Dict, List

from processors import csv_summary, text_report


class ProcessingError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


OPERATION_REGISTRY: Dict[str, Dict[str, Any]] = {
    "text_report": {
        "name": "text_report",
        "extension": ".txt",
        "description": "Text file statistics",
        "report_filename": "text_report.json",
        "handler": text_report.run,
    },
    "csv_summary": {
        "name": "csv_summary",
        "extension": ".csv",
        "description": "CSV column summary",
        "report_filename": "csv_summary.json",
        "handler": csv_summary.run,
    },
}


def list_operations() -> List[Dict[str, str]]:
    return [
        {
            "name": spec["name"],
            "extension": spec["extension"],
            "description": spec["description"],
        }
        for spec in OPERATION_REGISTRY.values()
    ]


def get_operation_spec(name: str) -> Dict[str, Any]:
    if name not in OPERATION_REGISTRY:
        raise ProcessingError("UNKNOWN_OPERATION", f"Desteklenmeyen işlem: '{name}'.")
    return OPERATION_REGISTRY[name]


def dispatch_operation(name: str, input_path: Path) -> Dict[str, Any]:
    spec = get_operation_spec(name)
    handler: Callable[[Path], Dict[str, Any]] = spec["handler"]
    return handler(input_path)