from pathlib import Path
from typing import Any, Dict


def run(input_path: Path) -> Dict[str, Any]:
    from processors import ProcessingError

    try:
        text = input_path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise ProcessingError("INVALID_UTF8", f"Metin dosyası geçerli UTF-8 değil: {exc}") from exc
    except OSError as exc:
        raise ProcessingError("IO_ERROR", f"Dosya okunamadı: {exc}") from exc

    return {
        "character_count": len(text),
        "word_count": len(text.split()),
        "line_count": len(text.splitlines()),
    }