import hashlib
import json
import os
import socket
import struct
from pathlib import Path
from typing import Any, Dict

MAX_CONTROL_SIZE = 64 * 1024          # 64 KiB
MAX_FILE_SIZE = 10 * 1024 * 1024      # 10 MiB
CHUNK_SIZE = 64 * 1024


class ProtocolError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """TCP byte akışından tam olarak num_bytes kadar veri okur (kısmi okumaları yönetir)."""
    chunks = []
    remaining = num_bytes
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("Bağlantı beklenen veri tamamlanmadan kapandı.")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_json_message(sock: socket.socket, payload: Dict[str, Any]) -> None:
    """4-byte unsigned big-endian uzunluk + UTF-8 JSON gönderir."""
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if len(raw) > MAX_CONTROL_SIZE:
        raise ProtocolError(
            "MESSAGE_TOO_LARGE",
            f"Kontrol mesajı {MAX_CONTROL_SIZE} bayt sınırını aşıyor."
        )
    header = struct.pack("!I", len(raw))
    sock.sendall(header + raw)


def recv_json_message(sock: socket.socket) -> Dict[str, Any]:
    """4-byte uzunluk önekli UTF-8 JSON mesajını okur ve ayrıştırır."""
    length_bytes = recv_exact(sock, 4)
    (length,) = struct.unpack("!I", length_bytes)
    if length == 0 or length > MAX_CONTROL_SIZE:
        raise ProtocolError(
            "INVALID_FRAME_LENGTH",
            f"Geçersiz kontrol mesajı boyutu: {length} (izin verilen: 1..{MAX_CONTROL_SIZE})."
        )
    raw = recv_exact(sock, length)
    try:
        text = raw.decode("utf-8")
        obj = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("INVALID_JSON", f"Bozuk JSON kontrol mesajı: {exc}") from exc

    if not isinstance(obj, dict):
        raise ProtocolError("INVALID_MESSAGE", "Kontrol mesajı bir JSON nesnesi olmalıdır.")
    return obj


def validate_filename(filename: Any, expected_extension: str) -> None:
    """Basename kurallarını ve uzantı eşleşmesini (case-insensitive) doğrular."""
    if not isinstance(filename, str):
        raise ProtocolError("INVALID_FILENAME", "Dosya adı metin (string) olmalıdır.")

    encoded = filename.encode("utf-8")
    if not (1 <= len(encoded) <= 255):
        raise ProtocolError("INVALID_FILENAME", "Dosya adı 1-255 UTF-8 bayt uzunluğunda olmalıdır.")

    if filename in (".", ".."):
        raise ProtocolError("INVALID_FILENAME", "Dosya adı '.' veya '..' olamaz.")

    if "/" in filename or "\\" in filename or "\x00" in filename:
        raise ProtocolError("INVALID_FILENAME", "Dosya adı yol ayırıcı (/, \\) içeremez.")

    _, ext = os.path.splitext(filename)
    if ext.lower() != expected_extension.lower():
        raise ProtocolError(
            "UNSUPPORTED_EXTENSION",
            f"Beklenen uzantı '{expected_extension}', gelen dosya: '{filename}'."
        )


def is_valid_sha256(digest: Any) -> bool:
    return (
        isinstance(digest, str)
        and len(digest) == 64
        and all(ch in "0123456789abcdef" for ch in digest)
    )


def compute_file_sha256(file_path: Path) -> str:
    hasher = hashlib.sha256()
    with file_path.open("rb") as f:
        while True:
            chunk = f.read(CHUNK_SIZE)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()