import argparse
import hashlib
import logging
import os
import socket
import socketserver
import threading
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, Optional, Tuple

from flask import Flask, jsonify, request, send_from_directory
from werkzeug.exceptions import HTTPException

from logger_util import log_event, setup_logger
from processors import OPERATION_REGISTRY, list_operations
from protocol import (
    CHUNK_SIZE,
    MAX_FILE_SIZE,
    ProtocolError,
    compute_file_sha256,
    is_valid_sha256,
    recv_json_message,
    send_json_message,
    validate_filename,
)
from ws_monitor import WebSocketMonitorServer

BASE_DIR = Path(__file__).resolve().parent


class JobRegistry:
    def __init__(self, data_dir: Path, logger: logging.Logger):
        self.data_dir = data_dir.resolve()
        self.logger = logger
        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}
        self._recent_events: Deque[Dict[str, Any]] = deque(maxlen=50)
        self.ws_server: Optional[WebSocketMonitorServer] = None

    def _counts_locked(self) -> Dict[str, int]:
        active = 0
        completed = 0
        failed = 0
        for job in self._jobs.values():
            st = job["status"]
            if st in ("WAITING_FOR_UPLOAD", "READY", "PROCESSING"):
                active += 1
            elif st == "COMPLETED":
                completed += 1
            elif st == "FAILED":
                failed += 1
        return {"active": active, "completed": completed, "failed": failed}

    def get_ws_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "type": "snapshot",
                "counts": self._counts_locked(),
                "events": list(self._recent_events),
            }

    def emit_event(self, event_type: str, job_id: Optional[str], status: Optional[str], detail: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        with self._lock:
            counts = self._counts_locked()
            event_obj = {
                "timestamp": ts,
                "event": event_type,
                "job_id": job_id,
                "status": status,
                "detail": detail,
            }
            self._recent_events.append(event_obj)

        if self.ws_server:
            self.ws_server.broadcast({
                "type": "event",
                "counts": counts,
                "event": event_obj,
            })

    def create_job(self, operation: str, filename: str) -> Dict[str, Any]:
        job_id = uuid.uuid4().hex[:12]
        job_dir = self.data_dir / "jobs" / job_id
        job_dir.mkdir(parents=True, exist_ok=True)

        job = {
            "job_id": job_id,
            "operation": operation,
            "filename": filename,
            "status": "WAITING_FOR_UPLOAD",
            "error": None,
            "result": None,
            "report_filename": None,
            "uploading": False,
        }
        with self._lock:
            self._jobs[job_id] = job

        log_event(
            self.logger,
            "JOB_CREATED",
            f"operation={operation} filename={filename}",
            job_id=job_id,
        )
        self.emit_event("JOB_CREATED", job_id, "WAITING_FOR_UPLOAD", f"{operation} ({filename})")
        return dict(job)

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            job = self._jobs.get(job_id)
            return dict(job) if job else None

    def begin_upload(self, job_id: str, filename: str) -> Tuple[Optional[Dict[str, Any]], Optional[Tuple[str, str]]]:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return None, ("JOB_NOT_FOUND", f"İş bulunamadı: {job_id}")
            if job["status"] != "WAITING_FOR_UPLOAD":
                return None, (
                    "INVALID_JOB_STATE",
                    f"Dosya yalnızca WAITING_FOR_UPLOAD durumunda yüklenebilir (mevcut: {job['status']}).",
                )
            if job["uploading"]:
                return None, ("UPLOAD_IN_PROGRESS", "Bu iş için başka bir yükleme devam ediyor.")
            if job["filename"] != filename:
                return None, (
                    "FILENAME_MISMATCH",
                    f"Yüklenen dosya adı '{filename}', kayıtlı dosya adı '{job['filename']}' ile eşleşmiyor.",
                )
            job["uploading"] = True
            return dict(job), None

    def finish_upload_success(self, job_id: str) -> None:
        with self._lock:
            job = self._jobs[job_id]
            job["uploading"] = False
            job["status"] = "READY"
        log_event(self.logger, "UPLOAD_ACCEPTED", "Dosya boyutu ve SHA-256 doğrulandı.", job_id=job_id)
        self.emit_event("UPLOAD_ACCEPTED", job_id, "READY", "Dosya yüklendi ve doğrulandı.")

    def finish_upload_failure(self, job_id: str, event_name: str, reason: str) -> None:
        with self._lock:
            if job_id in self._jobs:
                self._jobs[job_id]["uploading"] = False
                # Durum WAITING_FOR_UPLOAD olarak kalır
        log_event(self.logger, event_name, "Yükleme başarısız; kısmi dosya temizlendi.", job_id=job_id, error=reason, level=logging.WARNING)
        self.emit_event(event_name, job_id, "WAITING_FOR_UPLOAD", reason)

    def mark_processing(self, job_id: str) -> Tuple[Optional[Dict[str, Any]], Optional[Tuple[int, str, str, Optional[str]]]]:
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return None, (404, "JOB_NOT_FOUND", f"İş bulunamadı: {job_id}", None)
            if job["status"] != "READY":
                return None, (
                    409,
                    "JOB_NOT_READY",
                    f"İş yalnızca READY durumunda çalıştırılabilir (mevcut: {job['status']}).",
                    job["status"],
                )
            job["status"] = "PROCESSING"
            snapshot = dict(job)

        log_event(self.logger, "PROCESSING_STARTED", f"operation={snapshot['operation']}", job_id=job_id)
        self.emit_event("PROCESSING_STARTED", job_id, "PROCESSING", f"RPC worker başlatıldı ({snapshot['operation']}).")
        return snapshot, None

    def mark_completed(self, job_id: str, result: Dict[str, Any], report_filename: str) -> None:
        with self._lock:
            job = self._jobs[job_id]
            job["status"] = "COMPLETED"
            job["result"] = result
            job["report_filename"] = report_filename
            job["error"] = None
        log_event(self.logger, "PROCESSING_COMPLETED", f"report={report_filename}", job_id=job_id)
        self.emit_event("PROCESSING_COMPLETED", job_id, "COMPLETED", f"Rapor hazır: {report_filename}")

    def mark_failed(self, job_id: str, code: str, message: str) -> None:
        with self._lock:
            job = self._jobs[job_id]
            job["status"] = "FAILED"
            job["error"] = {"code": code, "message": message}
        log_event(self.logger, "PROCESSING_FAILED", "RPC işlemi başarısız.", job_id=job_id, error=f"{code}: {message}", level=logging.ERROR)
        self.emit_event("PROCESSING_FAILED", job_id, "FAILED", f"{code}: {message}")


# ---------------- TCP Dosya Transfer Sunucusu (Port 5001) ---------------- #

class FileTransferServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, handler_cls, registry: JobRegistry):
        self.registry = registry
        super().__init__(server_address, handler_cls)


class FileTransferHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        self.request.settimeout(30.0)
        client_addr = f"{self.client_address[0]}:{self.client_address[1]}"
        try:
            header = recv_json_message(self.request)
            action = header.get("action")
            if action == "UPLOAD":
                self._handle_upload(header, client_addr)
            elif action == "DOWNLOAD":
                self._handle_download(header, client_addr)
            else:
                self._send_error("INVALID_ACTION", "Desteklenen action değerleri: UPLOAD, DOWNLOAD.")
        except ProtocolError as exc:
            log_event(
                self.server.registry.logger,
                "TRANSFER_PROTOCOL_ERROR",
                f"from={client_addr}",
                error=f"{exc.code}: {exc.message}",
                level=logging.WARNING,
            )
            self._send_error(exc.code, exc.message)
        except (ConnectionError, OSError) as exc:
            log_event(
                self.server.registry.logger,
                "TRANSFER_CLIENT_DISCONNECTED",
                f"from={client_addr}",
                error=str(exc),
                level=logging.WARNING,
            )
        except Exception as exc:
            log_event(
                self.server.registry.logger,
                "TRANSFER_SERVER_ERROR",
                f"from={client_addr}",
                error=str(exc),
                level=logging.ERROR,
            )
            self._send_error("SERVER_ERROR", "Dosya transfer servisinde beklenmeyen hata.")

    def _handle_upload(self, header: Dict[str, Any], client_addr: str) -> None:
        registry: JobRegistry = self.server.registry
        job_id = header.get("job_id")
        filename = header.get("filename")
        size = header.get("size")
        expected_sha = header.get("sha256")

        if not isinstance(job_id, str) or not isinstance(filename, str):
            self._send_error("INVALID_UPLOAD_HEADER", "job_id ve filename metin olmalıdır.")
            return

        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            log_event(registry.logger, "UPLOAD_REJECTED", f"from={client_addr}", job_id=job_id, error="Invalid size", level=logging.WARNING)
            self._send_error("INVALID_SIZE", "size negatif olmayan bir tam sayı olmalıdır.")
            return

        if size > MAX_FILE_SIZE:
            log_event(
                registry.logger,
                "UPLOAD_REJECTED",
                f"from={client_addr} size={size}",
                job_id=job_id,
                error="File exceeds 10 MiB limit",
                level=logging.WARNING,
            )
            self._send_error("FILE_TOO_LARGE", f"Dosya boyutu maksimum {MAX_FILE_SIZE} bayt (10 MiB) olabilir.")
            return

        if not is_valid_sha256(expected_sha):
            log_event(registry.logger, "UPLOAD_REJECTED", f"from={client_addr}", job_id=job_id, error="Invalid SHA-256 format", level=logging.WARNING)
            self._send_error("INVALID_SHA256", "sha256 64 karakterli küçük harf hex olmalıdır.")
            return

        job, err = registry.begin_upload(job_id, filename)
        if err:
            code, msg = err
            log_event(registry.logger, "UPLOAD_REJECTED", f"from={client_addr}", job_id=job_id, error=f"{code}: {msg}", level=logging.WARNING)
            self._send_error(code, msg)
            return

        job_dir = registry.data_dir / "jobs" / job_id
        job_dir.mkdir(parents=True, exist_ok=True)
        final_path = job_dir / filename
        part_path = job_dir / f".{filename}.part"

        hasher = hashlib.sha256()
        remaining = size

        try:
            with part_path.open("wb") as f:
                while remaining > 0:
                    chunk = self.request.recv(min(CHUNK_SIZE, remaining))
                    if not chunk:
                        raise ConnectionError(f"İstemci bağlantıyı kesti ({size - remaining}/{size} bayt alındı).")
                    f.write(chunk)
                    hasher.update(chunk)
                    remaining -= len(chunk)
        except (ConnectionError, OSError) as exc:
            part_path.unlink(missing_ok=True)
            registry.finish_upload_failure(job_id, "UPLOAD_INTERRUPTED", str(exc))
            return

        actual_sha = hasher.hexdigest()
        if actual_sha != expected_sha:
            part_path.unlink(missing_ok=True)
            msg = f"SHA-256 uyuşmuyor (beklenen={expected_sha}, hesaplanan={actual_sha})."
            registry.finish_upload_failure(job_id, "UPLOAD_REJECTED", msg)
            self._send_error("HASH_MISMATCH", msg)
            return

        os.replace(part_path, final_path)
        registry.finish_upload_success(job_id)
        send_json_message(self.request, {"ok": True, "job_id": job_id, "status": "READY"})

    def _handle_download(self, header: Dict[str, Any], client_addr: str) -> None:
        registry: JobRegistry = self.server.registry
        job_id = header.get("job_id")
        report_filename = header.get("report_filename")

        if not isinstance(job_id, str) or not isinstance(report_filename, str):
            self._send_error("INVALID_DOWNLOAD_HEADER", "job_id ve report_filename zorunludur.")
            return

        job = registry.get_job(job_id)
        if not job:
            self._send_error("JOB_NOT_FOUND", f"İş bulunamadı: {job_id}")
            return

        if job["status"] != "COMPLETED" or job["report_filename"] != report_filename:
            self._send_error("REPORT_NOT_AVAILABLE", "İstenen rapor henüz hazır değil veya bulunamadı.")
            return

        report_path = (registry.data_dir / "jobs" / job_id / report_filename).resolve()
        job_dir = (registry.data_dir / "jobs" / job_id).resolve()
        try:
            report_path.relative_to(job_dir)
        except ValueError:
            self._send_error("INVALID_PATH", "Geçersiz rapor yolu.")
            return

        if not report_path.is_file():
            self._send_error("REPORT_MISSING", "Rapor dosyası diskte bulunamadı.")
            return

        size = report_path.stat().st_size
        digest = compute_file_sha256(report_path)

        send_json_message(
            self.request,
            {"ok": True, "filename": report_filename, "size": size, "sha256": digest},
        )
        with report_path.open("rb") as f:
            while True:
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    break
                self.request.sendall(chunk)

        log_event(
            registry.logger,
            "REPORT_DOWNLOADED",
            f"to={client_addr} filename={report_filename} size={size}",
            job_id=job_id,
        )

    def _send_error(self, code: str, message: str) -> None:
        try:
            send_json_message(
                self.request,
                {"ok": False, "error": {"code": code, "message": message}},
            )
        except OSError:
            pass


# ---------------- RPC İstemci Çağrısı (Arka Plan İş Parçacığı) ---------------- #

def run_job_via_rpc(registry: JobRegistry, job: Dict[str, Any], rpc_host: str, rpc_port: int) -> None:
    job_id = job["job_id"]
    request_id = uuid.uuid4().hex
    rpc_request = {
        "request_id": request_id,
        "job_id": job_id,
        "operation": job["operation"],
        "input_file": f"jobs/{job_id}/{job['filename']}",
    }

    try:
        with socket.create_connection((rpc_host, rpc_port), timeout=60.0) as sock:
            send_json_message(sock, rpc_request)
            rpc_response = recv_json_message(sock)

        if rpc_response.get("request_id") != request_id:
            registry.mark_failed(job_id, "RPC_MISMATCH", "RPC yanıtındaki request_id eşleşmiyor.")
            return

        if rpc_response.get("ok") is True:
            result = rpc_response.get("result")
            report_filename = rpc_response.get("report_filename")
            if not isinstance(result, dict) or not isinstance(report_filename, str):
                registry.mark_failed(job_id, "INVALID_RPC_RESPONSE", "RPC yanıt formatı eksik.")
                return
            registry.mark_completed(job_id, result, report_filename)
        else:
            err = rpc_response.get("error") or {}
            code = err.get("code", "RPC_ERROR")
            msg = err.get("message", "RPC işçisi hata döndürdü.")
            registry.mark_failed(job_id, code, msg)

    except (OSError, ProtocolError, ConnectionError) as exc:
        registry.mark_failed(job_id, "RPC_UNAVAILABLE", f"RPC worker ile iletişim kurulamadı: {exc}")
    except Exception as exc:
        registry.mark_failed(job_id, "INTERNAL_ERROR", f"Beklenmeyen hata: {exc}")


# ---------------- Flask REST API (Port 5000) ---------------- #

def create_app(registry: JobRegistry, rpc_host: str, rpc_port: int) -> Flask:
    app = Flask(__name__)

    def error_response(status_code: int, code: str, message: str, extra: Optional[Dict[str, Any]] = None):
        body: Dict[str, Any] = {"error": {"code": code, "message": message}}
        if extra:
            body.update(extra)
        return jsonify(body), status_code

    @app.errorhandler(HTTPException)
    def handle_http_exception(exc: HTTPException):
        code = (exc.name or "HTTP_ERROR").upper().replace(" ", "_")
        return error_response(exc.code or 500, code, exc.description or "HTTP hatası.")

    @app.errorhandler(Exception)
    def handle_unexpected_exception(exc: Exception):
        log_event(registry.logger, "REST_INTERNAL_ERROR", "Unhandled exception", error=str(exc), level=logging.ERROR)
        return error_response(500, "INTERNAL_SERVER_ERROR", "Sunucuda beklenmeyen bir hata oluştu.")

    @app.route("/monitor", methods=["GET"])
    def serve_monitor():
        return send_from_directory(BASE_DIR, "monitor.html")

    @app.route("/api/operations", methods=["GET"])
    def api_list_operations():
        return jsonify({"operations": list_operations()}), 200

    @app.route("/api/jobs", methods=["POST"])
    def api_create_job():
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return error_response(400, "INVALID_JSON", "İstek gövdesi geçerli bir JSON nesnesi olmalıdır.")

        operation = data.get("operation")
        filename = data.get("filename")

        if not isinstance(operation, str) or not operation:
            return error_response(400, "INVALID_REQUEST", "'operation' alanı zorunludur.")

        if operation not in OPERATION_REGISTRY:
            return error_response(400, "UNKNOWN_OPERATION", f"Bilinmeyen işlem: '{operation}'.")

        expected_ext = OPERATION_REGISTRY[operation]["extension"]
        try:
            validate_filename(filename, expected_ext)
        except ProtocolError as exc:
            return error_response(400, exc.code, exc.message)

        job = registry.create_job(operation, filename)
        return jsonify({"job_id": job["job_id"], "status": job["status"]}), 201

    @app.route("/api/jobs/<job_id>/run", methods=["POST"])
    def api_run_job(job_id: str):
        job, err = registry.mark_processing(job_id)
        if err:
            http_status, code, msg, current_status = err
            extra = {"job_id": job_id, "status": current_status} if current_status else None
            return error_response(http_status, code, msg, extra)

        threading.Thread(
            target=run_job_via_rpc,
            args=(registry, job, rpc_host, rpc_port),
            daemon=True,
        ).start()
        return jsonify({"job_id": job_id, "status": "PROCESSING"}), 202

    @app.route("/api/jobs/<job_id>", methods=["GET"])
    def api_get_job(job_id: str):
        job = registry.get_job(job_id)
        if not job:
            return error_response(404, "JOB_NOT_FOUND", f"İş bulunamadı: {job_id}")
        return jsonify({
            "job_id": job["job_id"],
            "operation": job["operation"],
            "filename": job["filename"],
            "status": job["status"],
            "error": job["error"] if job["status"] == "FAILED" else None,
        }), 200

    @app.route("/api/jobs/<job_id>/result", methods=["GET"])
    def api_get_result(job_id: str):
        job = registry.get_job(job_id)
        if not job:
            return error_response(404, "JOB_NOT_FOUND", f"İş bulunamadı: {job_id}")

        status = job["status"]
        if status == "COMPLETED":
            return jsonify({
                "job_id": job_id,
                "status": "COMPLETED",
                "result": job["result"],
                "report_filename": job["report_filename"],
            }), 200
        if status == "PROCESSING":
            return jsonify({"job_id": job_id, "status": "PROCESSING"}), 202
        if status in ("WAITING_FOR_UPLOAD", "READY"):
            return error_response(
                409,
                "JOB_NOT_COMPLETED",
                f"İş henüz tamamlanmadı (mevcut durum: {status}).",
                {"job_id": job_id, "status": status},
            )
        # FAILED
        err = job["error"] or {"code": "JOB_FAILED", "message": "İş başarısız oldu."}
        return error_response(422, err["code"], err["message"], {"job_id": job_id, "status": "FAILED"})

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Modular File Processing API + TCP Transfer + WS Server")
    parser.add_argument("--host", default=os.getenv("BIND_HOST", "127.0.0.1"))
    parser.add_argument("--rest-port", type=int, default=int(os.getenv("REST_PORT", "5000")))
    parser.add_argument("--transfer-port", type=int, default=int(os.getenv("TRANSFER_PORT", "5001")))
    parser.add_argument("--rpc-host", default=os.getenv("RPC_HOST", "127.0.0.1"))
    parser.add_argument("--rpc-port", type=int, default=int(os.getenv("RPC_PORT", "5002")))
    parser.add_argument("--ws-port", type=int, default=int(os.getenv("WS_PORT", "5003")))
    parser.add_argument("--data-dir", default=os.getenv("DATA_DIR", "./data"))
    parser.add_argument("--no-ws", action="store_true", help="WebSocket monitörünü devre dışı bırak")
    args = parser.parse_args()

    data_dir = Path(args.data_dir).resolve()
    (data_dir / "jobs").mkdir(parents=True, exist_ok=True)
    logger = setup_logger("api_server", data_dir / "logs" / "api_server.log")

    registry = JobRegistry(data_dir, logger)

    # 1. Opsiyonel WebSocket Monitörü (Port 5003)
    ws_server = None
    if not args.no_ws:
        ws_server = WebSocketMonitorServer(args.host, args.ws_port, registry.get_ws_snapshot, logger)
        registry.ws_server = ws_server
        ws_server.start()

    # 2. TCP Dosya Transfer Dinleyicisi (Port 5001)
    transfer_server = FileTransferServer((args.host, args.transfer_port), FileTransferHandler, registry)
    threading.Thread(target=transfer_server.serve_forever, daemon=True, name="tcp-transfer").start()
    log_event(logger, "TRANSFER_STARTED", f"TCP file transfer listening on {args.host}:{args.transfer_port}")

    # 3. Flask REST API (Port 5000)
    app = create_app(registry, args.rpc_host, args.rpc_port)
    log_event(
        logger,
        "REST_STARTED",
        f"REST API listening on {args.host}:{args.rest_port} (RPC -> {args.rpc_host}:{args.rpc_port})",
    )
    try:
        app.run(host=args.host, port=args.rest_port, threaded=True, use_reloader=False)
    finally:
        transfer_server.shutdown()
        transfer_server.server_close()
        if ws_server:
            ws_server.stop()


if __name__ == "__main__":
    main()