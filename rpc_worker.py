import argparse
import json
import logging
import os
import re
import socketserver
from pathlib import Path
from typing import Any, Dict

from logger_util import log_event, setup_logger
from processors import ProcessingError, dispatch_operation, get_operation_spec
from protocol import ProtocolError, recv_json_message, send_json_message

JOB_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class RPCWorkerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, handler_cls, data_dir: Path, logger: logging.Logger):
        self.data_dir = data_dir.resolve()
        self.logger = logger
        super().__init__(server_address, handler_cls)


class RPCRequestHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        self.request.settimeout(60.0)
        client_addr = f"{self.client_address[0]}:{self.client_address[1]}"
        request_id = None
        job_id = None

        try:
            req = recv_json_message(self.request)
            request_id = req.get("request_id")
            job_id = req.get("job_id")
            operation = req.get("operation")
            input_file = req.get("input_file")

            if not all(isinstance(v, str) and v for v in (request_id, job_id, operation, input_file)):
                self._send_error(
                    request_id,
                    "INVALID_RPC_REQUEST",
                    "request_id, job_id, operation ve input_file alanları zorunludur."
                )
                return

            if not JOB_ID_PATTERN.match(job_id):
                self._send_error(request_id, "INVALID_JOB_ID", "Geçersiz job_id formatı.")
                return

            log_event(
                self.server.logger,
                "RPC_REQUEST_RECEIVED",
                f"from={client_addr} operation={operation} input_file={input_file}",
                job_id=job_id,
            )

            spec = get_operation_spec(operation)
            report_filename = spec["report_filename"]

            # Path traversal koruması: sadece DATA_DIR/jobs/<job_id>/ içine izin ver
            jobs_root = (self.server.data_dir / "jobs").resolve()
            job_dir = (jobs_root / job_id).resolve()
            if job_dir.parent != jobs_root:
                self._send_error(request_id, "INVALID_PATH", "İş dizini sınırların dışında.")
                return

            target_path = (self.server.data_dir / input_file).resolve()
            try:
                target_path.relative_to(job_dir)
            except ValueError:
                self._send_error(
                    request_id,
                    "PATH_OUTSIDE_JOB_DIR",
                    "input_file DATA_DIR/jobs/<job_id>/ dışına çıkamaz."
                )
                return

            if not target_path.is_file():
                self._send_error(request_id, "INPUT_NOT_FOUND", "Girdi dosyası bulunamadı.")
                return

            # İşlemi çalıştır
            result = dispatch_operation(operation, target_path)

            # Raporu atomik olarak yaz; hata olursa yarım dosyayı sil
            report_path = job_dir / report_filename
            tmp_report_path = job_dir / f".{report_filename}.tmp"
            try:
                with tmp_report_path.open("w", encoding="utf-8") as f:
                    json.dump(result, f, ensure_ascii=False, indent=2)
                os.replace(tmp_report_path, report_path)
            except Exception as exc:
                if tmp_report_path.exists():
                    tmp_report_path.unlink(missing_ok=True)
                if report_path.exists():
                    report_path.unlink(missing_ok=True)
                raise ProcessingError("REPORT_WRITE_ERROR", f"Rapor yazılamadı: {exc}") from exc

            response: Dict[str, Any] = {
                "request_id": request_id,
                "ok": True,
                "result": result,
                "report_filename": report_filename,
            }
            send_json_message(self.request, response)
            log_event(
                self.server.logger,
                "RPC_COMPLETED",
                f"operation={operation} report={report_filename}",
                job_id=job_id,
            )

        except ProcessingError as exc:
            log_event(
                self.server.logger,
                "RPC_FAILED",
                f"Processing error for request_id={request_id}",
                job_id=job_id,
                error=f"{exc.code}: {exc.message}",
                level=logging.WARNING,
            )
            self._send_error(request_id, exc.code, exc.message)
        except ProtocolError as exc:
            log_event(
                self.server.logger,
                "RPC_PROTOCOL_ERROR",
                f"from={client_addr}",
                job_id=job_id,
                error=f"{exc.code}: {exc.message}",
                level=logging.WARNING,
            )
            self._send_error(request_id, exc.code, exc.message)
        except (ConnectionError, OSError) as exc:
            log_event(
                self.server.logger,
                "RPC_CLIENT_DISCONNECTED",
                f"from={client_addr}",
                job_id=job_id,
                error=str(exc),
                level=logging.WARNING,
            )
        except Exception as exc:
            log_event(
                self.server.logger,
                "RPC_INTERNAL_ERROR",
                f"from={client_addr}",
                job_id=job_id,
                error=str(exc),
                level=logging.ERROR,
            )
            self._send_error(request_id, "WORKER_INTERNAL_ERROR", "İşçi sunucuda beklenmeyen hata.")

    def _send_error(self, request_id: Any, code: str, message: str) -> None:
        payload = {
            "request_id": request_id or "",
            "ok": False,
            "error": {"code": code, "message": message},
        }
        try:
            send_json_message(self.request, payload)
        except OSError:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Modular File Processing RPC Worker")
    parser.add_argument("--host", default=os.getenv("RPC_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.getenv("RPC_PORT", "5002")))
    parser.add_argument("--data-dir", default=os.getenv("DATA_DIR", "./data"))
    args = parser.parse_args()

    data_dir = Path(args.data_dir).resolve()
    (data_dir / "jobs").mkdir(parents=True, exist_ok=True)
    logger = setup_logger("rpc_worker", data_dir / "logs" / "rpc_worker.log")

    server = RPCWorkerServer((args.host, args.port), RPCRequestHandler, data_dir, logger)
    log_event(
        logger,
        "WORKER_STARTED",
        f"Listening on {args.host}:{args.port} with DATA_DIR={data_dir}",
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log_event(logger, "WORKER_STOPPED", "Shutting down RPC worker.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()