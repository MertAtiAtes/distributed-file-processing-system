import argparse
import hashlib
import json
import socket
import time
from pathlib import Path
from typing import Optional

import requests

from protocol import (
    CHUNK_SIZE,
    compute_file_sha256,
    recv_json_message,
    send_json_message,
)


def print_json(label: str, data) -> None:
    print(f"\n=== {label} ===")
    print(json.dumps(data, ensure_ascii=False, indent=2))


def rest_operations(base_url: str):
    resp = requests.get(f"{base_url}/api/operations", timeout=10)
    print(f"HTTP {resp.status_code}")
    data = resp.json()
    print_json("Available Operations", data)
    return resp.status_code, data


def rest_create_job(base_url: str, operation: str, filename: str):
    resp = requests.post(
        f"{base_url}/api/jobs",
        json={"operation": operation, "filename": filename},
        timeout=10,
    )
    print(f"HTTP {resp.status_code}")
    data = resp.json()
    print_json("Create Job Response", data)
    return resp.status_code, data


def tcp_upload(
    host: str,
    port: int,
    job_id: str,
    file_path: Path,
    override_filename: Optional[str] = None,
    override_sha256: Optional[str] = None,
    override_size: Optional[int] = None,
    disconnect_after_bytes: Optional[int] = None,
):
    filename = override_filename or file_path.name
    size = override_size if override_size is not None else file_path.stat().st_size
    sha256 = override_sha256 or compute_file_sha256(file_path)

    header = {
        "action": "UPLOAD",
        "job_id": job_id,
        "filename": filename,
        "size": size,
        "sha256": sha256,
    }
    print_json("TCP Upload Header", header)

    with socket.create_connection((host, port), timeout=30) as sock:
        send_json_message(sock, header)

        if disconnect_after_bytes is not None:
            sent = 0
            with file_path.open("rb") as f:
                while sent < disconnect_after_bytes:
                    chunk = f.read(min(CHUNK_SIZE, disconnect_after_bytes - sent))
                    if not chunk:
                        break
                    sock.sendall(chunk)
                    sent += len(chunk)
            print(f"[Simülasyon] {sent} bayt gönderildi ve bağlantı bilerek kesiliyor.")
            return None

        if override_size is None:
            with file_path.open("rb") as f:
                while True:
                    chunk = f.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    sock.sendall(chunk)

        ack = recv_json_message(sock)
        print_json("TCP Upload Ack", ack)
        return ack


def rest_run_job(base_url: str, job_id: str):
    resp = requests.post(f"{base_url}/api/jobs/{job_id}/run", timeout=10)
    print(f"HTTP {resp.status_code}")
    data = resp.json()
    print_json("Run Job Response", data)
    return resp.status_code, data


def rest_get_status(base_url: str, job_id: str):
    resp = requests.get(f"{base_url}/api/jobs/{job_id}", timeout=10)
    print(f"HTTP {resp.status_code}")
    data = resp.json()
    print_json("Job Status", data)
    return resp.status_code, data


def rest_get_result(base_url: str, job_id: str):
    resp = requests.get(f"{base_url}/api/jobs/{job_id}/result", timeout=10)
    print(f"HTTP {resp.status_code}")
    data = resp.json()
    print_json("Job Result", data)
    return resp.status_code, data


def tcp_download(host: str, port: int, job_id: str, report_filename: str, out_dir: Path):
    req = {"action": "DOWNLOAD", "job_id": job_id, "report_filename": report_filename}
    print_json("TCP Download Request", req)

    out_dir.mkdir(parents=True, exist_ok=True)
    with socket.create_connection((host, port), timeout=30) as sock:
        send_json_message(sock, req)
        header = recv_json_message(sock)
        print_json("TCP Download Header", header)
        if not header.get("ok"):
            return None

        size = header["size"]
        expected_sha = header["sha256"]
        out_path = out_dir / f"{job_id}_{header['filename']}"

        hasher = hashlib.sha256()
        remaining = size
        with out_path.open("wb") as f:
            while remaining > 0:
                chunk = sock.recv(min(CHUNK_SIZE, remaining))
                if not chunk:
                    raise ConnectionError("İndirme sırasında bağlantı kesildi.")
                f.write(chunk)
                hasher.update(chunk)
                remaining -= len(chunk)

        actual_sha = hasher.hexdigest()
        if actual_sha != expected_sha:
            out_path.unlink(missing_ok=True)
            raise ValueError("İndirilen raporun SHA-256 özeti uyuşmuyor!")

        print(f"\nRapor indirildi ve doğrulandı: {out_path}")
        print(out_path.read_text(encoding="utf-8"))
        return out_path


def run_full_workflow(args):
    base_url = f"http://{args.host}:{args.rest_port}"
    file_path = Path(args.file)

    rest_operations(base_url)

    status_code, created = rest_create_job(base_url, args.operation, file_path.name)
    if status_code != 201:
        return
    job_id = created["job_id"]

    ack = tcp_upload(args.host, args.transfer_port, job_id, file_path)
    if not ack or not ack.get("ok"):
        return

    run_code, _ = rest_run_job(base_url, job_id)
    if run_code != 202:
        return

    # İş tamamlanana kadar sorgula
    while True:
        res_code, res_data = rest_get_result(base_url, job_id)
        if res_code == 202:
            time.sleep(0.3)
            continue
        break

    if res_code == 200:
        report_filename = res_data["report_filename"]
        downloaded = tcp_download(
            args.host, args.transfer_port, job_id, report_filename, Path(args.out_dir)
        )
        if downloaded:
            downloaded_json = json.loads(downloaded.read_text(encoding="utf-8"))
            matches = downloaded_json == res_data["result"]
            print(f"\nREST sonucu ile indirilen TCP raporu birebir eşleşiyor mu?: {matches}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Modular File Processing CLI Client")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--rest-port", type=int, default=5000)
    parser.add_argument("--transfer-port", type=int, default=5001)

    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("operations")

    p_submit = sub.add_parser("submit", help="Tüm iş akışını uçtan uca çalıştır")
    p_submit.add_argument("--operation", required=True)
    p_submit.add_argument("--file", required=True)
    p_submit.add_argument("--out-dir", default="./downloads")

    p_create = sub.add_parser("create")
    p_create.add_argument("--operation", required=True)
    p_create.add_argument("--filename", required=True)

    p_upload = sub.add_parser("upload")
    p_upload.add_argument("--job-id", required=True)
    p_upload.add_argument("--file", required=True)
    p_upload.add_argument("--bad-hash", action="store_true")
    p_upload.add_argument("--fake-size", type=int, default=None)
    p_upload.add_argument("--disconnect-after", type=int, default=None)

    p_run = sub.add_parser("run")
    p_run.add_argument("--job-id", required=True)

    p_status = sub.add_parser("status")
    p_status.add_argument("--job-id", required=True)

    p_result = sub.add_parser("result")
    p_result.add_argument("--job-id", required=True)

    p_download = sub.add_parser("download")
    p_download.add_argument("--job-id", required=True)
    p_download.add_argument("--report", required=True)
    p_download.add_argument("--out-dir", default="./downloads")

    args = parser.parse_args()
    base_url = f"http://{args.host}:{args.rest_port}"

    if args.cmd == "operations":
        rest_operations(base_url)
    elif args.cmd == "submit":
        run_full_workflow(args)
    elif args.cmd == "create":
        rest_create_job(base_url, args.operation, args.filename)
    elif args.cmd == "upload":
        bad_hash = "0" * 64 if args.bad_hash else None
        tcp_upload(
            args.host,
            args.transfer_port,
            args.job_id,
            Path(args.file),
            override_sha256=bad_hash,
            override_size=args.fake_size,
            disconnect_after_bytes=args.disconnect_after,
        )
    elif args.cmd == "run":
        rest_run_job(base_url, args.job_id)
    elif args.cmd == "status":
        rest_get_status(base_url, args.job_id)
    elif args.cmd == "result":
        rest_get_result(base_url, args.job_id)
    elif args.cmd == "download":
        tcp_download(args.host, args.transfer_port, args.job_id, args.report, Path(args.out_dir))


if __name__ == "__main__":
    main()