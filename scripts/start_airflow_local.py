from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
AIRFLOW_HOME = PROJECT_ROOT / "airflow_home"
DAGS_FOLDER = PROJECT_ROOT / "airflow" / "dags"
AIRFLOW_PORT = os.environ.get("AIRFLOW__WEBSERVER__WEB_SERVER_PORT", "8081")


def build_env() -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("AIRFLOW_HOME", str(AIRFLOW_HOME))
    env.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    env.setdefault("AIRFLOW__WEBSERVER__WORKERS", "1")
    env.setdefault("AIRFLOW__WEBSERVER__WEB_SERVER_PORT", AIRFLOW_PORT)
    env.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS_FOLDER))
    env["PYTHONPATH"] = str(PROJECT_ROOT) + os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else str(PROJECT_ROOT)
    return env


def tail_log(log_path: Path, lines: int = 80) -> str:
    if not log_path.exists():
        return f"Log file does not exist yet: {log_path}"
    content = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    return "\n".join(content[-lines:])


def wait_until_ready(port: str, process: subprocess.Popen[bytes], log_path: Path, timeout_seconds: int = 300) -> None:
    health_url = f"http://127.0.0.1:{port}/health"
    for _ in range(timeout_seconds):
        if process.poll() is not None:
            raise RuntimeError(
                "Airflow stopped before becoming ready.\n\n"
                f"Last log lines from {log_path}:\n{tail_log(log_path)}"
            )
        try:
            urllib.request.urlopen(health_url, timeout=1)
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError(
        "Airflow did not become ready in time.\n\n"
        f"Last log lines from {log_path}:\n{tail_log(log_path)}"
    )


def print_login_hint() -> None:
    username = "admin"
    password = None
    password_files = [
        AIRFLOW_HOME / "simple_auth_manager_passwords.json.generated",
        AIRFLOW_HOME / "standalone_admin_password.txt",
    ]

    if password_files[0].exists():
        auth_data = json.loads(password_files[0].read_text(encoding="utf-8"))
        username = next(iter(auth_data))
        password = auth_data[username]
    elif password_files[1].exists():
        content = password_files[1].read_text(encoding="utf-8").strip()
        password = content.split("Password:")[-1].strip() if "Password:" in content else content

    print(f"Airflow URL: http://127.0.0.1:{AIRFLOW_PORT}")
    print(f"Username: {username}")
    if password:
        print(f"Password: {password}")


def main() -> None:
    env = build_env()
    AIRFLOW_HOME.mkdir(parents=True, exist_ok=True)
    log_path = AIRFLOW_HOME / "airflow_standalone.log"

    print(f"Starting Airflow standalone on port {AIRFLOW_PORT}...")
    with log_path.open("w", encoding="utf-8") as log_file:
        process = subprocess.Popen(
            ["airflow", "standalone"],
            cwd=PROJECT_ROOT,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            env=env,
        )

    wait_until_ready(AIRFLOW_PORT, process, log_path)
    print("Airflow webserver is ready.")
    print_login_hint()


if __name__ == "__main__":
    try:
        main()
    except FileNotFoundError as exc:
        if exc.filename == "airflow":
            print("Airflow command was not found. Install apache-airflow in your active environment first.", file=sys.stderr)
            sys.exit(1)
        raise
