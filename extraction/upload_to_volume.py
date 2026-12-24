import os
from pathlib import Path
from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient

load_dotenv()

HOST = os.environ.get("DATABRICKS_HOST")
TOKEN = os.environ.get("DATABRICKS_TOKEN")
UC_VOLUME_PATH = os.environ.get(
    "UC_VOLUME_PATH", "/Volumes/football_weather/bronze/raw_landing"
).rstrip("/")

LOCAL_TO_REMOTE = {
    Path("include/football/raw"): f"{UC_VOLUME_PATH}/matches",
    Path("include/football/geocoding"): f"{UC_VOLUME_PATH}/geocoding",
    Path("include/football/weather/raw"): f"{UC_VOLUME_PATH}/weather",
}


def upload_folder(w: WorkspaceClient, local_dir: Path, remote_dir: str, overwrite: bool = True):
    if not local_dir.exists():
        print(f"Skipping missing local folder: {local_dir}")
        return 0, 0

    w.files.create_directory(remote_dir)
    files = sorted(local_dir.glob("*.json"))
    uploaded = 0
    failed = 0

    for file_path in files:
        remote_path = f"{remote_dir}/{file_path.name}"
        try:
            with file_path.open("rb") as f:
                w.files.upload(remote_path, f, overwrite=overwrite)
            uploaded += 1
        except Exception as e:
            print(f"  Failed: {file_path.name} -> {e}")
            failed += 1

    print(f"{local_dir} -> {remote_dir}: {uploaded} uploaded, {failed} failed")
    return uploaded, failed


def main():
    if not HOST or not TOKEN:
        raise SystemExit(
            "Missing DATABRICKS_HOST or DATABRICKS_TOKEN in .env. "
            "Copy .env.example to .env and add your workspace URL and access token."
        )

    w = WorkspaceClient(host=HOST, token=TOKEN)
    total_uploaded = 0
    total_failed = 0

    for local_dir, remote_dir in LOCAL_TO_REMOTE.items():
        up, fail = upload_folder(w, local_dir, remote_dir, overwrite=True)
        total_uploaded += up
        total_failed += fail

    print(f"Done. Total: {total_uploaded} uploaded, {total_failed} failed.")


if __name__ == "__main__":
    main()