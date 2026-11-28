"""Generate local credentials and render configuration; no Docker commands."""
from pathlib import Path
import json
import re
import secrets

ROOT = Path(__file__).resolve().parent
KEYS = ("PG_PASSWORD", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "LK_ENCRYPTION_KEY")
TEMPLATES = (
    "debezium/accounts-connector.json",
    "lakekeeper/warehouse.json",
    "trino/catalog/lakehouse.properties",
)


def prepare():
    env_file = ROOT / ".env"
    if not env_file.exists():
        values = {key: secrets.token_hex(24) for key in KEYS}
        # Exclusive creation prevents overwriting credentials from another run.
        with env_file.open("x", encoding="utf-8") as output:
            env_file.chmod(0o600)
            output.write("".join(f"{key}={value}\n" for key, value in values.items()))
    values = {}
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if separator:
            values[key.strip()] = value.strip()
    for key in KEYS:
        if not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", values.get(key, "")):
            raise ValueError(f"Invalid or missing {key} in .env (16–64 letters, digits, _ or -)")
    for name in TEMPLATES:
        rendered = (ROOT / name).read_text(encoding="utf-8")
        for key in KEYS:
            rendered = rendered.replace(f"__{key}__", values[key])
        if re.search(r"__[A-Z_]+__", rendered):
            raise ValueError(f"Unresolved placeholder in {name}")
        if name.endswith(".json"):
            json.loads(rendered)
        target = ROOT / ".runtime" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(rendered, encoding="utf-8")
    print("Local configuration prepared. Existing credentials were preserved.")


if __name__ == "__main__":
    prepare()
