"""Offline environment preparation for rg-car-manufacturing. No network calls."""
import os


def configure_azure(*, require_storage=True):
    """Prepare the current Python process only. Never print or persist secrets."""
    database = os.environ.get("GOLD_AZURE_DATABASE", "").strip()
    if (not database or database.lower() == "master"
            or any(c in database for c in ";{}\r\n\0")):
        raise ValueError("Set GOLD_AZURE_DATABASE to the deployed application database name")
    if os.environ.get("GOLD_LOCAL_DATABASE") or os.environ.get("GOLD_SQL_CONNECTION_STRING"):
        raise ValueError("Clear conflicting local or custom SQL settings before Azure setup")
    auth = os.environ.get("GOLD_AZURE_AUTH")
    if auth not in ("ActiveDirectoryInteractive", "ActiveDirectoryMsi"):
        raise ValueError("Choose ActiveDirectoryInteractive or ActiveDirectoryMsi")
    if require_storage:
        validate_storage()
        os.environ.update(STORAGE_MODE="azure", AZURE_STORAGE_CONTAINER="manufacturing")
    os.environ["GOLD_SQL_CONNECTION_STRING"] = (
        "Server=tcp:hcl-carmfg-sql26.database.windows.net,1433;"
        f"Database={database};Authentication={auth};"
    )


def validate_storage():
    storage = os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if not storage:
        raise ValueError("Inject AZURE_STORAGE_CONNECTION_STRING privately")
    fields = {}
    for part in storage.split(";"):
        if not part.strip():
            continue
        key, sep, value = part.partition("=")
        key = key.strip().lower()
        if not sep or not key or not value.strip() or key in fields:
            raise ValueError("Invalid ADLS configuration format")
        fields[key] = value.strip()
    if ("usedevelopmentstorage" in fields
            or fields.get("defaultendpointsprotocol", "https").lower() != "https"
            or any(not val.lower().startswith("https://") for key, val in fields.items()
                   if key.endswith("endpoint"))):
        raise ValueError("Use the HTTPS ADLS account connection string")
    if not ({"accountname", "blobendpoint", "dfsendpoint"} & fields.keys()
            and {"accountkey", "sharedaccesssignature"} & fields.keys()):
        raise ValueError("Missing ADLS endpoint/account or authentication field")


if __name__ == "__main__":
    configure_azure()
    print("Configuration prepared in this process only. No connections opened.")
