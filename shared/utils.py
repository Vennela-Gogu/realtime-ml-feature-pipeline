from datetime import datetime, timezone


def current_iso_timestamp():
    return datetime.now(timezone.utc).isoformat()


def build_feature_key(entity_id: str, feature_name: str):
    return f"{entity_id}:{feature_name}"