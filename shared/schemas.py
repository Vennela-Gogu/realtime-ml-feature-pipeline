from dataclasses import dataclass, asdict
from typing import Any
import json


@dataclass
class UserEvent:
    user_id: str
    content_id: str
    event_type: str
    dwell_time_ms: int
    timestamp: str

    def to_dict(self):
        return asdict(self)

    def to_json(self):
        return json.dumps(self.to_dict())


@dataclass
class ContentMetadata:
    category: str
    content_id: str
    creator_id: str
    publish_timestamp: str

    def to_dict(self):
        return asdict(self)

    def to_json(self):
        return json.dumps(self.to_dict())


@dataclass
class FeatureStoreRecord:
    entity_id: str
    feature_name: str
    feature_value: Any
    computed_at: str

    def to_dict(self):
        return asdict(self)

    def to_json(self):
        return json.dumps(self.to_dict())