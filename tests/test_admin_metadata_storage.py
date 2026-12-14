"""The administrative metadata is read from the object body.

These tests do not talk to S3: the S3 resource is mocked.
"""

import io
import json

try:
    from unittest.mock import MagicMock
except ImportError:
    from mock import MagicMock

ADMIN_METADATA = {
    "uuid": "af6727bf-29c7-43dd-b42f-a5d7ede28337",
    "dtoolcore_version": "3.20.0",
    "name": "test_dataset",
    "type": "dataset",
    "creator_username": "olssont",
    "created_at": 1765400000.5,
    "frozen_at": 1765400001.5,
}

CREATOR = {
    "creator_scheme": "orcid",
    "creator_id": "https://orcid.org/0000-0002-1825-0097",
    "creator_set_at": 1765400002.5,
    "creator_confirmed_at": 1765400003.0,
    "creator_confirmation_issuer": "https://orcid.org",
    "creator_confirmation_token": "h." + "p" * 3000 + ".s",
}


def _broker():
    """Return a storage broker whose S3 object is kept in memory."""
    from dtool_s3.storagebroker import S3StorageBroker

    broker = S3StorageBroker.__new__(S3StorageBroker)
    broker.bucket = "test-bucket"
    broker.get_admin_metadata_key = lambda: "uuid/dtool"

    stored = {}
    obj = MagicMock()

    def put(Body, Metadata):
        stored["Body"] = Body
        stored["Metadata"] = Metadata

    def get():
        return {
            "Body": io.BytesIO(stored["Body"].encode("utf-8")),
            "Metadata": dict(stored["Metadata"]),
        }

    obj.put.side_effect = put
    obj.get.side_effect = get
    broker.s3resource = MagicMock()
    broker.s3resource.Object.return_value = obj
    return broker, stored


def test_round_trip_keeps_types():
    broker, _ = _broker()
    admin_metadata = dict(ADMIN_METADATA, **CREATOR)
    broker.put_admin_metadata(admin_metadata)
    assert broker.get_admin_metadata() == admin_metadata
    assert isinstance(broker.get_admin_metadata()["creator_set_at"], float)


def test_creator_identity_is_not_mirrored_into_headers():
    broker, stored = _broker()
    broker.put_admin_metadata(dict(ADMIN_METADATA, **CREATOR))

    # The headers mirror the other keys, as strings, for older clients.
    assert stored["Metadata"] == {
        k: str(v) for k, v in ADMIN_METADATA.items()}
    assert sum(len(k) + len(v) for k, v in stored["Metadata"].items()) < 2048
    assert json.loads(stored["Body"])["creator_id"] == CREATOR["creator_id"]


def test_update_creator_changes_nothing_else():
    broker, stored = _broker()
    broker.put_admin_metadata(dict(ADMIN_METADATA))
    broker.update_creator(CREATOR)
    assert broker.get_admin_metadata() == dict(ADMIN_METADATA, **CREATOR)

    claim = {k: CREATOR[k] for k in list(CREATOR)[:3]}
    broker.update_creator(claim)
    assert broker.get_admin_metadata() == dict(ADMIN_METADATA, **claim)


def test_falls_back_to_headers_of_objects_without_body():
    broker, stored = _broker()
    stored["Body"] = ""
    stored["Metadata"] = {k: str(v) for k, v in ADMIN_METADATA.items()}
    assert broker.get_admin_metadata() == ADMIN_METADATA
