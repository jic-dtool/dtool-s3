"""S3 connections and dataset prefixes are reused across storage brokers.

These tests do not talk to S3: creating boto3 clients does not connect, and
the prefix test uses a mocked resource.
"""

import threading

try:
    from unittest.mock import MagicMock
except ImportError:
    from mock import MagicMock

import pytest

from . import tmp_env_var

BUCKET = "dtool-s3-connection-test"


def configured(endpoint="http://s3.example.org", key="key", secret="secret"):
    """Configure the test bucket through environment variables."""
    from contextlib import ExitStack
    stack = ExitStack()
    for name, value in [
            ("DTOOL_S3_ENDPOINT_{}".format(BUCKET), endpoint),
            ("DTOOL_S3_ACCESS_KEY_ID_{}".format(BUCKET), key),
            ("DTOOL_S3_SECRET_ACCESS_KEY_{}".format(BUCKET), secret)]:
        stack.enter_context(tmp_env_var(name, value))
    return stack


@pytest.fixture(autouse=True)
def fresh_cache():
    from dtool_s3.storagebroker import clear_connection_cache
    clear_connection_cache()
    yield
    clear_connection_cache()


def test_connection_is_reused_within_a_thread():
    from dtool_s3.storagebroker import S3StorageBroker

    with configured():
        first = S3StorageBroker._get_resource_and_client(BUCKET)
        second = S3StorageBroker._get_resource_and_client(BUCKET)

    assert len(first) == 3
    for a, b in zip(first, second):
        assert a is b


def test_each_thread_has_its_own_connection():
    from dtool_s3.storagebroker import S3StorageBroker

    results = {}

    def connect(name):
        results[name] = S3StorageBroker._get_resource_and_client(BUCKET)

    with configured():
        connect("main")
        thread = threading.Thread(target=connect, args=("other",))
        thread.start()
        thread.join()

    assert results["main"][0] is not results["other"][0]
    assert results["main"][1] is not results["other"][1]


def test_other_configuration_gets_other_connection():
    from dtool_s3.storagebroker import S3StorageBroker

    with configured(secret="one"):
        one = S3StorageBroker._get_resource_and_client(BUCKET)
    with configured(secret="two"):
        two = S3StorageBroker._get_resource_and_client(BUCKET)

    assert one[1] is not two[1]


def test_clients_use_configured_endpoint():
    from dtool_s3.storagebroker import S3StorageBroker

    with configured(endpoint="http://s3.example.org:9000"):
        resource, client, unsigned_client = \
            S3StorageBroker._get_resource_and_client(BUCKET)

    assert client.meta.endpoint_url == "http://s3.example.org:9000"
    assert unsigned_client.meta.endpoint_url == "http://s3.example.org:9000"
    assert resource.meta.client.meta.endpoint_url == \
        "http://s3.example.org:9000"


def test_partial_configuration_still_raises():
    from dtool_s3.storagebroker import S3StorageBroker

    with tmp_env_var("DTOOL_S3_ENDPOINT_{}".format(BUCKET),
                     "http://s3.example.org"):
        with pytest.raises(RuntimeError):
            S3StorageBroker._get_resource_and_client(BUCKET)


def test_dataset_prefix_is_read_once():
    from dtool_s3 import storagebroker
    from dtool_s3.storagebroker import S3StorageBroker

    # A resource whose registration key holds the prefix "data/"
    body = MagicMock()
    body.read.return_value = b"data/"
    registration_key = MagicMock()
    registration_key.get.return_value = {"Body": body}
    resource = MagicMock()
    resource.Object.return_value = registration_key

    uuid = "11111111-2222-4333-8444-555555555555"
    uri = "s3://{}/{}".format(BUCKET, uuid)

    with configured():
        _, client, unsigned_client = \
            S3StorageBroker._get_resource_and_client(BUCKET)
        for key in storagebroker._connections.by_config:
            storagebroker._connections.by_config[key] = (
                resource, client, unsigned_client)

        first = S3StorageBroker(uri)
        second = S3StorageBroker(uri)

    assert first.get_manifest_key() == "data/{}/manifest.json".format(uuid)
    assert second.get_manifest_key() == first.get_manifest_key()
    assert registration_key.get.call_count == 1
