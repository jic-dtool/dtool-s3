"""Test storing signatures of datasets."""

import os

import pytest

from . import tmp_uuid_and_uri  # NOQA
from . import TEST_SAMPLE_DATA

ORCID = "https://orcid.org/0000-0002-1825-0097"
ISSUER = "https://orcid.org"
TOKEN = "aGVhZGVy.cGF5bG9hZA.c2lnbmF0dXJl"


def test_signatures(tmp_uuid_and_uri):  # NOQA

    uuid, dest_uri = tmp_uuid_and_uri

    from dtoolcore import ProtoDataSet, generate_admin_metadata
    from dtoolcore import DataSet
    from dtool_s3.storagebroker import S3StorageBroker

    admin_metadata = generate_admin_metadata("my_dataset")
    admin_metadata["uuid"] = uuid

    proto_dataset = ProtoDataSet(
        uri=dest_uri,
        admin_metadata=admin_metadata,
        config_path=None)
    proto_dataset.put_creator("orcid", ORCID)
    proto_dataset.create()
    proto_dataset.put_item(
        os.path.join(TEST_SAMPLE_DATA, 'tiny.png'), 'tiny.png')
    proto_dataset.put_readme("---\nproject: test\n")
    proto_dataset.freeze()

    dataset = DataSet.from_uri(dest_uri)
    assert dataset.creator == {"creator_scheme": "orcid", "creator_id": ORCID}
    assert dataset.list_signature_names() == []
    admin_metadata_before = dict(dataset.admin_metadata)

    statement = dataset.signature_statement("orcid", ORCID)
    name = dataset.put_signature(statement, ISSUER, TOKEN)

    dataset = DataSet.from_uri(dest_uri)
    assert dataset.list_signature_names() == [name]
    assert dataset.get_signature(name) == {
        "statement": statement, "issuer": ISSUER, "token": TOKEN}
    # Signing does not touch the administrative metadata.
    assert dataset.admin_metadata == admin_metadata_before

    # Signatures are written once.
    assert dataset.put_signature(statement, ISSUER, TOKEN) == name
    broker = S3StorageBroker(dest_uri)
    assert broker.get_signature_key(name) == \
        "{}/signatures/{}.json".format(uuid, name)
    with pytest.raises(ValueError):
        broker.put_signature(name, {"statement": {}, "issuer": "x",
                                    "token": TOKEN})
    assert dataset.get_signature(name)["issuer"] == ISSUER
