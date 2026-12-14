CHANGELOG
=========

This project uses `semantic versioning <http://semver.org/>`_.
This change log uses principles from `keep a changelog <http://keepachangelog.com/>`_.

[Unreleased]
------------

Changed
^^^^^^^

- The administrative metadata is read from the body of its object, falling
  back to the S3 metadata headers only for objects without a body. The body
  keeps the types of the values and has no size limit, which the creator
  identity of dtoolcore (``creator_id``, ``creator_confirmation_token``, ...)
  needs. The creator identity is not mirrored into the headers (S3 limits
  them to 2 KB), so dtool-s3 up to 0.15.1 does not see it and drops it when
  copying a dataset.

[0.15.1] - 2026-11-30
---------------------

Added
^^^^^

- ``dtool_s3.storagebroker.clear_connection_cache()`` drops cached S3
  connections and dataset prefixes (e.g. after rotating credentials)

Changed
^^^^^^^

- S3 connections are reused: storage brokers with the same S3 configuration
  (endpoint and credentials) share one boto3 session, resource and clients
  per thread, instead of creating three new clients per broker. dtoolcore
  constructs several brokers per dataset, so this saved most of the CPU
  time spent per dataset (0.52 s to 0.07 s when indexing a production
  bucket; 2.14 s to 0.80 s per dataset in total)
- A dataset's key prefix is read from its registration key once per process
  instead of once per storage broker
- Without a configured endpoint, connections use a session of their own
  instead of boto3's module-level default session, which is not thread-safe

[0.15.0] - 2026-11-23
---------------------

Added
^^^^^

- Added ``generate_signed_read_url(key, expiry_seconds)`` method for generating
  presigned URLs for reading objects from S3
- Added ``generate_signed_write_url(key, expiry_seconds)`` method for generating
  presigned URLs for writing objects to S3
- Added ``generate_dataset_signed_urls(expiry_seconds)`` method for generating
  all signed URLs needed to access a complete dataset (admin metadata, manifest,
  README, items, overlays, annotations)
- Added ``supports_signing()`` method that returns ``True`` to indicate S3
  supports signed URL generation
- Added ``get_readme_key()`` method to retrieve the S3 key for the README file
- GitHub Actions workflow running the test suite against SeaweedFS on
  Python 3.10-3.14
- ``S3_TEST_ENDPOINT_URL`` to run ``tests/test_custom_endpoint_config.py``
  against S3 implementations other than AWS


Changed
^^^^^^^

- Build system changed from ``setuptools`` to ``hatchling`` with
  ``hatch-vcs``; the version is still derived from git tags
- Updated to use AWS Signature Version 4 for presigned URLs


Deprecated
^^^^^^^^^^


Removed
^^^^^^^

- Support for Python 3.8 and 3.9; ``requires-python`` is now ``>=3.10``


Fixed
^^^^^

- Overlay and annotation names containing dots (e.g. ``v1.2``), which
  ``dtoolcore.utils.name_is_valid`` allows, made ``list_overlay_names`` and
  ``list_annotation_names`` raise ``ValueError`` for the whole dataset
- Item metadata keys containing dots (e.g. ``my.key``) were read back by
  ``get_item_metadata`` with only the part after the last dot, silently
  renaming the resulting overlay
- ``_list_historical_readme_keys`` created a new ``boto3.resource('s3')``
  instead of using the broker's configured resource, ignoring custom
  endpoints and credentials (e.g. MinIO)


Security
^^^^^^^^


[0.14.1] - 2022-03-20
---------------------

Fixed
^^^^^

- Fixed issue where changes introduced in 0.14.0 meant that
  the "dtool verify" command stopped working on datasets created
  using dtool-s3<0.14.0. This fix means that "dtool verify" works
  as expected on all dtool-s3 datasets. For more details please
  see: https://github.com/jic-dtool/dtool-s3/issues/16.
  Thanks to `Antoine Sanner <https://github.com/AntoineSIMTEK>`_
  for raising this issue.


[0.14.0] - 2022-03-09
---------------------

Added
^^^^^

- Add support for datasets containing file names with non-ascii characters.
  This feature has the potential to introduce issues if one has a proto dataset
  created using an earlier version of dtool-s3 and one then tries to freeze it
  with this version of dtool. It is not anticipated that anyone encounter this
  scenario as proto datasets are more or less ephemeral when datasets are copied
  to s3. This feature fixes https://github.com/jic-dtool/dtool-s3/issues/14.
  Thanks to `Johannes L. H�rmann <https://github.com/jotelha>`_ and `Lars
  Pastewka <https://github.com/pastewka>`_ for reporting this issue.


Changed
^^^^^^^

- Converted generic ``DTOOL_S3_DATASET_PREFIX`` config key into
  endpoint-specific ``DTOOL_S3_DATASET_PREFIX_<BUCKET NAME>`` parameter.


[0.13.0] - 2022-01-13
---------------------

Added
^^^^^

- Support for presigned URLs when using ``dtool publish``. To enable this feature one needs
  to set the ``DTOOL_S3_PUBLISH_EXPIRY`` setting to the number of seconds one wants the
  dataset to be accessible for. 

Fixed
^^^^^

- Fixed long standing issue with ``created_at`` and ``frozen_at``  admin
  metadata being returned as string rather than float.  Many thanks to
  `Johannes L. H�rmann <https://github.com/jotelha>`_ for reporting and fixing.
  See https://github.com/jic-dtool/dtool-s3/pull/13.


[0.12.0] - 2021-08-29
---------------------

Added
^^^^^

- Added ability to specify custom endpoints thanks to `Lars Pastewka
  <https://github.com/pastewka>`_


[0.11.0] - 2021-06-20
---------------------

Added
^^^^^

- Added ability to specify user prefix for object path thanks to `Lars Pastewka
  <https://github.com/pastewka>`_


[0.10.0] - 2020-03-19
---------------------

Added support for tags.

Added
^^^^^

- Added ``dtool_s3.storagebroker.delete_key()`` method
- Added ``dtool_s3.storagebroker.get_tag_key()`` method
- Added ``dtool_s3.storagebroker.list_tags()`` method


[0.9.0] - 2019-11-06
--------------------

Added
^^^^^

- Added ``boto3.exceptions.S3UploadFailedError`` to list of exceptions to
  retry a file upload


[0.8.0] - 2019-11-06
--------------------

Added
^^^^^

- Added more robust logic for retrying interrupted put_item calls in the
  S3StorageBroker thanks to Adam Carrgilson. Code now retries when
  encountering ``botocore.errorfactory.NoSuchUpload`` and
  ``botocore.exceptions.EndpointConnectionError.


[0.7.0] - 2019-10-31
--------------------

Added
^^^^^

- Added support for dataset annotations


[0.6.0] - 2019-07-12
--------------------

Added
^^^^^

- Added debug logging
- Added optimisation to improve speed when copying data from S3 object storage


[0.5.0] - 2019-04-25
--------------------

Changed
^^^^^^^

- Cache environment variable changed from DTOOL_S3_CACHE_DIRECTORY to DTOOL_CACHE_DIRECTORY
- Default cache directory changed from ``~/.cache/dtool/s3`` to ``~/.cache/dtool``


[0.4.1] - 2018-09-11
--------------------

Fixed
^^^^^

- Fixed defect where multipart upload files did not have the md5sum in the
  manifest



[0.4.0] - 2018-07-24
--------------------

Added
^^^^^

- Add writing of admin_metadata as content of admin_metadata_key
- Added ``storage_broker_version`` to structure parameters
- Added inheritance from ``dtoolcore.storagebroker.BaseStorageClass``
- Overrode ``get_text`` method on ``BaseStorageBroker`` class
- Overrode ``put_text`` method on ``BaseStorageBroker`` class
- Overrode ``get_admin_metadata_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_readme_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_manifest_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_overlay_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_structure_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_dtool_readme_key`` method on ``BaseStorageBroker`` class
- Overrode ``get_size_in_bytes`` method on ``BaseStorageBroker`` class
- Overrode ``get_utc_timestamp`` method on ``BaseStorageBroker`` class
- Overrode ``get_hash`` method on ``BaseStorageBroker`` class


[0.3.0] - 2018-07-09
--------------------

Fixed
^^^^^

- Made download to DTOOL_S3_CACHE_DIRECTORY more robust


[0.2.0] - 2018-07-05
--------------------

Added
^^^^^

- Added ``http_enable`` method to the ``S3StorageBroker`` class,  to allow
  publishing of datasets


[0.1.1] - 2018-01-18
--------------------

Fixed
^^^^^

- README.rst
- dtoolcore dependency in ``setup.py``


[0.1.0] - 2018-01-18
--------------------

Initial release.
