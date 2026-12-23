#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2020 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
import asyncio
from concurrent.futures import ThreadPoolExecutor, wait

import pytest

from confluent_kafka.schema_registry.common.schema_registry_client import SchemaVersion
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.schema_registry.schema_registry_client import AsyncSchemaRegistryClient, Schema
from tests.schema_registry.conftest import COUNTER, SCHEMA, SCHEMA_ID, SUBJECTS, USERINFO, VERSION, VERSIONS

"""
    Basic AsyncSchemaRegistryClient API functionality tests.

    These tests cover the following criteria using the mock AsyncSchemaRegistryClient:
        - Proper request/response handling:
            The right data sent to the right place in the right format
        - Error handling: (SR error codes are converted to a
            SchemaRegistryError correctly)
        - Caching: Caching of schema_ids and schemas works as expected.

    See ./conftest.py for details on mock AsyncSchemaRegistryClient usage.
"""
TEST_URL = 'http://SchemaRegistry:65534'
TEST_USERNAME = 'sr_user'
TEST_USER_PASSWORD = 'sr_user_secret'


def cmp_schema(schema1: Schema, schema2: Schema) -> bool:
    """
    Compare to Schemas for equivalence

    Args:
        schema1 (Schema): Schema instance to compare
        schema2 (Schema): Schema instance to compare against

    Returns:
        bool: True if the schema's match else False

    """
    return all([schema1.schema_str == schema2.schema_str, schema1.schema_type == schema2.schema_type])


async def test_basic_auth_unauthorized(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL, 'basic.auth.user.info': "user:secret"}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="401 Unauthorized"):
        await sr.get_subjects()


async def test_basic_auth_authorized(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL, 'basic.auth.user.info': USERINFO}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.get_subjects()

    assert result == SUBJECTS


async def test_register_schema(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    result = await sr.register_schema('test-key', schema)
    assert result == SCHEMA_ID


async def test_register_schema_full_response_recall(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    await sr.register_schema('test-key', schema)

    result = await sr.register_schema_full_response('test-key', schema)
    assert result.schema_id == SCHEMA_ID


async def test_register_schema_incompatible(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    with pytest.raises(SchemaRegistryError, match="Incompatible Schema") as e:
        await sr.register_schema('conflict', schema)

    assert e.value.http_status_code == 409
    assert e.value.error_code == -1


async def test_register_schema_invalid(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('invalid_schema.avsc'), schema_type='AVRO')

    with pytest.raises(SchemaRegistryError, match="Invalid Schema") as e:
        await sr.register_schema('invalid', schema)

    assert e.value.http_status_code == 422
    assert e.value.error_code == 42201


async def test_register_schema_cache(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = load_avsc('basic_schema.avsc')

    count_before = COUNTER['POST'].get('/subjects/test-cache/versions', 0)

    # Caching only starts after the first response is handled.
    # A possible improvement would be to add request caching to the http client
    # to catch in-flight requests as well.
    await sr.register_schema('test-cache', Schema(schema, 'AVRO'))

    def register():
        return asyncio.run(sr.register_schema('test-cache', schema))

    fs = []
    with ThreadPoolExecutor(max_workers=10) as executor:
        for _ in range(0, 1000):
            fs.append(executor.submit(register))
    wait(fs)

    count_after = COUNTER['POST'].get('/subjects/test-cache/versions')

    assert count_after - count_before == 1


async def test_get_schema(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    expected = Schema(load_avsc(SCHEMA), schema_type='AVRO')
    actual = await sr.get_schema(47)

    assert cmp_schema(expected, actual)


async def test_get_schema_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Schema not found") as e:
        await sr.get_schema(404)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40403


async def test_get_schema_cache(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/schemas/ids/47', 0)

    # Caching only starts after the first response is handled.
    # A possible improvement would be to add request caching to the http client
    # to catch in-flight requests as well.
    await sr.get_schema(47)

    def get():
        return asyncio.run(sr.get_schema(47))

    fs = []
    with ThreadPoolExecutor(max_workers=10) as executor:
        for _ in range(0, 1000):
            fs.append(executor.submit(get))
    wait(fs)

    count_after = COUNTER['GET'].get('/schemas/ids/47')

    assert count_after - count_before == 1


async def test_get_schema_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/schemas/ids/47', 0)

    raw = await sr.get_schema(47)
    assert not raw.schema_str.endswith('_serialized')

    serialized = await sr.get_schema(47, fmt='serialized')
    assert serialized.schema_str.endswith('_serialized')

    # Both are cached separately; additional calls do not hit the server
    assert (await sr.get_schema(47)).schema_str == raw.schema_str
    assert (await sr.get_schema(47, fmt='serialized')).schema_str == serialized.schema_str

    count_after = COUNTER['GET'].get('/schemas/ids/47', 0)
    assert count_after - count_before == 2


async def test_get_schema_by_guid_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/schemas/guids/guid-1', 0)

    raw = await sr.get_schema_by_guid('guid-1')
    assert not raw.schema_str.endswith('_serialized')

    serialized = await sr.get_schema_by_guid('guid-1', fmt='serialized')
    assert serialized.schema_str.endswith('_serialized')

    assert (await sr.get_schema_by_guid('guid-1')).schema_str == raw.schema_str
    assert (await sr.get_schema_by_guid('guid-1', fmt='serialized')).schema_str == serialized.schema_str

    count_after = COUNTER['GET'].get('/schemas/guids/guid-1', 0)
    assert count_after - count_before == 2


async def test_get_version_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/subjects/test-ver/versions/1', 0)

    raw = await sr.get_version('test-ver', 1)
    assert not raw.schema.schema_str.endswith('_serialized')

    serialized = await sr.get_version('test-ver', 1, fmt='serialized')
    assert serialized.schema.schema_str.endswith('_serialized')

    assert (await sr.get_version('test-ver', 1)).schema.schema_str == raw.schema.schema_str
    assert (await sr.get_version('test-ver', 1, fmt='serialized')).schema.schema_str == serialized.schema.schema_str

    count_after = COUNTER['GET'].get('/subjects/test-ver/versions/1', 0)
    assert count_after - count_before == 2


async def test_get_latest_version_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/subjects/test-latest/versions/latest', 0)

    raw = await sr.get_latest_version('test-latest')
    assert not raw.schema.schema_str.endswith('_serialized')

    serialized = await sr.get_latest_version('test-latest', fmt='serialized')
    assert serialized.schema.schema_str.endswith('_serialized')

    assert (await sr.get_latest_version('test-latest')).schema.schema_str == raw.schema.schema_str
    assert (
        await sr.get_latest_version('test-latest', fmt='serialized')
    ).schema.schema_str == serialized.schema.schema_str

    count_after = COUNTER['GET'].get('/subjects/test-latest/versions/latest', 0)
    assert count_after - count_before == 2


async def test_get_latest_with_metadata_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    count_before = COUNTER['GET'].get('/subjects/test-meta/metadata', 0)

    raw = await sr.get_latest_with_metadata('test-meta', {'key1': 'val1'})
    assert not raw.schema.schema_str.endswith('_serialized')

    serialized = await sr.get_latest_with_metadata('test-meta', {'key1': 'val1'}, fmt='serialized')
    assert serialized.schema.schema_str.endswith('_serialized')

    assert (await sr.get_latest_with_metadata('test-meta', {'key1': 'val1'})).schema.schema_str == raw.schema.schema_str
    assert (
        await sr.get_latest_with_metadata('test-meta', {'key1': 'val1'}, fmt='serialized')
    ).schema.schema_str == serialized.schema.schema_str

    count_after = COUNTER['GET'].get('/subjects/test-meta/metadata', 0)
    assert count_after - count_before == 2


async def test_lookup_schema_cache_format(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema('basic_schema_string', schema_type='PROTOBUF')

    count_before = COUNTER['POST'].get('/subjects/test-lookup', 0)

    raw = await sr.lookup_schema('test-lookup', schema)
    assert raw.schema.schema_str == 'basic_schema_string'

    serialized = await sr.lookup_schema('test-lookup', schema, fmt='serialized')
    assert serialized.schema.schema_str == 'basic_schema_string_serialized'

    assert (await sr.lookup_schema('test-lookup', schema)).schema.schema_str == 'basic_schema_string'
    assert (
        await sr.lookup_schema('test-lookup', schema, fmt='serialized')
    ).schema.schema_str == 'basic_schema_string_serialized'

    count_after = COUNTER['POST'].get('/subjects/test-lookup', 0)
    assert count_after - count_before == 2

    # Subsequent get_schema with fmt='serialized' must return formatted schema from response index
    cached_get = await sr.get_schema(serialized.schema_id, subject_name='test-lookup', fmt='serialized')
    assert cached_get.schema_str == 'basic_schema_string_serialized'
    if serialized.guid:
        cached_guid = await sr.get_schema_by_guid(serialized.guid, fmt='serialized')
        assert cached_guid.schema_str == 'basic_schema_string_serialized'


async def test_get_latest_version_single_cache_slot(mock_schema_registry):
    """Verify default-format result consumes only one slot in bounded cache."""
    conf = {'url': TEST_URL, 'cache.capacity': 2}
    sr = AsyncSchemaRegistryClient(conf)

    # First fetch for subject1 and subject2
    await sr.get_latest_version('subject1')
    await sr.get_latest_version('subject2')

    count_after_first = COUNTER['GET'].get('/subjects/subject1/versions/latest', 0)

    # Alternating access should not evict when capacity is 2
    await sr.get_latest_version('subject1')
    await sr.get_latest_version('subject2')

    count_after_second = COUNTER['GET'].get('/subjects/subject1/versions/latest', 0)
    assert count_after_second == count_after_first


async def test_get_schema_types(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    expected = ['AVRO', 'JSON', 'PROTOBUF']
    actual = await sr.get_schema_types()
    assert expected == actual


async def test_get_subjects_by_schema_id(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    expected = SUBJECTS
    actual = await sr.get_subjects_by_schema_id(47)
    assert expected == actual


async def test_get_schema_versions(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    expected = [SchemaVersion(subject='subject1', version=1), SchemaVersion(subject='subject2', version=2)]
    actual = await sr.get_schema_versions(47)
    assert expected == actual


async def test_get_registration(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = 'get_registration'
    schema = Schema(load_avsc(SCHEMA), schema_type='AVRO')

    response = await sr.lookup_schema(subject, schema)

    assert response.subject == subject
    assert response.version == VERSION
    assert response.schema_id == SCHEMA_ID
    assert cmp_schema(response.schema, schema)


async def test_get_registration_subject_not_found(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = 'notfound'
    schema = Schema(load_avsc(SCHEMA), schema_type='AVRO')

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.lookup_schema(subject, schema)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_get_registration_schema_not_found(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = 'schemanotfound'
    schema = Schema(load_avsc(SCHEMA), schema_type='AVRO')

    with pytest.raises(SchemaRegistryError, match="Schema not found") as e:
        await sr.lookup_schema(subject, schema)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40403


async def test_get_subjects(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.get_subjects()

    assert result == SUBJECTS


async def test_delete(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.delete_subject("delete_subject")
    assert result == VERSIONS


async def test_delete_subject_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.delete_subject("notfound")
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_get_version(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = "get_version"
    version = 3
    schema = Schema(load_avsc(SCHEMA), schema_type='AVRO')

    result = await sr.get_version(subject, version)
    assert result.subject == subject
    assert result.version == version
    assert cmp_schema(result.schema, schema)
    assert result.schema_id == SCHEMA_ID


async def test_get_version_no_version(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = "get_version"
    version = 404

    with pytest.raises(SchemaRegistryError, match="Version not found") as e:
        await sr.get_version(subject, version)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40402


async def test_get_version_invalid(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = "get_version"
    version = 422

    with pytest.raises(SchemaRegistryError, match="Invalid version") as e:
        await sr.get_version(subject, version)
    assert e.value.http_status_code == 422
    assert e.value.error_code == 42202


async def test_get_version_subject_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    subject = "notfound"
    version = 3

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.get_version(subject, version)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_delete_version(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.delete_version("delete_version", 3)

    assert result == 3


async def test_delete_version_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Version not found") as e:
        await sr.delete_version("delete_version", 404)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40402


async def test_delete_version_subject_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.delete_version("notfound", 3)
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_delete_version_invalid(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Invalid version") as e:
        await sr.delete_version("invalid_version", 422)
    assert e.value.http_status_code == 422
    assert e.value.error_code == 42202


async def test_get_referenced_by(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    assert await sr.get_referenced_by("get_version", 3) == [1, 2]


async def test_set_compatibility(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.set_compatibility(level="FULL")
    assert result == {'compatibility': 'FULL'}


async def test_set_compatibility_invalid(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    with pytest.raises(SchemaRegistryError, match="Invalid compatibility level") as e:
        await sr.set_compatibility(level="INVALID")
    e.value.http_status_code = 422
    e.value.error_code = 42203


async def test_delete_config(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.delete_config()
    assert result.compatibility == 'FULL'


async def test_delete_config_subject_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.delete_config("notfound")
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_get_compatibility_subject_not_found(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match="Subject not found") as e:
        await sr.get_compatibility("notfound")
    assert e.value.http_status_code == 404
    assert e.value.error_code == 40401


async def test_get_contexts(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.get_contexts()
    assert result == ['context1', 'context2']


async def test_schema_equivilence(load_avsc):
    schema_str1 = load_avsc('basic_schema.avsc')
    schema_str2 = load_avsc('basic_schema.avsc')

    schema = Schema(schema_str1, 'AVRO')
    schema2 = Schema(schema_str2, 'AVRO')

    assert schema.__eq__(schema2)
    assert schema == schema2
    assert schema_str1.__eq__(schema_str2)
    assert schema_str1 == schema_str2


@pytest.mark.parametrize(
    'subject_name,version,expected_compatibility',
    [
        ('conflict', 'latest', False),
        ('conflict', 1, False),
        ('test-key', 'latest', True),
        ('test-key', 1, True),
    ],
)
async def test_test_compatibility_no_error(
    mock_schema_registry, load_avsc, subject_name, version, expected_compatibility
):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    is_compatible = await sr.test_compatibility(subject_name, schema)
    assert is_compatible is expected_compatibility


@pytest.mark.parametrize(
    'subject_name,version,match_str,status_code,error_code',
    [
        ('notfound', 'latest', 'Subject not found', 404, 40401),
        ('invalid', 'latest', 'Invalid Schema', 422, 42201),
        ('invalid', '422', 'Invalid version', 422, 42202),
        ('notfound', 404, 'Version not found', 404, 40402),
    ],
)
async def test_test_compatibility_with_error(
    mock_schema_registry, load_avsc, subject_name, version, match_str, status_code, error_code
):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    with pytest.raises(SchemaRegistryError, match=match_str) as e:
        await sr.test_compatibility(subject_name, schema, version)
    assert e.value.http_status_code == status_code
    assert e.value.error_code == error_code


async def test_test_compatibility_all_versions_no_error(mock_schema_registry, load_avsc):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)
    schema = Schema(load_avsc('basic_schema.avsc'), schema_type='AVRO')

    is_compatible = await sr.test_compatibility_all_versions('subject-all-versions', schema)
    assert is_compatible is True


async def test_get_global_mode(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    mode = await sr.get_global_mode()
    assert mode == 'READWRITE'


async def test_set_global_mode(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.update_global_mode('READONLY')
    assert result == 'READONLY'


async def test_get_mode(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.get_mode('test-key')
    assert result == 'READWRITE'


@pytest.mark.parametrize(
    'subject_name,match_str,status_code,error_code',
    [
        ('invalid_mode', 'Invalid mode', 422, 42204),
        ('operation_not_permitted', 'Operation not permitted', 422, 42205),
    ],
)
async def test_update_mode_with_error(mock_schema_registry, subject_name, match_str, status_code, error_code):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    with pytest.raises(SchemaRegistryError, match=match_str) as e:
        await sr.update_mode(subject_name, 'READONLY')
    assert e.value.http_status_code == status_code
    assert e.value.error_code == error_code


async def test_update_mode(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.update_mode('test-key', 'READONLY')
    assert result == 'READONLY'


async def test_delete_mode(mock_schema_registry):
    conf = {'url': TEST_URL}
    sr = AsyncSchemaRegistryClient(conf)

    result = await sr.delete_mode('test-key')
    assert result == 'READWRITE'


async def test_send_request_retries_on_network_error():
    """Network-level errors (no HTTP response received) should be retried,
    mirroring the Java client's retry on IOException."""
    from unittest.mock import AsyncMock

    from confluent_kafka.schema_registry._async.schema_registry_client import _AsyncRestClient

    # Match the client's active library so its except clause catches these errors.
    from confluent_kafka.schema_registry.common._httpx_compat import httpx

    conf = {'url': TEST_URL, 'max.retries': 3, 'retries.wait.ms': 1, 'retries.max.wait.ms': 2}
    rest_client = _AsyncRestClient(conf)

    req = httpx.Request('GET', TEST_URL + '/subjects')
    ok = httpx.Response(200, json=SUBJECTS, request=req)
    mock_request = AsyncMock(
        side_effect=[
            httpx.ConnectError('connection refused', request=req),
            httpx.ConnectError('connection refused', request=req),
            ok,
        ]
    )
    rest_client.session.request = mock_request

    result = await rest_client.send_request('subjects', method='GET')
    assert result == SUBJECTS
    assert mock_request.call_count == 3


async def test_send_request_exhausts_retries_on_network_error():
    """A persistent network-level error should be retried max.retries + 1 times
    and then surface to the caller."""
    from unittest.mock import AsyncMock

    from confluent_kafka.schema_registry._async.schema_registry_client import _AsyncRestClient
    from confluent_kafka.schema_registry.common._httpx_compat import httpx

    conf = {'url': TEST_URL, 'max.retries': 2, 'retries.wait.ms': 1, 'retries.max.wait.ms': 2}
    rest_client = _AsyncRestClient(conf)

    req = httpx.Request('GET', TEST_URL + '/subjects')
    mock_request = AsyncMock(side_effect=httpx.ConnectError('connection refused', request=req))
    rest_client.session.request = mock_request

    with pytest.raises(httpx.ConnectError):
        await rest_client.send_request('subjects', method='GET')
    assert mock_request.call_count == 3


# Retry-After in the retry loop. The sleep is patched and records each wait in seconds.

RETRY_SLEEP = 'confluent_kafka.schema_registry._async.schema_registry_client.asyncio.sleep'
RANDOM = 'confluent_kafka.schema_registry.common.schema_registry_client.random.random'
SECOND_URL = 'http://SchemaRegistry2:65534'


def _retry_after_rest_client(conf=None):
    from confluent_kafka.schema_registry._async.schema_registry_client import _AsyncRestClient

    return _AsyncRestClient({'url': TEST_URL, 'retries.wait.ms': 100, **(conf or {})})


def _response(status, retry_after=None, **kwargs):
    from confluent_kafka.schema_registry.common._httpx_compat import httpx

    headers = {'Retry-After': retry_after} if retry_after is not None else {}
    if 'content' not in kwargs:
        kwargs['json'] = SUBJECTS if status < 300 else {'error_code': status * 100, 'message': f'HTTP {status}'}
    return httpx.Response(status, headers=headers, request=httpx.Request('GET', TEST_URL), **kwargs)


def _sleeps(sleep):
    return [call.args[0] for call in sleep.call_args_list]


@pytest.mark.parametrize('status', [408, 429, 500, 502, 503, 504])
async def test_retry_after_replaces_backoff(status):
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client()
    rest_client.session.request = AsyncMock(side_effect=[_response(status, retry_after='1'), _response(200)])

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep:
        assert await rest_client.send_request('subjects', method='GET') == SUBJECTS

    [delay] = _sleeps(sleep)
    assert 1.0 <= delay <= 1.1


async def test_retry_after_capped_by_retries_max_wait_ms():
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client({'retries.max.wait.ms': 2000})
    rest_client.session.request = AsyncMock(side_effect=[_response(429, retry_after='30'), _response(200)])

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep:
        await rest_client.send_request('subjects', method='GET')

    [delay] = _sleeps(sleep)
    assert 1.8 <= delay <= 2.0


@pytest.mark.parametrize('retry_after', [None, '0', '-5', 'soon'])
async def test_without_usable_retry_after_backoff_is_unchanged(retry_after):
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client()
    rest_client.session.request = AsyncMock(side_effect=[_response(503, retry_after=retry_after), _response(200)])

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep, patch(RANDOM, return_value=0.5):
        await rest_client.send_request('subjects', method='GET')

    assert _sleeps(sleep) == [0.05]  # 0.5 * 100 ms


async def test_retry_after_applies_only_to_its_own_response():
    from unittest.mock import AsyncMock, patch

    from confluent_kafka.schema_registry.common._httpx_compat import httpx

    error = httpx.ConnectError('refused', request=httpx.Request('GET', TEST_URL))
    rest_client = _retry_after_rest_client()
    rest_client.session.request = AsyncMock(
        side_effect=[_response(429, retry_after='1'), error, _response(503), _response(200)]
    )

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep, patch(RANDOM, return_value=0.5):
        await rest_client.send_request('subjects', method='GET')

    first, second, third = _sleeps(sleep)
    assert 1.0 <= first <= 1.1
    assert (second, third) == (0.1, 0.2)  # the usual backoff: 0.5 * 100 ms * 2^attempt


async def test_retries_exhausted_error_carries_retry_after():
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client({'max.retries': 2})
    rest_client.session.request = AsyncMock(side_effect=[_response(429, retry_after='1')] * 3)

    with patch(RETRY_SLEEP, new_callable=AsyncMock), pytest.raises(SchemaRegistryError) as e:
        await rest_client.send_request('subjects', method='GET')

    assert rest_client.session.request.call_count == 3
    assert (e.value.http_status_code, e.value.retry_after) == (429, 1.0)


async def test_non_retriable_status_is_not_retried_but_carries_retry_after():
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client()
    rest_client.session.request = AsyncMock(side_effect=[_response(404, retry_after='1')])

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep, pytest.raises(SchemaRegistryError) as e:
        await rest_client.send_request('schemas/ids/1', method='GET')

    assert _sleeps(sleep) == []
    assert e.value.retry_after == 1.0
    assert str(e.value) == 'HTTP 404 (HTTP status code 404, SR code 40400)'


async def test_error_without_retry_after_is_unchanged():
    from unittest.mock import AsyncMock

    rest_client = _retry_after_rest_client()
    rest_client.session.request = AsyncMock(side_effect=[_response(404)])

    with pytest.raises(SchemaRegistryError) as e:
        await rest_client.send_request('schemas/ids/1', method='GET')

    assert (e.value.http_status_code, e.value.error_code, e.value.error_message) == (404, 40400, 'HTTP 404')
    assert e.value.retry_after is None


async def test_error_with_unparseable_body_carries_retry_after():
    from unittest.mock import AsyncMock

    rest_client = _retry_after_rest_client({'max.retries': 0})
    rest_client.session.request = AsyncMock(side_effect=[_response(503, retry_after='1', content=b'busy')])

    with pytest.raises(SchemaRegistryError) as e:
        await rest_client.send_request('subjects', method='GET')

    assert (e.value.error_code, e.value.retry_after) == (-1, 1.0)


async def test_retry_after_then_failover_to_next_url():
    from unittest.mock import AsyncMock, patch

    rest_client = _retry_after_rest_client({'url': f'{TEST_URL},{SECOND_URL}', 'max.retries': 1})

    def respond(method, url, **kwargs):
        return _response(429, retry_after='1') if url.startswith(TEST_URL) else _response(200)

    rest_client.session.request = AsyncMock(side_effect=respond)

    with patch(RETRY_SLEEP, new_callable=AsyncMock) as sleep:
        assert await rest_client.send_request('subjects', method='GET') == SUBJECTS

    urls = [call.kwargs['url'] for call in rest_client.session.request.call_args_list]
    assert urls == [TEST_URL + '/subjects'] * 2 + [SECOND_URL + '/subjects']
    [delay] = _sleeps(sleep)  # failover itself doesn't wait
    assert 1.0 <= delay <= 1.1
