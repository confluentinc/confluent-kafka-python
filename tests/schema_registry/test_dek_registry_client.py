#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2026 Confluent Inc.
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

from unittest import mock

import pytest

from confluent_kafka.schema_registry.common._httpx_compat import httpx
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.schema_registry.rules.encryption.dek_registry.dek_registry_client import (
    DekAlgorithm,
    DekRegistryClient,
)

BASE_URL = 'https://sr.example.com'
KEKS_PREFIX = '/dek-registry/v1/keks/'

# A kek name carrying enough '..' segments to climb out of /dek-registry/v1/keks/.
TRAVERSAL_NAME = 'kek/../../../subjects/victim/versions/latest'
TRAVERSAL_NAME_ENCODED = 'kek%2F..%2F..%2F..%2Fsubjects%2Fvictim%2Fversions%2Flatest'

DEK_RESPONSE = {
    'kekName': 'kek',
    'subject': 'subject1',
    'version': 1,
    'algorithm': 'AES256_GCM',
    'encryptedKeyMaterial': 'AAAA',
    'deleted': False,
}


def _resolved(path):
    # The join _RestClient.send_http_request() does; httpx resolves dot segments.
    return str(httpx.URL('/'.join([BASE_URL, path.lstrip('/')])))


def test_get_dek_keeps_kek_name_in_one_path_segment():
    client = DekRegistryClient({'url': BASE_URL})
    with mock.patch.object(client._rest_client, 'get', return_value=DEK_RESPONSE) as get:
        client.get_dek(TRAVERSAL_NAME, 'subject1', DekAlgorithm.AES256_GCM, 1)

    path = get.call_args[0][0]
    assert path == KEKS_PREFIX + TRAVERSAL_NAME_ENCODED + '/deks/subject1/versions/1'
    assert _resolved(path).startswith(BASE_URL + KEKS_PREFIX)


def test_register_dek_keeps_kek_name_in_one_path_segment():
    client = DekRegistryClient({'url': BASE_URL})
    with mock.patch.object(client._rest_client, 'post', return_value=DEK_RESPONSE) as post:
        client.register_dek(TRAVERSAL_NAME, 'subject1', 'AAAA', DekAlgorithm.AES256_GCM, 1)

    path = post.call_args[0][0]
    assert path == KEKS_PREFIX + TRAVERSAL_NAME_ENCODED + '/deks/subject1'
    assert _resolved(path).startswith(BASE_URL + KEKS_PREFIX)


def test_register_dek_405_fallback_keeps_kek_name_in_one_path_segment():
    client = DekRegistryClient({'url': BASE_URL})
    responses = [SchemaRegistryError(405, -1, 'Method Not Allowed'), DEK_RESPONSE]

    def post(path, body, **kwargs):
        result = responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    with mock.patch.object(client._rest_client, 'post', side_effect=post) as mocked:
        client.register_dek(TRAVERSAL_NAME, 'subject1', 'AAAA', DekAlgorithm.AES256_GCM, 1)

    path = mocked.call_args[0][0]
    assert path == KEKS_PREFIX + TRAVERSAL_NAME_ENCODED + '/deks'
    assert _resolved(path).startswith(BASE_URL + KEKS_PREFIX)


@pytest.mark.parametrize('name', ['kek/../../x', 'kek/sub', '../../../x', 'kek/..%2F..'])
def test_get_dek_kek_name_cannot_reach_another_endpoint(name):
    client = DekRegistryClient({'url': BASE_URL})
    with mock.patch.object(client._rest_client, 'get', return_value=DEK_RESPONSE) as get:
        client.get_dek(name, 'subject1', DekAlgorithm.AES256_GCM, 1)

    assert _resolved(get.call_args[0][0]).startswith(BASE_URL + KEKS_PREFIX)
