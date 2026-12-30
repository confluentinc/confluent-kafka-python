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
import re
from unittest.mock import AsyncMock

import pytest

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.common._httpx_compat import BasicAuth, Response
from confluent_kafka.schema_registry.common.schema_registry_client import normalize_identity_pool

TEST_URL = 'http://SchemaRegistry:65534'
TEST_USERNAME = 'sr_user'
TEST_USER_PASSWORD = 'sr_user_secret'
TEST_POOL = 'sr_pool'
TEST_CLUSTER = 'lsrc-1234'
TEST_SCOPE = 'sr_scope'
TEST_ENDPOINT = 'http://oauth_endpoint'

"""
Tests to ensure all configurations are handled correctly.

"""


def test_config_url_invalid():
    conf = {'url': 'htt://SchemaRegistry:65534'}
    with pytest.raises(ValueError) as e:
        AsyncSchemaRegistryClient(conf)
    assert e.match('Invalid url htt://SchemaRegistry:65534')


def test_config_url_invalid_type():
    conf = {'url': dict()}
    with pytest.raises(TypeError, match="url must be a str," " not <(.*)>$"):
        AsyncSchemaRegistryClient(conf)


def test_config_url_none():
    conf = {}
    with pytest.raises(ValueError, match="Missing required configuration" " property url"):
        AsyncSchemaRegistryClient(conf)


def test_config_url_trailing_slash():
    conf = {'url': 'http://SchemaRegistry:65534/'}
    test_client = AsyncSchemaRegistryClient(conf)
    assert test_client._rest_client.base_urls == [TEST_URL]


@pytest.mark.asyncio
async def test_config_url_no_double_slash():
    conf = {'url': 'http://SchemaRegistry:65534/'}
    test_client = AsyncSchemaRegistryClient(conf)
    mock_response = Response(200, json={'subject': 'test'})
    test_client._rest_client.session.request = AsyncMock(return_value=mock_response)
    await test_client._rest_client.send_request('/subjects', method='GET')
    called_url = test_client._rest_client.session.request.call_args.kwargs['url']
    # Ensure no double slashes exist beyond the scheme (http://)
    assert '//' not in re.sub(r'^https?://', '', called_url)


def test_config_ssl_key_no_certificate():
    conf = {'url': TEST_URL, 'ssl.key.location': '/ssl/keys/client'}
    with pytest.raises(
        ValueError,
        match="ssl.certificate.location required" " when configuring ssl.key.location" " or ssl.key.password",
    ):
        AsyncSchemaRegistryClient(conf)


def test_config_ssl_password_no_certificate():
    conf = {'url': TEST_URL, 'ssl.key.password': 'sesame'}
    with pytest.raises(
        ValueError,
        match="ssl.certificate.location required" " when configuring ssl.key.location" " or ssl.key.password",
    ):
        AsyncSchemaRegistryClient(conf)


def test_config_auth_url():
    conf = {'url': 'http://' + TEST_USERNAME + ":" + TEST_USER_PASSWORD + '@SchemaRegistry:65534'}
    test_client = AsyncSchemaRegistryClient(conf)
    assert (
        test_client._rest_client.session.auth._auth_header == BasicAuth(TEST_USERNAME, TEST_USER_PASSWORD)._auth_header
    )


@pytest.mark.asyncio
async def test_config_auth_url_credentials_not_sent_in_url():
    conf = {'url': 'http://' + TEST_USERNAME + ":" + TEST_USER_PASSWORD + '@SchemaRegistry:65534'}
    test_client = AsyncSchemaRegistryClient(conf)
    assert test_client._rest_client.base_urls == [TEST_URL]

    mock_response = Response(200, json={'subject': 'test'})
    test_client._rest_client.session.request = AsyncMock(return_value=mock_response)
    await test_client._rest_client.send_request('/subjects', method='GET')
    called_url = test_client._rest_client.session.request.call_args.kwargs['url']
    assert called_url == TEST_URL + '/subjects'
    assert (
        test_client._rest_client.session.auth._auth_header == BasicAuth(TEST_USERNAME, TEST_USER_PASSWORD)._auth_header
    )


def test_config_auth_url_username_only():
    conf = {'url': 'http://' + TEST_USERNAME + '@SchemaRegistry:65534'}
    test_client = AsyncSchemaRegistryClient(conf)
    assert test_client._rest_client.base_urls == [TEST_URL]
    assert test_client._rest_client.session.auth._auth_header == BasicAuth(TEST_USERNAME, '')._auth_header


def test_config_auth_url_and_userinfo():
    conf = {
        'url': 'http://' + TEST_USERNAME + ":" + TEST_USER_PASSWORD + '@SchemaRegistry:65534',
        'basic.auth.credentials.source': 'user_info',
        'basic.auth.user.info': TEST_USERNAME + ":" + TEST_USER_PASSWORD,
    }

    with pytest.raises(
        ValueError,
        match="basic.auth.user.info configured with"
        " userinfo credentials in the URL."
        " Remove userinfo credentials from the"
        " url or remove basic.auth.user.info"
        " from the configuration",
    ):
        AsyncSchemaRegistryClient(conf)


def test_config_auth_userinfo():
    conf = {'url': TEST_URL, 'basic.auth.user.info': TEST_USERNAME + ':' + TEST_USER_PASSWORD}

    test_client = AsyncSchemaRegistryClient(conf)
    assert (
        test_client._rest_client.session.auth._auth_header == BasicAuth(TEST_USERNAME, TEST_USER_PASSWORD)._auth_header
    )


def test_config_auth_userinfo_invalid():
    conf = {'url': TEST_URL, 'basic.auth.user.info': 'lookmanocolon'}

    with pytest.raises(ValueError, match="basic.auth.user.info must be in the" " form of {username}:{password}$"):
        AsyncSchemaRegistryClient(conf)


def test_bearer_config():
    conf = {'url': TEST_URL, 'bearer.auth.credentials.source': "OAUTHBEARER"}

    with pytest.raises(
        ValueError, match=r"Missing required bearer configuration properties: bearer.auth.logical.cluster"
    ):
        AsyncSchemaRegistryClient(conf)


def test_oauth_bearer_config_missing():
    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
    }

    with pytest.raises(ValueError, match=r"Missing required OAuth configuration properties: (.*)"):
        AsyncSchemaRegistryClient(conf)


def test_oauth_bearer_config_invalid():
    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': 1,
    }

    with pytest.raises(TypeError, match=r"identity pool id must be a str or list, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': 1,
        'bearer.auth.identity.pool.id': TEST_POOL,
    }

    with pytest.raises(TypeError, match=r"logical cluster must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.client.id': 1,
        'bearer.auth.client.secret': TEST_USER_PASSWORD,
        'bearer.auth.scope': TEST_SCOPE,
        'bearer.auth.issuer.endpoint.url': TEST_ENDPOINT,
    }

    with pytest.raises(TypeError, match=r"bearer.auth.client.id must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.client.id': TEST_USERNAME,
        'bearer.auth.client.secret': 1,
        'bearer.auth.scope': TEST_SCOPE,
        'bearer.auth.issuer.endpoint.url': TEST_ENDPOINT,
    }

    with pytest.raises(TypeError, match=r"bearer.auth.client.secret must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.client.id': TEST_USERNAME,
        'bearer.auth.client.secret': TEST_USER_PASSWORD,
        'bearer.auth.scope': 1,
        'bearer.auth.issuer.endpoint.url': TEST_ENDPOINT,
    }

    with pytest.raises(TypeError, match=r"bearer.auth.scope must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.client.id': TEST_USERNAME,
        'bearer.auth.client.secret': TEST_USER_PASSWORD,
        'bearer.auth.scope': TEST_SCOPE,
        'bearer.auth.issuer.endpoint.url': 1,
    }

    with pytest.raises(TypeError, match=r"bearer.auth.issuer.endpoint.url must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)


def test_oauth_bearer_config_valid():
    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.client.id': TEST_USERNAME,
        'bearer.auth.client.secret': TEST_USER_PASSWORD,
        'bearer.auth.scope': TEST_SCOPE,
        'bearer.auth.issuer.endpoint.url': TEST_ENDPOINT,
    }

    client = AsyncSchemaRegistryClient(conf)

    assert client._rest_client.bearer_field_provider.client.client_id == TEST_USERNAME
    assert client._rest_client.bearer_field_provider.client.client_secret == TEST_USER_PASSWORD
    assert client._rest_client.bearer_field_provider.client.scope == TEST_SCOPE
    assert client._rest_client.bearer_field_provider.token_endpoint == TEST_ENDPOINT


def test_oauth_bearer_azure_imds_config_invalid():
    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': 1,
    }

    with pytest.raises(TypeError, match=r"identity pool id must be a str or list, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
        'bearer.auth.logical.cluster': 1,
        'bearer.auth.identity.pool.id': TEST_POOL,
    }

    with pytest.raises(TypeError, match=r"logical cluster must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.issuer.endpoint.url': 1,
    }

    with pytest.raises(TypeError, match=r"bearer.auth.issuer.endpoint.url must be a str, not (.*)"):
        AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
        'bearer.auth.issuer.endpoint.url': 'http://[wrong_url',
    }

    with pytest.raises(ValueError, match=r"Failed to parse token endpoint URL: (.*)"):
        AsyncSchemaRegistryClient(conf)

    for url in [{'bearer.auth.issuer.endpoint.url': 'http://test'}, {}]:
        conf = {
            'url': TEST_URL,
            'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
            'bearer.auth.logical.cluster': TEST_CLUSTER,
            'bearer.auth.identity.pool.id': TEST_POOL,
            'bearer.auth.issuer.endpoint.query': 1,
            **url,
        }

        with pytest.raises(TypeError, match=r"bearer.auth.issuer.endpoint.query must be a str, not (.*)"):
            AsyncSchemaRegistryClient(conf)

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
        'bearer.auth.logical.cluster': TEST_CLUSTER,
        'bearer.auth.identity.pool.id': TEST_POOL,
    }

    with pytest.raises(ValueError, match=r"bearer.auth.issuer.endpoint.query must be provided (.*)"):
        AsyncSchemaRegistryClient(conf)


def test_oauth_bearer_azure_imds_config_valid():
    expected_token_endpoints = {
        'http://alias': 'http://alias',
        '': 'http://169.254.169.254/metadata/identity/oauth2/token',
    }
    query = 'resource=api://test&api-version=2018-02-01'

    for url in [{'bearer.auth.issuer.endpoint.url': 'http://alias'}, {}]:
        conf = {
            'url': TEST_URL,
            'bearer.auth.credentials.source': "OAUTHBEARER_AZURE_IMDS",
            'bearer.auth.logical.cluster': TEST_CLUSTER,
            'bearer.auth.identity.pool.id': TEST_POOL,
            'bearer.auth.issuer.endpoint.query': query,
            **url,
        }

        client = AsyncSchemaRegistryClient(conf)
        if 'bearer.auth.issuer.endpoint.url' in url:
            expected_token_endpoint = expected_token_endpoints[url['bearer.auth.issuer.endpoint.url']]
        else:
            expected_token_endpoint = expected_token_endpoints['']
        expected_token_endpoint += f'?{query}'

        assert client._rest_client.bearer_field_provider.token_endpoint == expected_token_endpoint


def test_static_bearer_config():
    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': 'STATIC_TOKEN',
        'bearer.auth.logical.cluster': 'lsrc',
        'bearer.auth.identity.pool.id': 'pool_id',
    }

    with pytest.raises(ValueError, match='Missing bearer.auth.token'):
        AsyncSchemaRegistryClient(conf)


def test_custom_bearer_config():
    conf = {'url': TEST_URL, 'bearer.auth.credentials.source': 'CUSTOM'}

    with pytest.raises(ValueError, match='Missing required custom OAuth configuration properties:'):
        AsyncSchemaRegistryClient(conf)


def test_custom_bearer_config_valid():
    def custom_function(config: dict):
        return {}

    custom_config = {}

    conf = {
        'url': TEST_URL,
        'bearer.auth.credentials.source': 'CUSTOM',
        'bearer.auth.custom.provider.function': custom_function,
        'bearer.auth.custom.provider.config': custom_config,
    }

    client = AsyncSchemaRegistryClient(conf)

    assert client._rest_client.bearer_field_provider.custom_function == custom_function
    assert client._rest_client.bearer_field_provider.custom_config == custom_config


def test_config_unknown_prop():
    conf = {
        'url': TEST_URL,
        'basic.auth.credentials.source': 'SASL_INHERIT',
        'sasl.username': 'user_sasl',
        'sasl.password': 'secret_sasl',
        'invalid.conf': 1,
        'invalid.conf2': 2,
    }

    with pytest.raises(ValueError, match=r"Unrecognized properties: (.*)"):
        AsyncSchemaRegistryClient(conf)


def test_normalize_identity_pool_none():
    assert normalize_identity_pool(None) is None


def test_normalize_identity_pool_string():
    assert normalize_identity_pool("pool-abc,pool-def") == "pool-abc,pool-def"


def test_normalize_identity_pool_list():
    assert normalize_identity_pool(["pool-abc", "pool-def"]) == "pool-abc,pool-def"
