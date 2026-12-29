#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2024 Confluent Inc.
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

from confluent_kafka.schema_registry.common import json_schema


# Numeric hosts so resolution needs no network; schemes other than http(s)
# are rejected before any lookup.
@pytest.mark.parametrize(
    "uri",
    [
        "http://169.254.169.254/latest/meta-data/",
        "http://127.0.0.1:8080/internal",
        "http://10.0.0.5/schema",
        "http://[::1]/schema",
        "http://[::ffff:127.0.0.1]/schema",
        "http://100.64.0.1/schema",
        "file:///etc/passwd",
        "gopher://127.0.0.1/x",
    ],
)
def test_retrieve_via_httpx_refuses_non_public(uri):
    with mock.patch.object(json_schema.httpx, "Client") as client:
        with pytest.raises(ValueError):
            json_schema._retrieve_via_httpx(uri)
        client.assert_not_called()


def test_retrieve_via_httpx_allows_public_host():
    response = mock.Mock()
    response.json.return_value = {"type": "object"}

    def gai(host, port, *args, **kwargs):
        return [(2, 1, 6, "", ("93.184.216.34", port))]

    client = mock.MagicMock()
    client.__enter__.return_value.get.return_value = response
    with (
        mock.patch.object(json_schema.socket, "getaddrinfo", side_effect=gai),
        mock.patch.object(json_schema.httpx, "Client", return_value=client) as client_cls,
    ):
        json_schema._retrieve_via_httpx("http://schemas.example.com/draft-07/schema")
        # The connection is pinned to the validated address, with the
        # original host kept for virtual hosting and TLS, and proxy
        # environment variables ignored so nothing resolves the host again.
        client_cls.assert_called_once_with(follow_redirects=False, trust_env=False)
        client.__enter__.return_value.get.assert_called_once_with(
            "http://93.184.216.34/draft-07/schema",
            headers={"Host": "schemas.example.com"},
            extensions={"sni_hostname": "schemas.example.com"},
        )


def test_retrieve_via_httpx_dns_rebinding_cannot_reach_private():
    # The guard resolves the host once. A rebinding name answers public
    # first and private afterwards, so the fetch must use the validated
    # public address and never resolve the name a second time.
    response = mock.Mock()
    response.json.return_value = {"type": "object"}
    answers = iter(["93.184.216.34", "127.0.0.1"])

    def gai(host, port, *args, **kwargs):
        return [(2, 1, 6, "", (next(answers), port))]

    client = mock.MagicMock()
    client.__enter__.return_value.get.return_value = response
    with (
        mock.patch.object(json_schema.socket, "getaddrinfo", side_effect=gai),
        mock.patch.object(json_schema.httpx, "Client", return_value=client),
    ):
        json_schema._retrieve_via_httpx("http://rebind.example/schema.json")
        url = client.__enter__.return_value.get.call_args[0][0]
        assert url == "http://93.184.216.34/schema.json"
