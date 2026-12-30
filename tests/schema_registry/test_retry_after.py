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
"""Tests for the Retry-After helpers shared by the sync and async clients."""

import math
import random
from datetime import datetime, timezone

import pytest

from confluent_kafka.schema_registry.common._httpx_compat import httpx
from confluent_kafka.schema_registry.common.schema_registry_client import (
    _parse_retry_after,
    _retry_after_from,
    _retry_delay,
    full_jitter,
)
from confluent_kafka.schema_registry.error import SchemaRegistryError

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize('value, expected', [('0', 0.0), ('120', 120.0), (' 5\t', 5.0), ('007', 7.0)])
def test_parse_seconds(value, expected):
    assert _parse_retry_after(value, NOW) == expected


@pytest.mark.parametrize('value', ['9' * 16, '9' * 5000])  # 5000 digits is past int()'s limit
def test_parse_huge_seconds_is_infinite(value):
    assert _parse_retry_after(value, NOW) == math.inf


# int() accepts a sign, underscores and non-ASCII digits; the header doesn't
@pytest.mark.parametrize('value', [None, '', '-5', '1.5', '5s', '1_0', '٣', 'soon', '1, 30'])
def test_parse_invalid_is_none(value):
    assert _parse_retry_after(value, NOW) is None


@pytest.mark.parametrize(
    'value',
    [
        'Thu, 01 Jan 2026 12:00:30 GMT',
        'Thursday, 01-Jan-26 12:00:30 GMT',
        'Thu Jan  1 12:00:30 2026',
        'Thu, 01 Jan 2026 14:00:30 +0200',
    ],
)
def test_parse_http_date(value):
    assert _parse_retry_after(value, NOW) == 30.0


def test_parse_past_date_is_zero():
    assert _parse_retry_after('Thu, 01 Jan 2026 11:59:00 GMT', NOW) == 0.0


@pytest.mark.parametrize('value', ['Thu, 32 Jan 2026 12:00:30 GMT', '2026-01-01T12:00:30Z'])
def test_parse_invalid_date_is_none(value):
    assert _parse_retry_after(value, NOW) is None


@pytest.mark.parametrize(
    'headers, expected',
    [
        ({'Retry-After': '5'}, 5.0),
        ({}, None),
        ([('Retry-After', '2'), ('Retry-After', '30')], 2.0),  # get() would join them into "2, 30"
    ],
)
def test_retry_after_from(headers, expected):
    assert _retry_after_from(httpx.Headers(headers)) == expected


def test_retry_after_from_never_raises():
    class Broken:
        def get_list(self, name):
            raise RuntimeError('broken')

    assert _retry_after_from(Broken()) is None


@pytest.mark.parametrize('retry_after', [None, 0.0])
def test_delay_without_hint_is_the_usual_backoff(retry_after):
    random.seed(1)
    expected = [full_jitter(1000, 20000, i) for i in range(5)]
    random.seed(1)
    assert [_retry_delay(1000, 20000, i, retry_after) for i in range(5)] == expected


def test_delay_is_retry_after_plus_up_to_ten_percent():
    random.seed(1)
    delays = {_retry_delay(1000, 20000, 0, 1.0) for _ in range(2000)}
    assert min(delays) == 1000 and max(delays) == 1100


@pytest.mark.parametrize('retry_after', [2.0, math.inf])
def test_delay_at_or_over_the_maximum_is_just_below_it(retry_after):
    random.seed(1)
    delays = {_retry_delay(1000, 2000, 0, retry_after) for _ in range(2000)}
    assert min(delays) == 1800 and max(delays) == 2000


def test_delay_near_the_maximum_never_exceeds_it():
    random.seed(1)
    assert max(_retry_delay(1000, 2000, 0, 1.95) for _ in range(2000)) == 2000


@pytest.mark.parametrize('maximum', [0, -5])
def test_delay_is_never_negative(maximum):
    assert _retry_delay(1000, maximum, 0, 5.0) == 0


def test_error_retry_after():
    assert SchemaRegistryError(404, 40403, 'not found').retry_after is None
    error = SchemaRegistryError(429, 42900, 'slow down', retry_after=5.0)
    assert error.retry_after == 5.0
    assert str(error) == 'slow down (HTTP status code 429, SR code 42900)'


def test_error_subclass_with_old_init():
    class AppError(SchemaRegistryError):
        def __init__(self, http_status_code, error_code, error_message):
            super().__init__(http_status_code, error_code, error_message)

    error = AppError(503, 50301, 'busy')
    assert (error.http_status_code, error.retry_after) == (503, None)
    assert str(error) == 'busy (HTTP status code 503, SR code 50301)'
