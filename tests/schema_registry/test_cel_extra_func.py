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
"""
Tests for the isUri and isUriRef CEL functions, evaluated through CEL rules.
"""

import celpy
import pytest

from confluent_kafka.schema_registry.rules.cel.cel_validator import CelValidator
from confluent_kafka.schema_registry.serde import RuleError, ValidationRule


def evaluate(expr, value):
    return CelValidator().execute(ValidationRule("r", None, expr, None), None, value)


@pytest.mark.parametrize(
    "value",
    [
        "https://example.com/",
        "https://example.com/a?q=1#top",
        # An empty path after an authority
        "https://example.com",
        "https://example.com?q=1",
        "https://example.com#top",
        "https://[::1]:8080",
        # No authority, or an empty one before a path
        "mailto:a@example.com",
        "urn:isbn:0451450523",
        "file:///etc/hosts",
        # Neither an authority nor a path
        "magnet:?xt=urn:btih:c12fe1c06bba254a9dc9f519b335aa7c1367a88a",
        "about:",
        # Not valid in RFC 3986, but always accepted
        "https://example.com/a b",
    ],
)
def test_is_uri_accepts(value):
    assert evaluate("this.isUri()", value) is True


@pytest.mark.parametrize(
    "value",
    [
        "",
        "example.com",
        "a/b",
        "page#top",
        "//example.com/a",
        "https://",
        "https://?q=1",
        "https://#top",
        # Characters that RFC 3986 does not allow
        "Note: call back",
        "mailto:a b@example.com",
        "urn:isbn:%zz",
        "urn:isbn:1\n",
        "https://example.com#a#b",
    ],
)
def test_is_uri_rejects(value):
    assert evaluate("this.isUri()", value) is False


@pytest.mark.parametrize(
    "value",
    [
        "",
        "a/b",
        "./a/b",
        "//example.com/a",
        "https://example.com/a#top",
        # A fragment on a relative reference, or after an empty path
        "page#top",
        "./a/b#c",
        "#top",
        "?q=1#top",
        "//example.com/a#top",
        "https://example.com#top",
        # Not valid in RFC 3986, but always accepted
        "a b",
        "https://example.com/a b#top",
    ],
)
def test_is_uri_ref_accepts(value):
    assert evaluate("this.isUriRef()", value) is True


@pytest.mark.parametrize("value", ["a b#top", "page#a b", "page#a#b", "page#%zz"])
def test_is_uri_ref_rejects_fragment_with_invalid_characters(value):
    assert evaluate("this.isUriRef()", value) is False


@pytest.mark.parametrize("func", ["isUri", "isUriRef"])
@pytest.mark.parametrize("value", [5, True, b"https://example.com/"])
def test_non_string_argument_is_an_error(func, value):
    with pytest.raises(RuleError) as exc_info:
        evaluate(f"this.{func}()", value)
    assert isinstance(exc_info.value.__cause__, celpy.CELEvalError)
    assert "invalid argument, expected string" in str(exc_info.value.__cause__)
