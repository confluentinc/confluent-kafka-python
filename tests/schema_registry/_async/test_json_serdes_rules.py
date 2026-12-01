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
Tests for JSON serdes that depend on the rules extra (tink/celpy) and are
excluded from collection on free-threaded builds -- see
tests/schema_registry/conftest.py.
"""

import base64
import copy
import json
from unittest import mock

import pytest

from confluent_kafka.schema_registry import (
    AsyncSchemaRegistryClient,
    Metadata,
    MetadataProperties,
    MetadataTags,
    Schema,
)
from confluent_kafka.schema_registry.json_schema import AsyncJSONDeserializer, AsyncJSONSerializer
from confluent_kafka.schema_registry.rules.cel.cel_executor import CelExecutor
from confluent_kafka.schema_registry.rules.cel.cel_field_executor import CelFieldExecutor
from confluent_kafka.schema_registry.rules.dlq.dlq_action import FieldRedactionExecutor
from confluent_kafka.schema_registry.rules.encryption.awskms.aws_driver import AwsKmsDriver
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import (
    Cryptor,
    EncryptionExecutor,
    FieldEncryptionExecutor,
)
from confluent_kafka.schema_registry.rules.encryption.gcpkms.gcp_driver import GcpKmsDriver
from confluent_kafka.schema_registry.rules.encryption.hcvault.hcvault_driver import HcVaultKmsDriver
from confluent_kafka.schema_registry.rules.encryption.localkms.local_driver import LocalKmsDriver
from confluent_kafka.schema_registry.rules.jsonata.jsonata_executor import JsonataExecutor
from confluent_kafka.schema_registry.schema_registry_client import (
    Rule,
    RuleKind,
    RuleMode,
    RuleParams,
    RuleSet,
    SchemaReference,
    ServerConfig,
)
from confluent_kafka.schema_registry.serde import RuleConditionError, RuleError
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError
from tests.schema_registry._async.test_avro_serdes_rules import FakeClock

_BASE_URL = "mock://"
# _BASE_URL = "http://localhost:8081"
_TOPIC = "topic1"
_SUBJECT = _TOPIC + "-value"


@pytest.fixture(autouse=True)
async def run_before_and_after_tests(tmpdir):
    """Fixture to execute asserts before and after a test is run"""
    # Setup: fill with any logic you want
    CelExecutor.register()
    CelFieldExecutor.register()
    AwsKmsDriver.register()
    AzureKmsDriver.register()
    GcpKmsDriver.register()
    HcVaultKmsDriver.register()
    JsonataExecutor.register()
    LocalKmsDriver.register()

    yield  # this is where the testing happens

    # Teardown : fill with any logic you want
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    try:
        await client.delete_subject(_SUBJECT, True)
    except Exception:
        pass
    subjects = await client.get_subjects()
    for subject in subjects:
        try:
            await client.delete_subject(subject, True)
        except Exception:
            pass


async def test_json_cel_condition():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.stringField == 'hi'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_cel_condition_fail():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.stringField != 'hi'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with pytest.raises(SerializationError) as e:
        await ser(obj, ser_ctx)

    assert isinstance(e.value.__cause__, RuleConditionError)


async def test_json_cel_condition_ignore_fail():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.stringField != 'hi'",
        None,
        "NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_cel_field_transform():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'stringField' ; value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi-suffix',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_with_nullable():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": ["string", "null"], "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'stringField' ; value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi-suffix',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_with_def():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "additionalProperties": False,
        "definitions": {
            "Address": {
                "additionalProperties": False,
                "properties": {
                    "doornumber": {"type": "integer"},
                    "doorpin": {"confluent:tags": ["PII"], "type": "string"},
                },
                "type": "object",
            }
        },
        "properties": {
            "address": {"$ref": "#/definitions/Address"},
            "name": {"confluent:tags": ["PII"], "type": "string"},
        },
        "title": "Sample Event",
        "type": "object",
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        ["PII"],
        None,
        "value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'name': 'bob', 'address': {'doornumber': 123, 'doorpin': '1234'}}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {'name': 'bob-suffix', 'address': {'doornumber': 123, 'doorpin': '1234-suffix'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_all_of():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "pins": {
                "type": "object",
                "allOf": [
                    {"properties": {"pin": {"confluent:tags": ["PII"], "type": ["string", "null"]}}},
                    {"properties": {"npin": {"confluent:tags": ["PII"], "type": ["string", "null"]}}},
                ],
            }
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        ["PII"],
        None,
        "value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'pins': {'pin': 'P123456789', 'npin': 'NP00012345678'}}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {'pins': {'pin': 'P123456789-suffix', 'npin': 'NP00012345678-suffix'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_nested_any_of():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "pins": {
                "type": "object",
                "anyOf": [
                    {"properties": {"pin": {"confluent:tags": ["PII"], "type": ["string", "null"]}}},
                    {"properties": {"npin": {"confluent:tags": ["PII"], "type": ["string", "null"]}}},
                ],
            }
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        ["PII"],
        None,
        "value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'pins': {'pin': 'P123456789', 'npin': 'NP00012345678'}}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {'pins': {'pin': 'P123456789-suffix', 'npin': 'NP00012345678-suffix'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_sibling_any_of():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "pins": {
                "type": "object",
                "anyOf": [
                    {"required": ["pin"]},
                    {"required": ["npin"]},
                ],
                "properties": {
                    "pin": {"confluent:tags": ["PII"], "type": ["string", "null"]},
                    "npin": {"confluent:tags": ["PII"], "type": ["string", "null"]},
                },
            }
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        ["PII"],
        None,
        "value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'pins': {'pin': 'P123456789', 'npin': 'NP00012345678'}}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {'pins': {'pin': 'P123456789-suffix', 'npin': 'NP00012345678-suffix'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_complex():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "arrayField": {"type": "array", "items": {"type": "string"}},
            "objectField": {"type": "object", "properties": {"stringField": {"type": "string"}}},
            "unionField": {"oneOf": [{"type": "null"}, {"type": "string"}], "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "typeName == 'STRING' ; value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'arrayField': ['a', 'b', 'c'], 'objectField': {'stringField': 'hello'}, 'unionField': 'world'}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {
        'arrayField': ['a-suffix', 'b-suffix', 'c-suffix'],
        'objectField': {'stringField': 'hello-suffix'},
        'unionField': 'world-suffix',
    }
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_transform_complex_with_none():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "arrayField": {"type": "array", "items": {"type": "string"}},
            "objectField": {"type": "object", "properties": {"stringField": {"type": "string"}}},
            "unionField": {"oneOf": [{"type": "null"}, {"type": "string"}], "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "typeName == 'STRING' ; value + '-suffix'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {'arrayField': ['a', 'b', 'c'], 'objectField': {'stringField': 'hello'}, 'unionField': None}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = {
        'arrayField': ['a-suffix', 'b-suffix', 'c-suffix'],
        'objectField': {'stringField': 'hello-suffix'},
        'unionField': None,
    }
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_json_cel_field_condition():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'stringField' ; value == 'hi'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_cel_field_condition_fail():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'stringField' ; value != 'hi'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with pytest.raises(SerializationError) as e:
        await ser(obj, ser_ctx)
    assert isinstance(e.value.__cause__, RuleConditionError)


async def test_json_encryption():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # reset encrypted fields
    assert obj['stringField'] != 'hi'
    obj['stringField'] = 'hi'
    obj['bytesField'] = base64.b64encode(b'foobar').decode('utf-8')

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_payloadencryption():
    executor = EncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"type": "string", "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT_PAYLOAD",
        None,
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_encryption_with_union():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"oneOf": [{"type": "null"}, {"type": "string"}], "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1-union", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # reset encrypted fields
    assert obj['stringField'] != 'hi'
    obj['stringField'] = 'hi'
    obj['bytesField'] = base64.b64encode(b'foobar').decode('utf-8')

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_encryption_with_union_of_refs():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "properties": {
            "messageType": {"type": "string"},
            "version": {"type": "string"},
            "payload": {
                "type": "object",
                "oneOf": [{"$ref": "#/$defs/authentication_request"}, {"$ref": "#/$defs/authentication_status"}],
            },
        },
        "required": ["payload", "messageType", "version"],
        "$defs": {
            "authentication_request": {
                "properties": {
                    "messageId": {"type": "string", "confluent:tags": ["PII"]},
                    "timestamp": {"type": "integer", "minimum": 0},
                    "requestId": {"type": "string"},
                },
                "required": ["messageId", "timestamp"],
            },
            "authentication_status": {
                "properties": {
                    "messageId": {"type": "string", "confluent:tags": ["PII"]},
                    "authType": {"type": ["string", "null"]},
                },
                "required": ["messageId", "authType"],
            },
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {
        "messageType": "authentication_request",
        "version": "1.0",
        "payload": {"messageId": "12345", "timestamp": 1757410647},
    }

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # reset encrypted fields
    assert obj['payload']['messageId'] != '12345'
    obj['payload']['messageId'] = '12345'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_encryption_with_references():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "properties": {
            "intField": {"type": "integer"},
            "doubleField": {"type": "number"},
            "stringField": {"oneOf": [{"type": "null"}, {"type": "string"}], "confluent:tags": ["PII"]},
            "booleanField": {"type": "boolean"},
            "bytesField": {"type": "string", "contentEncoding": "base64", "confluent:tags": ["PII"]},
        },
    }
    await client.register_schema('ref', Schema(json.dumps(schema), "JSON"))

    schema = {"type": "object", "properties": {"otherField": {"$ref": "ref"}}}
    refs = [SchemaReference('ref', 'ref', 1)]
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1-ref", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", refs, None, RuleSet(None, [rule])))

    nested = {
        'intField': 123,
        'doubleField': 45.67,
        'stringField': 'hi',
        'booleanField': True,
        'bytesField': base64.b64encode(b'foobar').decode('utf-8'),
    }
    obj = {'otherField': nested}
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # reset encrypted fields
    assert obj['otherField']['stringField'] != 'hi'
    obj['otherField']['stringField'] = 'hi'
    obj['otherField']['bytesField'] = base64.b64encode(b'foobar').decode('utf-8')

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


def _variant_schema(profile_schema):
    return {"type": "object", "properties": {"id": {"type": "string"}, "profile": profile_schema}}


async def _new_encryption_serializer(schema, tag, metadata=None):
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        [tag] if tag else [],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], metadata, RuleSet(None, [rule])))
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    return executor, client, ser


async def _check_json_encryption_rejected(schema, objs, metadata=None, tag="PII", type_name="ANY"):
    _, _, ser = await _new_encryption_serializer(schema, tag, metadata)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    for obj in objs:
        with pytest.raises(SerializationError) as e:
            await ser(obj, ser_ctx)
        assert isinstance(e.value.__cause__, RuleError)
        assert type_name in str(e.value.__cause__)
        assert "not supported for encryption" in str(e.value.__cause__)


async def _check_json_encryption_round_trip(schema, tag, obj, expected_encryptions):
    executor, client, ser = await _new_encryption_serializer(schema, tag)
    rule_conf = {'secret': 'mysecret'}
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    expected = copy.deepcopy(obj)
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        obj_bytes = await ser(obj, ser_ctx)
    assert encrypt.call_count == expected_encryptions

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj2 == expected
    return obj_bytes


async def test_json_encryption_variant():
    schema = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "properties": {"payload": {"confluent:tags": ["PII"]}},
        "title": "Doc",
        "type": "object",
    }
    await _check_json_encryption_rejected(schema, [{"payload": {"name": "alice"}}])


async def test_json_encryption_variant_untagged_rule():
    # A rule with no tags reaches the {} field too, and rejects it
    await _check_json_encryption_rejected(
        _variant_schema({}), [{"id": "1", "profile": {"ssn": "123-45-6789"}}], tag=None
    )


async def test_json_encryption_nullable_variant():
    # The nullable shape Flink emits for VARIANT
    schema = _variant_schema({"anyOf": [{"type": "null"}, {}], "confluent:tags": ["PII"]})
    profiles = [{"ssn": "123-45-6789"}, "123-45-6789", 42, [1]]
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": p} for p in profiles])


async def test_json_encryption_variant_in_tagged_object():
    # An ANY property takes the enclosing object's tag, so it is rejected
    schema = _variant_schema(
        {
            "type": "object",
            "confluent:tags": ["PII"],
            "properties": {"name": {"type": "string"}, "extra": {}},
        }
    )
    await _check_json_encryption_rejected(
        schema, [{"id": "1", "profile": {"name": "bob", "extra": {"ssn": "123-45-6789"}}}]
    )


async def test_json_encryption_ref_to_variant_in_tagged_object():
    # A reference to {} is entered as ANY, so it takes the enclosing object's tag as a plain {} does
    schema = {
        "type": "object",
        "definitions": {"Any": {}},
        "properties": {
            "id": {"type": "string"},
            "profile": {
                "type": "object",
                "confluent:tags": ["PII"],
                "properties": {"name": {"type": "string"}, "extra": {"$ref": "#/definitions/Any"}},
            },
        },
    }
    await _check_json_encryption_rejected(
        schema, [{"id": "1", "profile": {"name": "bob", "extra": {"ssn": "123-45-6789"}}}]
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": {"name": "bob", "extra": None}}, 0)


async def test_json_encryption_variant_in_tagged_array():
    schema = _variant_schema({"type": "array", "confluent:tags": ["PII"], "items": {}})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": [{"ssn": "123-45-6789"}]}])


async def test_json_encryption_variant_in_combined():
    schema = _variant_schema({"anyOf": [{}, {"type": "string"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"ssn": "123-45-6789"}}])


async def test_json_encryption_variant_all_of_not_null():
    # Neither conjunct gives a type, so the field is still a variant
    schema = _variant_schema({"allOf": [{}, {"not": {"type": "null"}}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"ssn": "123-45-6789"}}])


async def test_json_encryption_variant_null_allowed():
    schema = _variant_schema({"confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": None}, 0)


async def test_json_encryption_variant_with_other_tag_allowed():
    schema = _variant_schema({"confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII2", {"id": "1", "profile": {"ssn": "123-45-6789"}}, 0)


async def test_json_encryption_empty_conjunct():
    schema = _variant_schema({"allOf": [{}, {"type": "string"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_empty_conjunct_by_reference():
    schema = {
        "type": "object",
        "definitions": {"Any": {}},
        "properties": {
            "id": {"type": "string"},
            "profile": {"allOf": [{"$ref": "#/definitions/Any"}, {"type": "string"}], "confluent:tags": ["PII"]},
        },
    }
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_typeless_string_constraint():
    # A string keyword makes a string value a string; any other value is untyped and rejected
    schema = _variant_schema({"minLength": 3, "confluent:tags": ["PII"]})
    obj_bytes = await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)
    assert b"secret" not in obj_bytes
    profiles = [{"ssn": "secret"}, 42, ["secret"]]
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": p} for p in profiles])


async def test_json_encryption_typeless_format():
    schema = _variant_schema({"format": "email", "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret@x.io"}, 1)
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": 42}])


async def test_json_encryption_typeless_pattern():
    # Validation runs after the rule, so the ciphertext must match the pattern too
    schema = _variant_schema({"pattern": "^.+$", "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_typeless_max_length():
    # Long enough for the ciphertext, which validation, after the rule, also checks
    schema = _variant_schema({"maxLength": 100, "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_typeless_mixed_constraints():
    schema = _variant_schema({"minLength": 3, "minimum": 1, "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": 42}])


async def test_json_encryption_typeless_array_constraint():
    # No string keyword, so even a string value is untyped
    schema = _variant_schema({"minItems": 1, "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(
        schema, [{"id": "1", "profile": ["secret"]}, {"id": "1", "profile": "secret"}]
    )


async def test_json_encryption_typeless_container():
    # Properties make a schema typed: the walk descends and encrypts the tagged string
    schema = _variant_schema({"properties": {"name": {"type": "string", "confluent:tags": ["PII"]}}})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": {"name": "bob"}}, 1)


async def test_json_encryption_typeless_conjunct():
    schema = _variant_schema({"allOf": [{"minLength": 3}, {"type": "string"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_typeless_properties_non_object():
    # Typeless, its properties say nothing about a string, so the string is untyped
    schema = _variant_schema({"properties": {"name": {"type": "string"}}, "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": "secret"}])


async def test_json_encryption_not_beside_type():
    schema = _variant_schema({"type": "string", "not": {"const": "x"}, "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_if_beside_type():
    schema = _variant_schema(
        {"type": "string", "if": {"minLength": 1}, "then": {"maxLength": 100}, "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_not_conjunct():
    # A not conjunct stays skipped when another conjunct is concrete
    schema = _variant_schema({"allOf": [{"type": "string"}, {"not": {"const": "x"}}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_not_branch_invalid():
    schema = _variant_schema({"anyOf": [{"type": "string"}, {"not": {"type": "string"}}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_not_branch_valid():
    # A valid branch untyped for the value is skipped when another valid branch is concrete
    schema = _variant_schema({"anyOf": [{"type": "string"}, {"not": {"const": "x"}}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_nested_not_only_conjunct():
    # A combined conjunct is concrete only if one of its parts is, so the nested allOf is skipped
    schema = _variant_schema(
        {
            "allOf": [{"type": "string"}, {"allOf": [{"not": {"const": "x"}}, {"minItems": 1}]}],
            "confluent:tags": ["PII"],
        }
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_self_referencing_conjunct():
    # The concreteness check stops on a schema that refers back to itself. The validator
    # recurses without end on it, so validation is off here.
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'validate': False}
    rule_conf = {'secret': 'mysecret'}
    schema = {
        "type": "object",
        "definitions": {"r": {"allOf": [{"$ref": "#/definitions/r"}]}},
        "properties": {
            "id": {"type": "string"},
            "profile": {"allOf": [{"type": "string"}, {"$ref": "#/definitions/r"}], "confluent:tags": ["PII"]},
        },
    }
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        obj_bytes = await ser({"id": "1", "profile": "secret"}, ser_ctx)
    assert encrypt.call_count == 1

    deser = await AsyncJSONDeserializer(
        None, schema_registry_client=client, conf={'validate': False}, rule_conf=rule_conf
    )
    executor.executor.client = dek_client
    assert await deser(obj_bytes, ser_ctx) == {"id": "1", "profile": "secret"}


async def test_json_encryption_any_of_array_without_items():
    # A valid branch with nothing to walk is skipped when another valid branch is concrete
    schema = _variant_schema(
        {"anyOf": [{"type": "array", "items": {"type": "string"}}, {"type": "array"}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": ["secret"]}, 1)


async def test_json_encryption_any_of_min_items_branch():
    schema = _variant_schema(
        {"anyOf": [{"type": "array", "items": {"type": "string"}}, {"minItems": 1}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": ["secret"]}, 1)


async def test_json_encryption_any_of_empty_branch():
    # An explicit empty branch beside a type is a variant, so it is still rejected
    schema = _variant_schema({"anyOf": [{"type": "string"}, {}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": "secret"}])


async def test_json_encryption_any_of_nested_empty_branch():
    # A branch from which an explicit empty schema is reached is never skipped
    schema = _variant_schema(
        {
            "anyOf": [
                {"type": "object", "properties": {"label": {"type": "string"}}},
                {"anyOf": [{}, {"not": {"type": "null"}}]},
            ],
            "confluent:tags": ["PII"],
        }
    )
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"label": "public", "ssn": "123-45-6789"}}])


async def test_json_encryption_all_of_nested_empty_conjunct():
    # Nor is such a conjunct; only a direct empty conjunct is skipped beside a concrete one
    schema = _variant_schema({"allOf": [{"type": "string"}, {"allOf": [{}]}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": "secret"}])


async def test_json_encryption_any_of_object_empty_branch():
    schema = _variant_schema(
        {"anyOf": [{"type": "object", "properties": {"label": {"type": "string"}}}, {}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"label": "public", "ssn": "123-45-6789"}}])


async def test_json_encryption_constraint_beside_own_items():
    # The node's own items count as concrete, so a constraint-only conjunct is skipped
    schema = _variant_schema(
        {"type": "array", "items": {"type": "string"}, "allOf": [{"minItems": 1}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": ["secret"]}, 1)


async def test_json_encryption_constraint_branch_beside_own_items():
    schema = _variant_schema(
        {"type": "array", "items": {"type": "string"}, "anyOf": [{"minItems": 1}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": ["secret"]}, 1)


async def test_json_encryption_untagged_rule_constraint_beside_own_properties():
    # So do its own properties: a rule with no tags encrypts id and pin once each
    schema = _variant_schema(
        {"type": "object", "anyOf": [{"required": ["pin"]}], "properties": {"pin": {"type": "string"}}}
    )
    await _check_json_encryption_round_trip(schema, None, {"id": "1", "profile": {"pin": "secret"}}, 2)


async def test_json_encryption_constraint_beside_own_properties_string():
    # Own properties count only for an object, so for a string the constraint types it
    schema = _variant_schema(
        {"allOf": [{"minLength": 1}], "properties": {"x": {"type": "string"}}, "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_constraint_branch_beside_own_items_string():
    # Own items count only for an array
    schema = _variant_schema({"anyOf": [{"minLength": 1}], "items": {"type": "string"}, "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_empty_conjunct_beside_own_items():
    # A direct {} conjunct is skipped only beside another concrete conjunct
    schema = _variant_schema({"type": "array", "items": {"type": "string"}, "allOf": [{}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": ["secret"]}])


async def test_json_encryption_any_of_object_branch():
    schema = _variant_schema({"anyOf": [{"type": "string"}, {"type": "object"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_array_without_items():
    # No items schema is the same as items: {}
    schema = _variant_schema({"type": "array", "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": ["secret"]}])
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": []}, 0)


async def test_json_encryption_tuple_array():
    # As in Java, a tuple is not walked: a tagged one is rejected whole, an empty one passes
    schema = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        **_variant_schema({"type": "array", "items": [{"type": "string"}], "confluent:tags": ["PII"]}),
    }
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": ["secret"]}], type_name="ARRAY")
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": []}, 0)


async def test_json_encryption_prefix_items_array():
    schema = _variant_schema({"type": "array", "prefixItems": [{"type": "string"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": ["secret"]}], type_name="ARRAY")


async def test_json_encryption_untagged_tuple():
    # An untagged tuple is returned exactly as given
    tuple_schema = {"type": "array", "items": [{"type": "array", "items": {"type": "string"}}, {}, {"type": "object"}]}
    schema = {"$schema": "http://json-schema.org/draft-07/schema#", **_variant_schema(tuple_schema)}
    obj = {"id": "1", "profile": [["a", "b"], None, {"k": 1}]}
    await _check_json_encryption_round_trip(schema, "PII", obj, 0)


async def test_json_encryption_object_without_properties():
    # No property is declared to walk, so the object is rejected whole
    schema = _variant_schema({"type": "object", "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"ssn": "secret"}}], type_name="MAP")
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": {}}, 0)


async def test_json_encryption_typeless_empty_properties():
    # Typeless, with no property declared, the object is rejected whole as for a typed one
    schema = _variant_schema({"properties": {}, "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"ssn": "secret"}}], type_name="MAP")
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": {}}, 0)


async def test_json_encryption_map_of_strings():
    schema = _variant_schema({"type": "object", "additionalProperties": {"type": "string"}, "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"k": "secret"}}], type_name="MAP")


async def test_json_encryption_constraint_only_array_conjunct():
    # A conjunct with only a constraint is skipped when another declares the items
    schema = _variant_schema(
        {"allOf": [{"type": "array", "items": {"type": "string"}}, {"minItems": 1}], "confluent:tags": ["PII"]}
    )
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": ["secret"]}, 1)


async def test_json_encryption_constraint_only_object_conjunct():
    # A conjunct with only a constraint is skipped when another declares the properties; an
    # object's tag does not reach its properties here, so street carries the tag itself
    schema = {
        "type": "object",
        "definitions": {
            "Address": {
                "type": "object",
                "properties": {"street": {"type": "string", "confluent:tags": ["PII"]}},
            }
        },
        "properties": {
            "id": {"type": "string"},
            "profile": {
                "allOf": [{"$ref": "#/definitions/Address"}, {"required": ["street"]}],
                "confluent:tags": ["PII"],
            },
        },
    }
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": {"street": "secret"}}, 1)


# A true schema cannot carry inline tags, so it is tagged by path through metadata tags
_PROFILE_PII = Metadata(MetadataTags({"$.profile": ["PII"]}), None, None)


async def test_json_encryption_true_property():
    schema = _variant_schema(True)
    profiles = [{"ssn": "123-45-6789"}, "123-45-6789", 42, [1]]
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": p} for p in profiles], _PROFILE_PII)


async def test_json_encryption_true_in_nullable():
    schema = _variant_schema({"anyOf": [{"type": "null"}, True], "confluent:tags": ["PII"]})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": {"ssn": "123-45-6789"}}])


async def test_json_encryption_true_items():
    schema = _variant_schema({"type": "array", "confluent:tags": ["PII"], "items": True})
    await _check_json_encryption_rejected(schema, [{"id": "1", "profile": [{"ssn": "123-45-6789"}]}])


async def test_json_encryption_true_conjunct():
    schema = _variant_schema({"allOf": [True, {"type": "string"}], "confluent:tags": ["PII"]})
    await _check_json_encryption_round_trip(schema, "PII", {"id": "1", "profile": "secret"}, 1)


async def test_json_encryption_false_property():
    # The rule passes a false schema over; schema validation, which runs after it, rejects
    _, _, ser = await _new_encryption_serializer(_variant_schema(False), "PII", _PROFILE_PII)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj = {"id": "1", "profile": "secret"}
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        with pytest.raises(SerializationError, match="False schema does not allow") as e:
            await ser(obj, ser_ctx)
    assert not isinstance(e.value.__cause__, RuleError)
    assert encrypt.call_count == 0
    assert obj == {"id": "1", "profile": "secret"}


def _field_rule(kind, rule_type, tags, expr=None, mode=RuleMode.WRITEREAD):
    return Rule("test-rule", "", kind, mode, rule_type, tags, None, expr, None, None, False)


async def _check_json_rule_round_trip(schema, rule, objs, expected_objs=None):
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    for i, obj in enumerate(objs):
        expected = copy.deepcopy(obj) if expected_objs is None else expected_objs[i]
        obj_bytes = await ser(obj, ser_ctx)
        assert obj == expected
        assert await deser(obj_bytes, ser_ctx) == expected


_PROFILES = [{"name": "bob"}, "bob", 42]


async def test_json_cel_field_transform_variant():
    # CEL_FIELD skips an ANY field, so a tagged {} keeps its value
    schema = _variant_schema({"confluent:tags": ["PII"]})
    rule = _field_rule(RuleKind.TRANSFORM, "CEL_FIELD", ["PII"], "'changed'")
    await _check_json_rule_round_trip(schema, rule, [{"id": "1", "profile": p} for p in _PROFILES])


async def test_json_cel_field_condition_variant():
    # Skipped rather than evaluated: the condition would fail every value it ran on
    schema = _variant_schema({"confluent:tags": ["PII"]})
    rule = _field_rule(RuleKind.CONDITION, "CEL_FIELD", ["PII"], "false")
    await _check_json_rule_round_trip(schema, rule, [{"id": "1", "profile": p} for p in _PROFILES])


async def test_json_cel_field_untagged_transform_variant():
    schema = _variant_schema({})
    rule = _field_rule(RuleKind.TRANSFORM, "CEL_FIELD", None, "value + '-suffix'", RuleMode.WRITE)
    objs = [{"id": "1", "profile": {"name": "bob"}}, {"id": "1", "profile": "bob"}]
    expected = [{"id": "1-suffix", "profile": {"name": "bob"}}, {"id": "1-suffix", "profile": "bob"}]
    await _check_json_rule_round_trip(schema, rule, objs, expected)


async def test_json_cel_field_untagged_transform_free_form_object():
    # CEL_FIELD skips an object handed over whole, as it does any non-primitive value
    schema = _variant_schema({"type": "object"})
    rule = _field_rule(RuleKind.TRANSFORM, "CEL_FIELD", None, "value + '-suffix'", RuleMode.WRITE)
    objs = [{"id": "1", "profile": {"name": "bob"}}]
    await _check_json_rule_round_trip(schema, rule, objs, [{"id": "1-suffix", "profile": {"name": "bob"}}])


async def test_json_cel_field_transform_typeless_string():
    # A string under a string keyword is a string to CEL_FIELD; an object stays skipped
    schema = _variant_schema({"minLength": 3, "confluent:tags": ["PII"]})
    rule = _field_rule(RuleKind.TRANSFORM, "CEL_FIELD", ["PII"], "value + '-x'", RuleMode.WRITE)
    objs = [{"id": "1", "profile": "bob"}, {"id": "1", "profile": {"name": "bob"}}]
    expected = [{"id": "1", "profile": "bob-x"}, {"id": "1", "profile": {"name": "bob"}}]
    await _check_json_rule_round_trip(schema, rule, objs, expected)


async def test_json_redact_variant():
    # REDACT changes only strings and bytes, so a tagged {} keeps its value on write and read
    FieldRedactionExecutor.register()
    schema = _variant_schema({"confluent:tags": ["PII"]})
    rule = _field_rule(RuleKind.TRANSFORM, FieldRedactionExecutor.TYPE, ["PII"])
    await _check_json_rule_round_trip(schema, rule, [{"id": "1", "profile": p} for p in _PROFILES])


async def test_json_cel_condition_reads_variant():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    schema = _variant_schema({})
    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.profile.name == 'bob'",
        None,
        None,
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    await ser({"id": "1", "profile": {"name": "bob"}}, ser_ctx)
    with pytest.raises(SerializationError) as e:
        await ser({"id": "1", "profile": {"name": "alice"}}, ser_ctx)
    assert isinstance(e.value.__cause__, RuleConditionError)


async def test_json_jsonata_fully_compatible():
    rule1_to_2 = "$merge([$sift($, function($v, $k) {$k != 'size'}), {'height': $.'size'}])"
    rule2_to_1 = "$merge([$sift($, function($v, $k) {$k != 'height'}), {'size': $.'height'}])"
    rule2_to_3 = "$merge([$sift($, function($v, $k) {$k != 'height'}), {'length': $.'height'}])"
    rule3_to_2 = "$merge([$sift($, function($v, $k) {$k != 'length'}), {'height': $.'length'}])"

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)

    await client.set_config(_SUBJECT, ServerConfig(compatibility_group='application.version'))

    schema = {
        "type": "object",
        "properties": {
            "name": {"type": "string", "confluent:tags": ["PII"]},
            "size": {"type": "number"},
            "version": {"type": "integer"},
        },
    }
    await client.register_schema(
        _SUBJECT,
        Schema(
            json.dumps(schema),
            "JSON",
            [],
            Metadata(None, MetadataProperties({"application.version": "v1"}), None),
            None,
        ),
    )

    schema = {
        "type": "object",
        "properties": {
            "name": {"type": "string", "confluent:tags": ["PII"]},
            "height": {"type": "number"},
            "version": {"type": "integer"},
        },
    }

    rule1 = Rule(
        "rule1", "", RuleKind.TRANSFORM, RuleMode.UPGRADE, "JSONATA", None, None, rule1_to_2, None, None, False
    )
    rule2 = Rule(
        "rule2", "", RuleKind.TRANSFORM, RuleMode.DOWNGRADE, "JSONATA", None, None, rule2_to_1, None, None, False
    )
    await client.register_schema(
        _SUBJECT,
        Schema(
            json.dumps(schema),
            "JSON",
            [],
            Metadata(None, MetadataProperties({"application.version": "v2"}), None),
            RuleSet([rule1, rule2], None),
        ),
    )

    schema = {
        "type": "object",
        "properties": {
            "name": {"type": "string", "confluent:tags": ["PII"]},
            "length": {"type": "number"},
            "version": {"type": "integer"},
        },
    }

    rule3 = Rule(
        "rule3", "", RuleKind.TRANSFORM, RuleMode.UPGRADE, "JSONATA", None, None, rule2_to_3, None, None, False
    )
    rule4 = Rule(
        "rule4", "", RuleKind.TRANSFORM, RuleMode.DOWNGRADE, "JSONATA", None, None, rule3_to_2, None, None, False
    )
    await client.register_schema(
        _SUBJECT,
        Schema(
            json.dumps(schema),
            "JSON",
            [],
            Metadata(None, MetadataProperties({"application.version": "v3"}), None),
            RuleSet([rule3, rule4], None),
        ),
    )

    obj = {
        'name': 'alice',
        'size': 123,
        'version': 1,
    }
    obj2 = {
        'name': 'alice',
        'height': 123,
        'version': 1,
    }
    obj3 = {
        'name': 'alice',
        'length': 123,
        'version': 1,
    }

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v1'},
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v2'},
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj2, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v3'},
    }
    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj3, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)


async def deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3):
    deser_conf = {'use.latest.with.metadata': {'application.version': 'v1'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, conf=deser_conf)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj == newobj

    deser_conf = {'use.latest.with.metadata': {'application.version': 'v2'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, conf=deser_conf)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj

    deser_conf = {'use.latest.with.metadata': {'application.version': 'v3'}}
    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, conf=deser_conf)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj3 == newobj


async def test_json_oneof_with_refs_nested_refs():
    """
    Test oneOf with $ref that contains nested $refs.

    This test validates the fix for the bug where oneOf subschemas containing
    $refs that themselves contain nested $refs would fail with:
    PointerToNowhere: '/definitions/...' does not exist

    The fix ensures the resolver context is maintained when validating
    resolved subschemas.
    """
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}

    # Schema with oneOf containing $ref, where the resolved schema has nested $refs
    schema = {
        "type": "object",
        "properties": {
            "transactionType": {"type": "string"},
            "data": {"oneOf": [{"$ref": "#/$defs/Account"}, {"$ref": "#/$defs/Payment"}]},
        },
        "required": ["transactionType", "data"],
        "$defs": {
            "Account": {
                "type": "object",
                "properties": {
                    "accountId": {"type": "string", "confluent:tags": ["PII"]},
                    "partyType": {"type": "string"},
                    "paymentMethod": {"$ref": "#/$defs/PaymentMethod"},  # Nested $ref!
                    "party": {"$ref": "#/$defs/PartyInfo"},  # Another nested $ref!
                },
                "required": ["accountId"],
            },
            "Payment": {
                "type": "object",
                "properties": {
                    "paymentId": {"type": "string", "confluent:tags": ["PII"]},
                    "amount": {"type": "number"},
                },
                "required": ["paymentId", "amount"],
            },
            "PaymentMethod": {
                "type": "object",
                "properties": {"type": {"type": "string"}, "details": {"type": "string", "confluent:tags": ["PII"]}},
            },
            "PartyInfo": {"type": "object", "properties": {"name": {"type": "string"}, "address": {"type": "string"}}},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    # Test with Account type (has nested $refs)
    obj = {
        "transactionType": "account_update",
        "data": {
            "accountId": "ACC123",
            "partyType": "Payer",
            "paymentMethod": {"type": "card", "details": "1234-5678-9012-3456"},
            "party": {"name": "John Doe", "address": "123 Main St"},
        },
    }

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # Verify encryption happened
    assert obj['data']['accountId'] != 'ACC123'
    assert obj['data']['paymentMethod']['details'] != '1234-5678-9012-3456'

    # Reset for comparison
    obj['data']['accountId'] = 'ACC123'
    obj['data']['paymentMethod']['details'] = '1234-5678-9012-3456'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_nullable_array_of_refs():
    """
    Test a nullable array of $ref items (["null", "array"] with items: {$ref: ...}).

    This validates the fix for the bug where resolving the $ref inside "items" while
    probing candidate types in a type array would fail with:
    PointerToNowhere: '/definitions/...' does not exist
    because the candidate schema fragment was validated without a resolver anchored
    to the full document. A message with a populated array used to trigger the crash,
    while a null array masked it, making the bug look intermittent.
    """
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}

    schema = {
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "investments": {
                "type": ["null", "array"],
                "items": {"$ref": "#/definitions/InvestmentInfo"},
            },
        },
        "definitions": {
            "InvestmentInfo": {
                "type": "object",
                "properties": {
                    "fundName": {"type": "string"},
                    "amount": {"type": "string", "confluent:tags": ["PII"]},
                },
            }
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj_with_array = {
        "name": "alice",
        "investments": [{"fundName": "Growth Fund", "amount": "1000"}],
    }
    obj_with_null = {"name": "bob", "investments": None}

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)

    # A message with a populated array used to raise PointerToNowhere and
    # never encrypt.
    obj_bytes = await ser(obj_with_array, ser_ctx)
    assert obj_with_array['investments'][0]['amount'] != '1000'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    decoded = await deser(obj_bytes, ser_ctx)
    obj_with_array['investments'][0]['amount'] = '1000'
    assert obj_with_array == decoded

    # A message with a null array must still work afterward, proving the
    # earlier failure did not leave the cached schema corrupted.
    executor.executor.client = dek_client
    obj_bytes_null = await ser(obj_with_null, ser_ctx)
    executor.executor.client = dek_client
    decoded_null = await deser(obj_bytes_null, ser_ctx)
    assert obj_with_null == decoded_null


async def test_json_anyof_with_refs():
    """
    Test anyOf with $refs to ensure all union types are handled correctly.
    """
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}

    schema = {
        "type": "object",
        "properties": {"value": {"anyOf": [{"$ref": "#/$defs/StringValue"}, {"$ref": "#/$defs/NumberValue"}]}},
        "$defs": {
            "StringValue": {
                "type": "object",
                "properties": {"strValue": {"type": "string", "confluent:tags": ["PII"]}},
            },
            "NumberValue": {"type": "object", "properties": {"numValue": {"type": "number"}}},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {"value": {"strValue": "sensitive-data"}}

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    assert obj['value']['strValue'] != 'sensitive-data'
    obj['value']['strValue'] = 'sensitive-data'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_allof_with_refs():
    """
    Test allOf with $refs to ensure composition works correctly.
    """
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}

    schema = {
        "type": "object",
        "properties": {"entity": {"allOf": [{"$ref": "#/$defs/BaseEntity"}, {"$ref": "#/$defs/Timestamped"}]}},
        "$defs": {
            "BaseEntity": {"type": "object", "properties": {"id": {"type": "string", "confluent:tags": ["PII"]}}},
            "Timestamped": {"type": "object", "properties": {"createdAt": {"type": "integer"}}},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {"entity": {"id": "entity-123", "createdAt": 1234567890}}

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    assert obj['entity']['id'] != 'entity-123'
    obj['entity']['id'] = 'entity-123'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_json_deeply_nested_refs():
    """
    Test deeply nested $refs (3 levels) with oneOf to ensure resolver context
    is maintained through multiple levels of resolution.
    """
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True}
    rule_conf = {'secret': 'mysecret'}

    # 3-level nesting: oneOf -> Level1 -> Level2 -> Level3
    schema = {
        "type": "object",
        "properties": {"data": {"oneOf": [{"$ref": "#/$defs/Level1"}]}},
        "$defs": {
            "Level1": {"type": "object", "properties": {"level2": {"$ref": "#/$defs/Level2"}}},
            "Level2": {"type": "object", "properties": {"level3": {"$ref": "#/$defs/Level3"}}},
            "Level3": {"type": "object", "properties": {"secretData": {"type": "string", "confluent:tags": ["PII"]}}},
        },
    }

    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(_SUBJECT, Schema(json.dumps(schema), "JSON", [], None, RuleSet(None, [rule])))

    obj = {"data": {"level2": {"level3": {"secretData": "deep-secret"}}}}

    ser = await AsyncJSONSerializer(json.dumps(schema), client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    assert obj['data']['level2']['level3']['secretData'] != 'deep-secret'
    obj['data']['level2']['level3']['secretData'] = 'deep-secret'

    deser = await AsyncJSONDeserializer(None, schema_registry_client=client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2
