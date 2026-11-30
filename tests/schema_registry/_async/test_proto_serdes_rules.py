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
Tests for protobuf serdes that depend on the rules extra (tink/celpy) and are
excluded from collection on free-threaded builds -- see
tests/schema_registry/conftest.py.
"""

import os
import sys
import time
from unittest import mock

import pytest

from confluent_kafka.schema_registry import Metadata, MetadataProperties, Schema
from confluent_kafka.schema_registry._async.protobuf import AsyncProtobufDeserializer, AsyncProtobufSerializer
from confluent_kafka.schema_registry._async.schema_registry_client import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.protobuf import _schema_to_str
from confluent_kafka.schema_registry.rules.cel.cel_executor import CelExecutor
from confluent_kafka.schema_registry.rules.cel.cel_field_executor import CelFieldExecutor
from confluent_kafka.schema_registry.rules.encryption.awskms.aws_driver import AwsKmsDriver
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import (
    Clock,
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
    ServerConfig,
)
from confluent_kafka.schema_registry.serde import RuleConditionError
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

# Add proto directory to sys.path to resolve protobuf import dependencies
proto_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'data', 'proto')
if proto_path not in sys.path:
    sys.path.insert(0, proto_path)

from tests.schema_registry.data.proto import (  # noqa: E402
    example_pb2,
    map_widget_pb2,
    newerwidget_pb2,
    newwidget_pb2,
    value_types_pb2,
    variant_collections_pb2,
    widget_pb2,
)


class FakeClock(Clock):

    def __init__(self):
        self.fixed_now = int(round(time.time() * 1000))

    def now(self) -> int:
        return self.fixed_now


CelExecutor.register()
CelFieldExecutor.register()
AwsKmsDriver.register()
AzureKmsDriver.register()
GcpKmsDriver.register()
HcVaultKmsDriver.register()
JsonataExecutor.register()
LocalKmsDriver.register()

_BASE_URL = "mock://"
# _BASE_URL = "http://localhost:8081"
_TOPIC = "topic1"
_SUBJECT = _TOPIC + "-value"


@pytest.fixture(autouse=True)
async def run_before_and_after_tests(tmpdir):
    """Fixture to execute asserts before and after a test is run"""
    # Setup: fill with any logic you want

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


async def test_proto_cel_condition():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.name == 'Kafka'",
        None,
        None,
        False,
    )
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(example_pb2.Author, deser_conf, client)
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_proto_cel_condition_fail():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL",
        None,
        None,
        "message.name != 'Kafka'",
        None,
        None,
        False,
    )
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with pytest.raises(SerializationError) as e:
        await ser(obj, ser_ctx)
    assert isinstance(e.value.__cause__, RuleConditionError)


async def test_proto_cel_field_transform():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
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
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    obj2 = example_pb2.Author(
        name='Kafka-suffix',
        id=123,
        picture=b'foobar',
        works=['The Castle-suffix', 'TheTrial-suffix'],
        oneof_string='oneof-suffix',
    )
    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(example_pb2.Author, deser_conf, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2 == newobj


async def test_proto_cel_field_condition():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'name' ; value == 'Kafka'",
        None,
        None,
        False,
    )
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(example_pb2.Author, deser_conf, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj == newobj


async def test_proto_cel_field_condition_fail():
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule = Rule(
        "test-cel",
        "",
        RuleKind.CONDITION,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "name == 'name' ; value != 'Kafka'",
        None,
        None,
        False,
    )
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with pytest.raises(SerializationError) as e:
        await ser(obj, ser_ctx)
    assert isinstance(e.value.__cause__, RuleConditionError)


async def test_proto_encryption():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule_conf = {'secret': 'mysecret'}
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
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    # reset encrypted fields
    assert obj.name != 'Kafka'
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(example_pb2.Author, deser_conf, client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_proto_payload_encryption():
    executor = EncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule_conf = {'secret': 'mysecret'}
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
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(example_pb2.Author.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, None, [rule])),
    )
    obj = example_pb2.Author(
        name='Kafka', id=123, picture=b'foobar', works=['The Castle', 'TheTrial'], oneof_string='oneof'
    )
    ser = await AsyncProtobufSerializer(example_pb2.Author, client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(example_pb2.Author, deser_conf, client, rule_conf=rule_conf)
    executor.client = dek_client
    obj2 = await deser(obj_bytes, ser_ctx)
    assert obj == obj2


async def test_proto_encryption_variant():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule_conf = {'secret': 'mysecret'}
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["DATA"],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(value_types_pb2.ValueTypes.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = value_types_pb2.ValueTypes()
    obj.data.metadata = b'\x01\x00\x00'
    obj.data.value = b'\x00'
    ser = await AsyncProtobufSerializer(value_types_pb2.ValueTypes, client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        obj_bytes = await ser(obj, ser_ctx)
    assert encrypt.call_count == 2

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(value_types_pb2.ValueTypes, deser_conf, client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    with mock.patch.object(Cryptor, 'decrypt', autospec=True, side_effect=Cryptor.decrypt) as decrypt:
        obj2 = await deser(obj_bytes, ser_ctx)
    assert decrypt.call_count == 2
    assert obj2.data.metadata == b'\x01\x00\x00'
    assert obj2.data.value == b'\x00'


def _variant_collections(with_items: bool) -> variant_collections_pb2.VariantCollections:
    obj = variant_collections_pb2.VariantCollections()
    for i in range(2):
        variant = obj.items.add() if with_items else obj.entries[f'k{i}']
        variant.metadata = b'\x01\x00\x00'
        variant.value = bytes([i])
    return obj


async def _check_proto_variant_collection_encryption(with_items: bool, rule_tags=None):
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule_conf = {'secret': 'mysecret'}
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"] if rule_tags is None else rule_tags,
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    msg_type = variant_collections_pb2.VariantCollections
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(msg_type.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    obj = _variant_collections(with_items)
    ser = await AsyncProtobufSerializer(msg_type, client, conf=ser_conf, rule_conf=rule_conf)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        obj_bytes = await ser(obj, ser_ctx)
    # metadata and value of each of the two variants
    assert encrypt.call_count == 4
    assert obj != _variant_collections(with_items)

    deser_conf = {'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(msg_type, deser_conf, client, rule_conf=rule_conf)
    executor.executor.client = dek_client
    with mock.patch.object(Cryptor, 'decrypt', autospec=True, side_effect=Cryptor.decrypt) as decrypt:
        obj2 = await deser(obj_bytes, ser_ctx)
    assert decrypt.call_count == 4
    assert obj2 == _variant_collections(with_items)


async def test_proto_encryption_repeated_variant():
    await _check_proto_variant_collection_encryption(True)


async def test_proto_encryption_map_of_variants():
    await _check_proto_variant_collection_encryption(False)


async def test_proto_encryption_variant_untagged_rule():
    # A rule with no tags walks into each variant and encrypts its metadata and value
    await _check_proto_variant_collection_encryption(True, [])


async def test_proto_encryption_map_of_variants_untagged_rule():
    await _check_proto_variant_collection_encryption(False, [])


def _single_variant() -> variant_collections_pb2.SingleVariant:
    obj = variant_collections_pb2.SingleVariant()
    obj.data.metadata = b'\x01\x00\x00'
    obj.data.value = b'\x00'
    return obj


async def _new_single_variant_serdes(rule):
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
    rule_conf = {'secret': 'mysecret'}
    msg_type = variant_collections_pb2.SingleVariant
    await client.register_schema(
        _SUBJECT,
        Schema(_schema_to_str(msg_type.DESCRIPTOR.file), "PROTOBUF", [], None, RuleSet(None, [rule])),
    )
    ser = await AsyncProtobufSerializer(msg_type, client, conf=ser_conf, rule_conf=rule_conf)
    deser = await AsyncProtobufDeserializer(msg_type, {'use.deprecated.format': False}, client, rule_conf=rule_conf)
    return ser, deser


async def test_proto_encryption_single_variant_untagged_rule():
    executor = FieldEncryptionExecutor.register_with_clock(FakeClock())
    rule = Rule(
        "test-encrypt",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        [],
        RuleParams({"encrypt.kek.name": "kek1", "encrypt.kms.type": "local-kms", "encrypt.kms.key.id": "mykey"}),
        None,
        None,
        "ERROR,NONE",
        False,
    )
    ser, deser = await _new_single_variant_serdes(rule)
    dek_client = executor.executor.client
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    with mock.patch.object(Cryptor, 'encrypt', autospec=True, side_effect=Cryptor.encrypt) as encrypt:
        obj_bytes = await ser(_single_variant(), ser_ctx)
    assert encrypt.call_count == 2

    executor.executor.client = dek_client
    with mock.patch.object(Cryptor, 'decrypt', autospec=True, side_effect=Cryptor.decrypt) as decrypt:
        obj2 = await deser(obj_bytes, ser_ctx)
    assert decrypt.call_count == 2
    assert obj2 == _single_variant()


async def test_proto_cel_field_untagged_variant():
    # A rule with no tags reaches the variant's inner bytes
    rule = Rule(
        "test-cel",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITE,
        "CEL_FIELD",
        None,
        None,
        "typeName == 'BYTES' && name == 'value' ? b'\\x0c\\x05' : value",
        None,
        None,
        False,
    )
    ser, deser = await _new_single_variant_serdes(rule)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj2 = await deser(await ser(_single_variant(), ser_ctx), ser_ctx)
    assert obj2.data.value == b'\x0c\x05'
    assert obj2.data.metadata == b'\x01\x00\x00'


async def test_proto_jsonata_fully_compatible():
    rule1_to_2 = "$merge([$sift($, function($v, $k) {$k != 'size'}), {'height': $.'size'}])"
    rule2_to_1 = "$merge([$sift($, function($v, $k) {$k != 'height'}), {'size': $.'height'}])"
    rule2_to_3 = "$merge([$sift($, function($v, $k) {$k != 'height'}), {'length': $.'height'}])"
    rule3_to_2 = "$merge([$sift($, function($v, $k) {$k != 'length'}), {'height': $.'length'}])"

    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)

    await client.set_config(_SUBJECT, ServerConfig(compatibility_group='application.version'))

    await client.register_schema(
        _SUBJECT,
        Schema(
            _schema_to_str(widget_pb2.Widget.DESCRIPTOR.file),
            "PROTOBUF",
            [],
            Metadata(None, MetadataProperties({"application.version": "v1"}), None),
            None,
        ),
    )

    rule1 = Rule(
        "rule1", "", RuleKind.TRANSFORM, RuleMode.UPGRADE, "JSONATA", None, None, rule1_to_2, None, None, False
    )
    rule2 = Rule(
        "rule2", "", RuleKind.TRANSFORM, RuleMode.DOWNGRADE, "JSONATA", None, None, rule2_to_1, None, None, False
    )
    await client.register_schema(
        _SUBJECT,
        Schema(
            _schema_to_str(newwidget_pb2.NewWidget.DESCRIPTOR.file),
            "PROTOBUF",
            [],
            Metadata(None, MetadataProperties({"application.version": "v2"}), None),
            RuleSet([rule1, rule2], None),
        ),
    )

    rule3 = Rule(
        "rule3", "", RuleKind.TRANSFORM, RuleMode.UPGRADE, "JSONATA", None, None, rule2_to_3, None, None, False
    )
    rule4 = Rule(
        "rule4", "", RuleKind.TRANSFORM, RuleMode.DOWNGRADE, "JSONATA", None, None, rule3_to_2, None, None, False
    )
    await client.register_schema(
        _SUBJECT,
        Schema(
            _schema_to_str(newerwidget_pb2.NewerWidget.DESCRIPTOR.file),
            "PROTOBUF",
            [],
            Metadata(None, MetadataProperties({"application.version": "v3"}), None),
            RuleSet([rule3, rule4], None),
        ),
    )

    obj = widget_pb2.Widget(name='alice', size=123, version=1)
    obj2 = newwidget_pb2.NewWidget(name='alice', height=123, version=1)
    obj3 = newerwidget_pb2.NewerWidget(name='alice', length=123, version=1)

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v1'},
        'use.deprecated.format': False,
    }
    ser = await AsyncProtobufSerializer(widget_pb2.Widget, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v2'},
        'use.deprecated.format': False,
    }
    ser = await AsyncProtobufSerializer(newwidget_pb2.NewWidget, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj2, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)

    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': False,
        'use.latest.with.metadata': {'application.version': 'v3'},
        'use.deprecated.format': False,
    }
    ser = await AsyncProtobufSerializer(newerwidget_pb2.NewerWidget, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj3, ser_ctx)

    await deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3)


async def deserialize_with_all_versions(client, ser_ctx, obj_bytes, obj, obj2, obj3):
    deser_conf = {'use.latest.with.metadata': {'application.version': 'v1'}, 'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(widget_pb2.Widget, deser_conf, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj.size == newobj.size

    deser_conf = {'use.latest.with.metadata': {'application.version': 'v2'}, 'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(newwidget_pb2.NewWidget, deser_conf, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj2.height == newobj.height

    deser_conf = {'use.latest.with.metadata': {'application.version': 'v3'}, 'use.deprecated.format': False}
    deser = await AsyncProtobufDeserializer(newerwidget_pb2.NewerWidget, deser_conf, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert obj3.length == newobj.length


async def test_proto_cel_field_transform_with_map_field():
    # A field-level domain rule on a message carrying a map field. Taking the repeated
    # branch for a map iterated its keys and then failed in _set_field, so this used to
    # raise; the map must survive intact while scalar and repeated fields transform.
    conf = {'url': _BASE_URL}
    client = AsyncSchemaRegistryClient.new_client(conf)
    ser_conf = {'auto.register.schemas': False, 'use.latest.version': True, 'use.deprecated.format': False}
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
    await client.register_schema(
        _SUBJECT,
        Schema(
            _schema_to_str(map_widget_pb2.MapWidget.DESCRIPTOR.file),
            "PROTOBUF",
            [],
            None,
            RuleSet(None, [rule]),
        ),
    )
    obj = map_widget_pb2.MapWidget(name='widget', labels={'env': 'prod'}, tags=['a'])
    ser = await AsyncProtobufSerializer(map_widget_pb2.MapWidget, client, conf=ser_conf)
    ser_ctx = SerializationContext(_TOPIC, MessageField.VALUE)
    obj_bytes = await ser(obj, ser_ctx)

    deser = await AsyncProtobufDeserializer(map_widget_pb2.MapWidget, {'use.deprecated.format': False}, client)
    newobj = await deser(obj_bytes, ser_ctx)
    assert newobj.name == 'widget-suffix'
    assert list(newobj.tags) == ['a-suffix']
    # Map values are not visited by field-level rules: the field context keeps the MAP
    # type through the recursion, so the executor skips it as non-primitive.
    assert dict(newobj.labels) == {'env': 'prod'}
