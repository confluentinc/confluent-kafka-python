# Confluent Python Client for Apache Kafka - CHANGELOG

## v2.17.0

### Enhancements

- Drop Python 3.10 support. Python 3.10 reached end of life in October 2026.

## v2.17.0-RC2

### Enhancements

- Drop Python 3.9 support. Python 3.9 reached end of life in October 2025

### Fixes
- Fix a slowdown of `AvroSerializer` and `AvroDeserializer` (#2255): they expanded the
  schema with `fastavro.expand_schema` and walked it for inline tags on every message.
  Both results are now cached per schema, and the deserializer only computes them when
  it executes rules.
- Fix `AvroDeserializer` rejecting messages of 5 bytes or fewer when the schema GUID is
  sent in a header (`header_schema_id_serializer`), for example `int` keys or short
  strings. The length check now runs where the schema id framing is parsed, so it
  applies only to the bytes that actually carry the framing (payload prefix or header).
  Truncated framing now raises `SerializationError` for Avro, JSON Schema and Protobuf,
  and a prefix-framed Avro message with an empty body (5 bytes) is accepted.
- Fix `AdminClient.describe_consumer_groups()` and `describe_user_scram_credentials()`
  rejecting distinct names as duplicates when they are `str` subclasses, such as
  `enum.StrEnum` members: librdkafka got pointers into copies of the names that had
  already been released. `delete_consumer_groups()` also read such names after releasing
  them. The three methods now raise `UnicodeEncodeError` for names with lone surrogates
  instead of crashing.
- When a message has more than one `__key_schema_id` / `__value_schema_id` header, the
  Schema Registry deserializers now use the last one, matching the Java client. They
  previously used the first.
- `header_schema_id_serializer` now replaces an existing schema id header for the same
  field instead of appending a second one, and `prefix_schema_id_serializer` removes an
  existing schema id header for the same field from the message headers. A message
  re-serialized with headers copied from an inbound message no longer carries both a
  schema id header and a payload prefix, which deserializers decoded as wrong values
  without raising an error.
- Fix crashes when a topic, configuration property or header name, a configuration value
  or a SCRAM user name cannot be encoded as UTF-8, such as a `str` with a lone surrogate
  from `os.fsdecode()`: a NULL pointer was passed on to librdkafka. These now raise
  `UnicodeEncodeError`, and `Producer.produce_batch()` no longer queues the message with
  an empty value or key before raising it.
- Fix a memory leak in `Producer.produce_batch()` when a message of the batch is invalid:
  the state kept for each message before it, with a reference to its delivery callback,
  was never released.
- A Protobuf payload with truncated message indexes now raises `SerializationError`
  instead of `EOFError`.
- Fix `ImportError` (circular import) when the Azure KMS module `azure_client` is imported before `azure_driver`
- Fix `AdminClient.list_consumer_group_offsets()` and `alter_consumer_group_offsets()`
  crashing the process when the request's `topic_partitions` is a `list` subclass or
  holds a `TopicPartition` subclass (`list_consumer_group_offsets()` raised a
  `SystemError` for the latter). These subclasses pass the request checks but are not
  supported: both methods now raise `TypeError` for them.
- Fix `confluent-kafka[rules]` failing to install on Python 3.14 unless google-re2
  could be built from source: the `google-re2<1.1.20251105` pin, kept for Python 3.9
  wheels, excluded the first google-re2 release with Python 3.14 wheels. It now
  applies to Python 3.9 only.
- Fix `oauth_cb` failure handling. A token refresh whose `oauth_cb` returned an
  invalid value was never retried, so the client stopped refreshing its token. When
  `oauth_cb` failed while a client was created, the constructor waited 10 seconds
  and raised a generic timeout error, or a `SystemError` for a consumer with an
  `error_cb`. It now raises the callback's error right away, and the `_AUTHENTICATION`
  error that `error_cb` gets for a failed refresh includes it too. Creating a client
  with an `oauth_cb` also no longer takes at least a second, and Ctrl+C now interrupts
  the wait for its first token.
  The text of the `oauth_cb` exception now also appears in librdkafka's log when a
  broker connection has no token to log in with. Exceptions from token libraries can
  include the response of the identity provider. librdkafka reports a failed refresh
  to `error_cb` only when its text differs from the previous failure's, so an
  `oauth_cb` whose exceptions include a timestamp or a request id makes `error_cb` get
  an `_AUTHENTICATION` error for each failed refresh, every 10 seconds while the
  refreshes fail.

## v2.16.2

v2.16.2 adds wheels for Python 3.15 and 3.15t and drops Python 3.8. The
library code is the same as in v2.16.1.

### Enhancements

- Add Python 3.15 and 3.15t (free-threaded) wheels. The `rules` extra
  (CSFLE and data quality rules) can't be installed on Python 3.15 yet, as
  its `tink` and `google-re2` dependencies publish no Python 3.15 wheels (#2406)
- Drop Python 3.8 support. Python 3.8 reached end of life in October 2024 (#2406)


confluent-kafka-python 2.16.2 is based on librdkafka 2.16.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.16.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.16.1

### Fixes

- Require `certifi>=2026.10.19` for the Schema Registry client. When
  `ssl.ca.location` is not set (and the `SSL_CERT_FILE` and `SSL_CERT_DIR`
  environment variables are not set), the client verifies Schema Registry
  certificates against the `certifi` CA bundle, and earlier `certifi` releases
  still trust the eMudhra root whose intermediate CA keys were compromised
  ([details](https://emudhra.we-have-a-problem.com/)). This update does not
  change custom trust stores configured through `ssl.ca.location`,
  `SSL_CERT_FILE` or `SSL_CERT_DIR`; keep those up to date separately.
- Fix `MetadataTags.__hash__` raising `TypeError` on unhashable list values so schemas with `metadata.tags` can be cached (#2385)
- Fix `TopicPartition` string formatting showing `%I32d` instead of the partition number on Windows (#2374)


confluent-kafka-python 2.16.1 is based on librdkafka 2.16.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.16.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.16.0

v2.16.0 is a feature release with the following features, fixes and enhancements:

### Enhancements
- `confluent_kafka` now declares itself GIL-safe, enabling real multi-core parallelism on free-threaded CPython builds. See the [Multithreading Guide](docs/multithreading-guide.md) for thread-safety details and free-threaded caveats. (#2347)
- Add Python 3.14t wheels (#2352)
- Add Linux s390x (IBM Z) wheels, including Python 3.14t (#2360)
- Producer `close()` now aborts any open transaction (#2347)
- Async IO Consumer's default worker pool size has been increased from 2 to 100 (#2347)
- Add support for CPython free-threading (PEP 703) to enable true multi-core parallel execution in No-GIL environments (#2347)
- `SerializingProducer` and `DeserializingConsumer` accept a *serde builder*
  when not passing a ready-made serde, through the new `key.serializer.builder` /
  `value.serializer.builder` and `key.deserializer.builder` /
  `value.deserializer.builder` configuration properties. Serdes built this way,
  and any Schema Registry client the builder created for them, are owned by the
  client and closed by its `close()`; ready-made serdes remain the
  application's. This API is experimental (#2364).
- Serdes that resolve subjects through the Schema Registry *associated* subject
  name strategy are now given the Kafka cluster id automatically. The id is
  resolved lazily, on the first subject lookup, so creating a client never
  waits on a broker, and concurrent lookups share a single `cluster_id()`
  call; until a broker has been reached the lookup raises a
  `SerializationError` naming `subject.name.strategy.kafka.cluster.id`, which
  can be set to supply the id explicitly. The new serde hooks
  (`set_cluster_id_resolver()`, `close()`) are experimental (#2364).
- New `Producer.cluster_id()`, `Consumer.cluster_id()` and
  `AdminClient.cluster_id()` (also on `AIOProducer` and `AIOConsumer`),
  returning the id of the cluster the client is connected to. This API is
  experimental (#2364).
- New asyncio clients `AsyncSerializingProducer` and `AsyncDeserializingConsumer`
  in `confluent_kafka.aio`, the counterparts of `SerializingProducer` and
  `DeserializingConsumer` built on `AIOProducer` / `AIOConsumer`, accepting the
  asyncio Schema Registry serdes and their builders. These classes are
  experimental (#2364).
- New `Message.deserialized_key()` and `Message.deserialized_value()`, which
  return the same objects as `key()` and `value()` but are typed with the
  deserialized types on a `DeserializingConsumer`. `SerializingProducer` and
  `DeserializingConsumer` are now generic in their key and value types. This
  API is experimental (#2364).
- Add support for saving Azure key version with DEK (#2306)
- Pass context when clients make KEK calls to DEK Registry (#2308)
- Schema Registry: add support for the DLQ (dead-letter-queue) rule action
  (`DlqAction`). When a rule fails, the record is teed to a configured DLQ
  topic and the original serialize/deserialize call still raises. With the
  default (global) `RuleRegistry` the DLQ is best-effort; set
  `dlq.auto.flush=true` or give the serde its own `RuleRegistry` (closable on
  shutdown) for durability.
- Add support for inline validation rules (#2326)
- Add Variant, Decimal, and Timestamp CEL functions (#2332)

### Fixes

- Raise `SerializationError` for Unicode encoding and decoding failures in string serializers.
- Fix concurrency safety issues in `Producer`, `Consumer`, `AdminClient`, and
  `Message` classes (#2347)
- Serialize concurrent access to a shared `Consumer` instance across threads
  instead of leaving it as undefined behavior (#2347)
- Prefer httpx2 over httpx for Schema Registry to avoid Authlib deprecation warnings (#2351)
- Fix KafkaError error strings raising/garbling on non-UTF-8 locales (#2331)
- Fix crash on nullable array of $ref items in JSON Schema CSFLE (#2370)
- Fix `Producer.purge()` ignoring `in_queue`, `in_flight` and `blocking` set to `False` on big-endian platforms such as s390x (#2345)


## v2.15.1

### Fixes

- `DeserializingConsumer` and `DeserializingShareConsumer` now deserialize the
  message key before the value, matching `SerializingProducer` and the Java
  client. When both key and value fail to deserialize, the key error is now
  surfaced instead of the value error.
- Minor fix for subjectPrefix parameter in subjects API (#2311)
- Fix race conditions (#2315)
- Fix segmentation fault after calling `AdminClient.delete_records()` followed
  by another Admin API call (e.g. `list_topics()`) on Python 3.14.
- Use `asyncio.get_running_loop()` instead of `asyncio.get_event_loop()` to avoid creating a new event loop and raise an error in case a loop isn't available (@AlexCai26, #2339).


confluent-kafka-python 2.15.1 is based on librdkafka 2.15.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.15.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.15.0

### [KIP-932](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka) Queues for Kafka – Now in **Preview**

confluent-kafka-python 2.15.0 adds a **Preview** implementation of the KIP-932 share consumer (Queues for Kafka). Members of a share group cooperatively consume from the same partitions with per-record acquire/acknowledge semantics and redelivery, providing queue-like consumption on top of Kafka.

- New `ShareConsumer` and `DeserializingShareConsumer` clients: subscribe, batch poll (`poll()` returns a `Messages` batch), and close (with context-manager support).
- Implicit (default) and explicit acknowledgement modes (`share.acknowledgement.mode`), with `AcknowledgeType` ACCEPT / RELEASE / REJECT and `Message.delivery_count()`.
- Synchronous and asynchronous commit (`commit_sync` / `commit_async`) and an acknowledgement-commit callback.
- Runtime SASL credential updates (`set_sasl_credentials`) and new `IllegalStateException` / `ConcurrentModificationException` exceptions.
- (#2217, #2239, #2241, #2252, #2253, #2265, #2273, #2277, #2279)

See the [Share Consumer guide](docs/kip-932-share-consumer.md) and the [Share consumers section of librdkafka's INTRODUCTION.md](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#share-consumers-queues-for-kafka).

**Note:** The share consumer is currently in **Preview** and should not be used in production environments. Its public interfaces may change before General Availability, and known limitations apply (see the guide). The share consumer is single-threaded and not thread-safe. It requires a broker with share groups enabled (generally available in Apache Kafka 4.2.0).

### Features

- New optional install `confluent-kafka[oauthbearer-aws]` provides AWS IAM-based
  OAUTHBEARER authentication via AWS STS `GetWebIdentityToken`. Activate by setting `sasl.oauthbearer.method=oidc`,
`sasl.oauthbearer.metadata.authentication.type=aws_iam`, and
`sasl.oauthbearer.config="region=...,audience=..."`. See the
[AWS IAM OAUTHBEARER guide](docs/oauthbearer-aws.md) for full configuration, and
[`examples/oauth_oidc_ccloud_aws_iam.py`](examples/oauth_oidc_ccloud_aws_iam.py)
for a worked example.

### Enhancements

- Add support for union-of-pools and auto pool mapping for Schema Registry (#2182)

### Fixes

- Fix Encryption fails when expanded union types have two references to the same record (@ChristophMajcenAtXxxlutz, #2262)
- Make orjson optional in JSON serdes with stdlib json fallback (#2281)
- Handle non-http errors during retries (#2292)
- Use TLS certification verification with Hashicorp Vault (#2294)


confluent-kafka-python v2.15.0 is based on librdkafka v2.15.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.15.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v2.14.2 - 2026-06-03

v2.14.2 is a maintenance release with the following fixes and enhancements:

### Fixes

- Fix URL joining in Python client (#2228)
- Handle anyOf/allOf in JSON transforms (#2237)
- Fix redefining a named Avro type in a diamond dependency pattern (#2238)
- Fix typing_extensions import errors on Python 3.12 (#2232)
- Fix Encryption fails when referencing self defined types (#2254)


confluent-kafka-python v2.14.2 is based on librdkafka v2.14.2, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.14.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v2.14.1

There was no 2.14.1 release of the Python Client.



## v2.14.0 - 2026-04-01

v2.14.0 is a feature release with the following features, fixes and enhancements:

### Enhancements

- Implement async context manager protocol for AIOProducer and AIOConsumer (#2180)
- Add AssociatedNameStrategy (#2194)
- Add enableAt to RuleSet (#2218)

### Fixes

- Ensure normalize.schemas config is passed during Protobuf ref lookup #2214
- Fix type annotations for context manager hooks so that they are correct for subclasses (#2181)
- Fix OAuth callback handling for Async IO clients to prevent initialization failures (#2219)


confluent-kafka-python v2.14.0 is based on librdkafka v2.14.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.14.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v2.13.2 - 2026-03-02

v2.13.2 is a maintenance release with the following fixes and enhancements:

### Enhancements

- Add Confluent-Client-Version header to requests to SR, Python client (#2148)
- Add UAMI OAuth changes (#2189)

### Fixes

- Fixed memory leak in `Producer.produce()` when called with headers and raises `BufferError` (queue full) or `RuntimeError` (producer closed). The allocated `rd_headers` memory is now properly freed in error paths before returning. Fixes Issue [#2167](https://github.com/confluentinc/confluent-kafka-python/issues/2167).
- Fixed type hinting of `KafkaError` class, `Consumer.__init()__`, `Producer.__init()__`, `Producer.produce()` and `Consumer.commit()` and introduced a script in tools directory to keep error codes up to date. Fixes Issue [#2168](https://github.com/confluentinc/confluent-kafka-python/issues/2168).
- Fix the token expiration logic in SR Oauth (#2177)
- Ensure use of cachetools is thread-safe (#2178)
- Remove passing resolver in json validate (#2186)
- Fix JSON schema resolver bug (#2188)


## v2.13.0 - 2025-12-15

v2.13.0 is a feature release with the following features, fixes and enhancements:

### Enhancements

- Enforced type hinting for all interfaces
- Handle OAuth Token Refreshes using background thread for Admin, Producer and Consumer clients (#2130)
- Added black and isort linting rules and enforcement to codebase (#2133, #2137)
- Enabled direct creation of Message objects (#2128)
- Added `close()` method to producer (#2039)
- Added context manager for librdkafka classes to enable easy scope cleanup (#2114)
- Expose deterministic partitioner functions (#2116)
- Add Accept-Version header for schemas (#2117)
- Enhanced the BufferTimeoutManager to flush the librdkafka queue
- Remove experimental module designation for Async classes (#2143)
- Add `__len__` function to AIOProducer (#2140)
- Enhance Message class to include serialisation support and rich comparison (#2153)
- Support Strict Validation Flags in Avro Serializers (#2147)

### Fixes

- Type hint `__enter__` to return the same object type that called it (#2157)
- Fixed `Consumer.poll()`, `Consumer.consume()`, `Producer.poll()`, and `Producer.flush()` blocking indefinitely and not responding to Ctrl+C (KeyboardInterrupt) signals. The implementation now uses a "wakeable poll" pattern that breaks long blocking calls into smaller chunks (200ms) and periodically re-acquires the Python GIL to check for pending signals. This allows Ctrl+C to properly interrupt blocking operations. Fixes Issues [#209](https://github.com/confluentinc/confluent-kafka-python/issues/209) and [#807](https://github.com/confluentinc/confluent-kafka-python/issues/807) (#2126).
- Fix support for wrapped Avro unions (#2134)
- Fixed segfault exceptions on calls against objects that had closed internal objects (#2122)
- Handle evolution during field transformation of schemas (#2121)
- Handle null group name to prevent segfault in Admin `list_consumer_group_offsets()` (#2118)
- Ensure schemaId initialization is thread-safe (#2120)
- Fix error propagation rule for Python's C API
- Fix SR delete behavior with client-side caching
- Don't leave NewTopic partially-initialized on error (#2151)
- Fix formatting issue of TopicPartition that causes SystemError on Windows (#2141)
- Add Py_None check for msg and offset params in `commit()` and `store_offsets()` (#2145)
- Fix experimental module references (#2144)
- Update outdated example in README.md (#2150)

confluent-kafka-python v2.13.0 is based on librdkafka v2.13.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.13.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## 2.12.2 - 2025-11-06

v2.12.2 is a hotfix for a critical problem found with Schema Registry clients in the 2.12.1 release:

- Fix IndexOutOfBoundsException when evolving Avro schema that uses rules

## v2.12.1 - 2025-10-21

v2.12.1 is a maintenance release with the following fixes:

- Restored macOS binaries compatibility with macOS 13
- `libversion()` now returns the string/integer tuple for varients on version -- use `version()` for string only response
- Added Python 3.14 support and dropped 3.7 support -- Free-threaded capabilities not fully supported yet
- Fixed use.schema.id in `sr.lookup_schema()`
- Removed tomli dependency from standard (non-documentation) requirements
- Fixed experimental asyncio example files to correctly use new capabilities
- Fixed invalid argument error on schema lookups on repeat requests
- Fixed documentation generation and added error checks for builds to prevent future breaks


## v2.12.0 - 2025-10-09

v2.12.0 is a feature release with the following enhancements:

### [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) – General Availability
Starting with __confluent-kafka-python 2.12.0__, the next generation consumer group rebalance protocol defined in **[KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)** is **production-ready**. Please refer to the following [migration guide](docs/kip-848-migration-guide.md) for moving from `classic` to `consumer` protocol.

**Note:** The new consumer group protocol defined in [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) is not enabled by default. There are few contract change associated with the new protocol and might cause breaking changes. `group.protocol` configuration property dictates whether to use the new `consumer` protocol or older `classic` protocol. It defaults to `classic` if not provided.

### AsyncIO Producer
 Introduces beta class `AIOProducer` for asynchronous message production in asyncio applications.

#### Added

- AsyncIO Producer (experimental): Introduces beta class `AIOProducer` for
  asynchronous message production in asyncio applications. This API offloads
  blocking librdkafka calls to a thread pool and schedules common callbacks
  (`error_cb`, `throttle_cb`, `stats_cb`, `oauth_cb`, `logger`) onto the event
  loop for safe usage inside async frameworks.

#### Features

- Batched async produce: `await AIOProducer(...).produce(topic, value=...)`
  buffers messages and flushes when the buffer threshold or timeout is reached.
- Async lifecycle: `await producer.flush()`, `await producer.purge()`, and
  transactional operations (`init_transactions`, `begin_transaction`,
  `commit_transaction`, `abort_transaction`).

#### Limitations

- Per-message headers are not supported in the current batched async produce
  path. If headers are required, use the synchronous `Producer.produce(...)` or
  offload a sync produce call to a thread executor within your async app.

#### Guidance

- Use the AsyncIO Producer inside async apps/servers (FastAPI/Starlette, aiohttp,
  asyncio tasks) to avoid blocking the event loop.
- For batch jobs, scripts, or highest-throughput pipelines without an event
  loop, the synchronous `Producer` remains recommended.

### Enhancement and Fixes

- Kafka OAuth/OIDC metadata based authentication examples with Azure IMDS (#2083).


confluent-kafka-python v2.12.0 is based on librdkafka v2.12.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.12.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.11.1 - 2025-08-18

v2.11.1 is a maintenance release with the following fixes:

confluent-kafka-python v2.11.1 is based on librdkafka v2.11.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.11.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.11.0 - 2025-07-03

v2.11.0 is a feature release with the following enhancements:

### Fixes
- Fix error propagation rule for Python's C API to prevent SystemError when callbacks raise exceptions (#865)

confluent-kafka-python v2.11.0 is based on librdkafka v2.11.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.11.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.10.1 - 2025-06-11

v2.10.1 is a maintenance release with the following fixes:

- Handled `None` value for optional `ctx` parameter in  `ProtobufDeserializer` (#1939)
- Handled `None` value for optional `ctx` parameter in  `AvroDeserializer` (#1973)
- Handled ctx=None for AvroDeserializer and ProtobufDeserializer in __call__ (#1974)
- Fix possible NPE in CSFLE executor (#1980)
- Support for schema id in header (#1978)
- Raise an error if Protobuf deprecated format is specified (#1986)
- Implement Async Schema Registry client (#1965)

confluent-kafka-python v2.10.1 is based on librdkafka v2.10.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.10.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.

## v2.10.0 - 2025-04-18

v2.10.0 is a feature release with the following fixes and enhancements:

- [KIP-848] Group Config is now supported in AlterConfigs, IncrementalAlterConfigs and DescribeConfigs. (#1856)
- [KIP-848] `describe_consumer_groups()` now supports KIP-848 introduced `consumer` groups. Two new fields for consumer group type and target assignment have also been added. Type defines whether this group is a `classic` or `consumer` group. Target assignment is only valid for the `consumer` protocol and its defaults to NULL. (#1873).

confluent-kafka-python v2.10.0 is based on librdkafka v2.10.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.10.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

## v2.9.0 - 2025-03-28

v2.9.0 is a feature release with the following fixes and enhancements:

 - Add Client Credentials OAuth support for Schema Registry (#1919)
 - Add custom OAuth support for Schema Registry (#1925)
 - Add utilities to convert decimals from/to Protobuf (#1946)
 - Add support for passing schema ID during serialization (#1949)

confluent-kafka-python v2.9.0 is based on librdkafka v2.8.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.8.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

## v2.8.2 - 2025-02-28

v2.8.2 is a maintenance release with the following fixes and enhancements:

 - Fixed caching to ensure cached schema matches input. (#1922)
 - Fix handling of named Avro schemas (#1928)

confluent-kafka-python v2.8.2 is based on librdkafka v2.8.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.8.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

Note: Versioning is skipped due to breaking change in v2.8.1.
Do not run software with v2.8.1 installed.


## v2.8.0 - 2025-01-07

v2.8.0 is a feature release with the features, fixes and enhancements:

confluent-kafka-python v2.8.0 is based on librdkafka v2.8.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.8.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.7.0 - 2024-12-21

v2.7.0 is a feature release with the features, fixes and enhancements present in v2.6.2 including the following fix:

- Added missing dependency on googleapis-common-protos when using protobufs. (#1881, @tenzer)

confluent-kafka-python v2.7.0 is based on librdkafka v2.6.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.6.2 - 2024-12-18

> [!WARNING]
> Due to an error in which we included dependency changes to a recent patch release, Confluent recommends users to **refrain from upgrading to 2.6.2** of Confluent Kafka. Confluent will release a new minor version, 2.7.0, where the dependency changes will be appropriately included. Users who have already upgraded to 2.6.2 and made the required dependency changes are free to remain on that version and are recommended to upgrade to 2.7.0 when that version is available. Upon the release of 2.7.0, the 2.6.2 version will be marked deprecated.
We apologize for the inconvenience and appreciate the feedback that we have gotten from the community.

v2.6.2 is a feature release with the following features, fixes and enhancements:

Note: This release modifies the dependencies of the Schema Registry client.
If you are using the Schema Registry client, please ensure that you install the
extra dependencies using the following syntax:

```
pip install confluent-kafka[schemaregistry]
```

or

```
pip install confluent-kafka[avro,schemaregistry]
```

Please see the [README.md](README.md) for more information.

 - Support for Data Contracts with Schema Registry, including
   - Data Quality rules
   - Data Transformation rules
   - Client-Side Field Level Encryption (CSFLE)
   - Schema Migration rules (requires Python 3.9+)
 - Migrated the Schema Registry client from requests to httpx
 - Add support for multiple URLs (#409)
 - Allow configuring timeout (#622)
 - Fix deletion semantics (#1127)
 - Python deserializer can take SR client (#1174)
 - Fix handling of Avro unions (#1562)
 - Remove deprecated RefResolver for JSON (#1840)
 - Support delete of subject version (#1851)

confluent-kafka-python is based on librdkafka v2.6.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.6.1 - 2024-11-18

v2.6.1 is a maintenance release with the following fixes and enhancements:

 - Migrated build system from `setup.py` to `pyproject.toml` in accordance with `PEP 517` and `PEP 518`, improving project configuration, build system requirements management, and compatibility with modern Python packaging tools like `pip` and `build`. (#1592)
 - Removed python 3.6 support. (#1592)
 - Added an example for OAUTH OIDC producer with support for confluent cloud (#1769, @sarwarbhuiyan)

confluent-kafka-python is based on librdkafka v2.6.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.6.0 - 2024-10-11

v2.6.0 is a feature release with the following features, fixes and enhancements:

- Added Python 3.13 wheels (#1828).
- [KIP-848 EA](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol): Admin API for listing consumer groups now has an optional filter to return only groups of given types (#1830).
- [KIP-460](https://cwiki.apache.org/confluence/display/KAFKA/KIP-460%3A+Admin+Leader+Election+RPC) Admin Leader Election RPC (#1818)
- Added Transactional id resource type for ACL operations (@JohnPreston, #1834).

confluent-kafka-python is based on librdkafka v2.6.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.5.3 - 2024-09-02

v2.5.3 is a maintenance release with the following fixes and enhancements:

### Fixes

* Fix an assert being triggered during push telemetry call when no metrics matched on the client side.
* Minor enhancement to JSONDeserializer to retrieve schema from Schema Registry if not provided

confluent-kafka-python is based on librdkafka v2.5.3, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v2.5.3)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v2.5.0 - 2024-07-10

> [!WARNING]
This version has introduced a regression in which an assert is triggered during **PushTelemetry** call. This happens when no metric is matched on the client side among those requested by broker subscription.
>
> You won't face any problem if:
> * Broker doesn't support [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability).
> * [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) feature is disabled on the broker side.
> * [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) feature is disabled on the client side. This is enabled by default. Set configuration `enable.metrics.push` to `false`.
> * If [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) is enabled on the broker side and there is no subscription configured there.
> * If [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) is enabled on the broker side with subscriptions that match the [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) metrics defined on the client.
>
> Having said this, we strongly recommend using `v2.5.3` and above to not face this regression at all.

v2.5.0 is a feature release with the following features, fixes and enhancements:

 - [KIP-107](https://cwiki.apache.org/confluence/display/KAFKA/KIP-107%3A+Add+deleteRecordsBefore%28%29+API+in+AdminClient) Added delete_records API. (#1710)
 - Added an example to show the usage of the custom logger with `AdminClient`. (#1758)
 - Improve caching on Schema Registry client. (#1744)
 - Removed usage of `strcpy` to enhance security of the client. (#1745)
 - Removed support for centos6 and centos7. (#1776)
 - Fixed invalid write in `OAUTHBEARER/OIDC` extensions copy. (#1745)
 - Fixed documentation for default value of `operation_timeout` and `request_timeout` in various Admin apis. (#1710)
 - Fixed an issue related to import error of `TopicCollection` and `TopicPartitionInfo` classes when importing through other module like mypy. (#1764)
 - Fixed a segfault when `commit` or `store_offsets` consumer method is called incorrectly with errored Message object. (#1754)
 - Fixed `logger` not working when provided as an argument to `AdminClient` instead of a configuration property. (#1758)
 - Fixed some memory leaks related to `PyDict_SetItem`. (#1710)

confluent-kafka-python is based on librdkafka v2.5.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.5.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.4.0 - 2024-05-07

v2.4.0 is a feature release with the following features, fixes and enhancements:

 - [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol): Added KIP-848 based new consumer group rebalance protocol. The feature is an **Early Access**: not production ready yet. Please refer [detailed doc](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#next-generation-of-the-consumer-group-protocol-kip-848) for more information.
 - Fix segfault with describe_topics and flaky connection (@lpsinger, #1692)

confluent-kafka-python is based on librdkafka v2.4.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.4.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.3.0

v2.3.0 is a feature release with the following features, fixes and enhancements:

 - Add Python 3.12 wheels
 - [KIP-117](https://cwiki.apache.org/confluence/display/KAFKA/KIP-117%3A+Add+a+public+AdminClient+API+for+Kafka+admin+operations): Add support for AdminAPI `describe_cluster()` and `describe_topics()`. (@jainruchir, #1635)
 - [KIP-430](https://cwiki.apache.org/confluence/display/KAFKA/KIP-430+-+Return+Authorized+Operations+in+Describe+Responses):
   Return authorized operations in Describe Responses. (@jainruchir, #1635)
 - [KIP-516](https://cwiki.apache.org/confluence/display/KAFKA/KIP-516%3A+Topic+Identifiers): Partial support of topic identifiers. Topic identifiers in metadata response are available through the new describe_topics function (#1645).
 - [KIP-396](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=97551484): completed the implementation with the addition of `list_offsets` (#1576).
 - Add `Rack` to the `Node` type, so AdminAPI calls can expose racks for brokers
   (currently, all Describe Responses) (#1635, @jainruchir).
 - Fix the Describe User Scram Credentials for Describe all users or empty users list. Please refer to
   issue(https://github.com/confluentinc/confluent-kafka-python/issues/1616) for more details (#1630).

confluent-kafka-python is based on librdkafka v2.3.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.3.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.2.0

v2.2.0 is a feature release with the following features, fixes and enhancements:

 - [KIP-339](https://cwiki.apache.org/confluence/display/KAFKA/KIP-339%3A+Create+a+new+IncrementalAlterConfigs+API)
   IncrementalAlterConfigs API (#1517).
 - [KIP-554](https://cwiki.apache.org/confluence/display/KAFKA/KIP-554%3A+Add+Broker-side+SCRAM+Config+API):
   User SASL/SCRAM credentials alteration and description (#1575).
 - Added documentation with an example of FIPS compliant communication with Kafka cluster.
 - Fixed wrong error code parameter name in KafkaError.

confluent-kafka-python is based on librdkafka v2.2.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.2.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.1.1

v2.1.1 is a maintenance release with the following fixes and enhancements:

### Fixes

- Added a new ConsumerGroupState UNKNOWN. The typo state UNKOWN is deprecated and will be removed in the next major version.
- Fix some Admin API documentation stating -1 for infinite timeout incorrectly.
  Request timeout can't be infinite.

confluent-kafka-python is based on librdkafka v2.1.1, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v2.1.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.1.0

v2.1.0 is a feature release with the following features, fixes and enhancements:

- Added `set_sasl_credentials`. This new method (on the Producer, Consumer, and AdminClient) allows modifying the stored
  SASL PLAIN/SCRAM credentials that will be used for subsequent (new) connections to a broker (#1511).
- Wheels for Linux / arm64 (#1496).
- Added support for Default num_partitions in CreateTopics Admin API.
- Added support for password protected private key in CachedSchemaRegistryClient.
- Add reference support in Schema Registry client. (@RickTalken, #1304)
- Migrated travis jobs to Semaphore CI (#1503)
- Added support for schema references. (#1514 and @slominskir #1088)
- [KIP-320](https://cwiki.apache.org/confluence/display/KAFKA/KIP-320%3A+Allow+fetchers+to+detect+and+handle+log+truncation):
  add offset leader epoch methods to the TopicPartition and Message classes (#1540).

confluent-kafka-python is based on librdkafka v2.1.0, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v2.1.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.0.2

v2.0.2 is a feature release with the following features, fixes and enhancements:

 - Added Python 3.11 wheels.
 - [KIP-222](https://cwiki.apache.org/confluence/display/KAFKA/KIP-222+-+Add+Consumer+Group+operations+to+Admin+API)
   Add Consumer Group operations to Admin API.
 - [KIP-518](https://cwiki.apache.org/confluence/display/KAFKA/KIP-518%3A+Allow+listing+consumer+groups+per+state)
   Allow listing consumer groups per state.
 - [KIP-396](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=97551484)
   Partially implemented: support for AlterConsumerGroupOffsets.
 - As result of the above KIPs, added (#1449)
   - `list_consumer_groups` Admin operation. Supports listing by state.
   - `describe_consumer_groups` Admin operation. Supports multiple groups.
   - `delete_consumer_groups` Admin operation. Supports multiple groups.
   - `list_consumer_group_offsets` Admin operation. Currently, only supports 1 group with multiple partitions. Supports require_stable option.
   - `alter_consumer_group_offsets` Admin operation. Currently, only supports 1 group with multiple offsets.
 - Added `normalize.schemas` configuration property to Schema Registry client (@rayokota, #1406)
 - Added metadata to `TopicPartition` type and `commit()` (#1410).
 - Added `consumer.memberid()` for getting member id assigned to
   the consumer in a consumer group (#1154).
 - Implemented `nb_bool` method for the Producer, so that the default (which uses len)
   will not be used. This avoids situations where producers with no enqueued items would
   evaluate to False (@vladz-sternum, #1445).
 - Deprecated `AvroProducer` and `AvroConsumer`. Use `AvroSerializer` and `AvroDeserializer` instead.
 - Deprecated `list_groups`. Use `list_consumer_groups` and `describe_consumer_groups` instead.
 - Improved Consumer Example to show atleast once semantics.
 - Improved Serialization and Deserialization Examples.
 - Documentation Improvements.

## Upgrade considerations

OpenSSL 3.0.x upgrade in librdkafka requires a major version bump, as some
 legacy ciphers need to be explicitly configured to continue working,
 but it is highly recommended NOT to use them. The rest of the API remains
 backward compatible.

confluent-kafka-python is based on librdkafka 2.0.2, see the
[librdkafka v2.0.0 release notes](https://github.com/edenhill/librdkafka/releases/tag/v2.0.0)
and later ones for a complete list of changes, enhancements, fixes and upgrade considerations.

**Note: There were no v2.0.0 and v2.0.1 releases.**

## v1.9.2

v1.9.2 is a maintenance release with the following fixes and enhancements:

 - Support for setting principal and SASL extensions in oauth_cb
   and handle failures (@Manicben, #1402)
 - Wheel for macOS M1/arm64
 - KIP-140 Admin API ACL fix:
   When requesting multiple create_acls or delete_acls operations,
   if the provided ACL bindings or ACL binding filters are not
   unique, an exception will be thrown immediately rather than later
   when the responses are read. (#1370).
 - KIP-140 Admin API ACL fix:
   Better documentation of the describe and delete ACLs behavior
   when using the MATCH resource patter type in a filter. (#1373).
 - Avro serialization examples:
   added a parameter for using a generic or specific Avro schema. (#1381).

confluent-kafka-python is based on librdkafka v1.9.2, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.9.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.9.1

There was no 1.9.1 release of the Python Client.


## v1.9.0

This is a feature release:

 - OAUTHBEARER OIDC support
 - KIP-140 Admin API ACL support

### Fixes

 - The warnings for `use.deprecated.format` (introduced in v1.8.2)
   had its logic reversed, which result in warning logs to be emitted when
   the property was correctly configured, and the log message itself also
   contained text that had it backwards.
   The warning is now only emitted when `use.deprecated.format` is set
   to the old legacy encoding (`True`). #1265
 - Use `str(Schema)` rather than `Schema.to_json` to prevent fastavro
   from raising exception `TypeError: unhashable type: 'mappingproxy'`.
   (@ffissore, #1156, #1197)
 - Fix the argument order in the constructor signature for
   AvroDeserializer/Serializer: the argument order in the constructor
   signature for AvroDeserializer/Serializer was altered in v1.6.1, but
   the example is not changed yet. (@DLT1412, #1263)
 - Fix the json deserialization errors from `_schema_loads` for
   valid primitive declarations. (@dylrich, #989)

confluent-kafka-python is based on librdkafka v1.9.0, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.9.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.8.2

v1.8.2 is a maintenance release with the following fixes and enhancements:

 - **IMPORTANT**: Added mandatory `use.deprecated.format` to
   `ProtobufSerializer` and `ProtobufDeserializer`.
   See **Upgrade considerations** below for more information.
 - **Python 2.7 binary wheels are no longer provided.**
   Users still on Python 2.7 will need to build confluent-kafka from source
   and install librdkafka separately, see [README.md](README.md#Prerequisites)
   for build instructions.
 - Added `use.latest.version` and `skip.known.types` (Protobuf) to
   the Serializer classes. (Robert Yokota, #1133).
 - `list_topics()` and `list_groups()` added to AdminClient.
 - Added support for headers in the SerializationContext (Laurent Domenech-Cabaud)
 - Fix crash in header parsing (Armin Ronacher, #1165)
 - Added long package description in setuptools (Bowrna, #1172).
 - Documentation fixes by Aviram Hassan and Ryan Slominski.
 - Don't raise AttributeError exception when CachedSchemaRegistryClient
   constructor raises a valid exception.

confluent-kafka-python is based on librdkafka v1.8.2, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.8.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.

**Note**: There were no v1.8.0 and v1.8.1 releases.


## Upgrade considerations

### Protobuf serialization format changes

Prior to this version the confluent-kafka-python client had a bug where
nested protobuf schemas indexes were incorrectly serialized, causing
incompatibility with other Schema-Registry protobuf consumers and producers.

This has now been fixed, but since the old defect serialization and the new
correct serialization are mutually incompatible the user of
confluent-kafka-python will need to make an explicit choice which
serialization format to use during a transitory phase while old producers and
consumers are upgraded.

The `ProtobufSerializer` and `ProtobufDeserializer` constructors now
both take a (for the time being) configuration dictionary that requires
the `use.deprecated.format` configuration property to be explicitly set.

Producers should be upgraded first and as long as there are old (<=v1.7.0)
Python consumers reading from topics being produced to, the new (>=v1.8.2)
Python producer must be configured with `use.deprecated.format` set to `True`.

When all existing messages in the topic have been consumed by older consumers
the consumers should be upgraded and both new producers and the new consumers
must set `use.deprecated.format` to `False`.


The requirement to explicitly set `use.deprecated.format` will be removed
in a future version and the setting will then default to `False` (new format).






## v1.7.0

v1.7.0 is a maintenance release with the following fixes and enhancements:

- Add error_cb to confluent_cloud.py example (#1096).
- Clarify that doc output varies based on method (@slominskir, #1098).
- Docs say Schema when they mean SchemaReference (@slominskir, #1092).
- Add documentation for NewTopic and NewPartitions (#1101).

confluent-kafka-python is based on librdkafka v1.7.0, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.7.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.6.1

v1.6.1 is a feature release:

 - KIP-429 - Incremental consumer rebalancing support.
 - OAUTHBEARER support.

### Fixes

 - Add `return_record_name=True` to AvroDeserializer (@slominskir, #1028)
 - Fix deprecated `schema.Parse` call (@casperlehmann, #1006).
 - Make reader schema optional in AvroDeserializer (@97nitt, #1000).
 - Add `**kwargs` to legacy AvroProducer and AvroConsumer constructors to
   support all Consumer and Producer base class constructor arguments, such
   as `logger` (@venthur, #699).
 - Add bool for permanent schema delete (@slominskir, #1029).
 - The avro package is no longer required for Schema-Registry support (@jaysonsantos, #950).
 - Only write to schema cache once, improving performance (@fimmtiu, #724).
 - Improve Schema-Registry error reporting (@jacopofar, #673).
 - `producer.flush()` could return a non-zero value without hitting the
   specified timeout.


confluent-kafka-python is based on librdkafka v1.6.1, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.6.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.6.0

v1.6.0 is a feature release with the following features, fixes and enhancements:

 - Bundles librdkafka v1.6.0 which adds support for Incremental rebalancing,
   Sticky producer partitioning, Transactional producer scalabilty improvements,
   and much much more. See link to release notes below.
 - Rename asyncio.py example to avoid circular import (#945)
 - The Linux wheels are now built with manylinux2010 (rather than manylinux1)
   since OpenSSL v1.1.1 no longer builds on CentOS 5. Older Linux distros may
   thus no longer be supported, such as CentOS 5.
 - The in-wheel OpenSSL version has been updated to 1.1.1i.
 - Added `Message.latency()` to retrieve the per-message produce latency.
 - Added trove classifiers.
 - Consumer destructor will no longer trigger consumer_close(),
   `consumer.close()` must now be explicitly called if the application
   wants to leave the consumer group properly and commit final offsets.
 - Fix `PY_SSIZE_T_CLEAN` warning
 - Move confluent_kafka/ to src/ to avoid pytest/tox picking up the local dir
 - Added `producer.purge()` to purge messages in-queue/flight (@peteryin21, #548)
 - Added `AdminClient.list_groups()` API (@messense, #948)
 - Rename asyncio.py example to avoid circular import (#945)

confluent-kafka-python is based on librdkafka v1.6.0, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.6.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.5.2

v1.5.2 is a maintenance release with the following fixes and enhancements:

 - Add producer purge method with optional blocking argument (@peteryin21, #548)
 - Add AdminClient.list_groups API (@messense, #948)
 - Rename asyncio.py example to avoid circular import (#945)
 - Upgrade bundled OpenSSL to v1.1.1h (from v1.0.2u)
 - The Consumer destructor will no longer trigger `consumer.close()`
   callbacks, `consumer.close()` must now be explicitly called to cleanly
   close down the consumer and leave the group.
 - Fix `PY_SSIZE_T_CLEAN` warning in calls to produce().
 - Restructure source tree to avoid undesired local imports of confluent_kafka
   when running pytest.

confluent-kafka-python is based on librdkafka v1.5.2, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.5.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


**Note: There was no v1.5.1 release**


## v1.5.0

v1.5.0 is a maintenance release with the following fixes and enhancements:

 - Bundles librdkafka v1.5.0 - see release notes for all enhancements and fixes.
 - Documentation fixes
 - [Dockerfile examples](examples/docker)
 - [List offsets example](examples/list_offsets.py)

confluent-kafka-python is based on librdkafka v1.5.0, see the
[librdkafka release notes](https://github.com/edenhill/librdkafka/releases/tag/v1.5.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.
