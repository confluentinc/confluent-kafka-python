import decimal
import ipaddress
import logging
import socket
from io import BytesIO
from typing import Any, List, Optional, Set, Tuple, Union
from urllib.parse import urlsplit, urlunsplit

import referencing
from jsonschema import ValidationError, validate
from referencing import Registry, Resource
from referencing._core import Resolver
from referencing.exceptions import Unresolvable

from confluent_kafka.schema_registry import RuleKind
from confluent_kafka.schema_registry.common._httpx_compat import httpx
from confluent_kafka.schema_registry.serde import (
    VALIDATION_RULES_PROP,
    FieldTransform,
    FieldType,
    RuleConditionError,
    RuleContext,
    ValidationRule,
    ValidationRuleError,
    ValidationRuleExecutor,
    evaluate_validation_rule,
    parse_validation_rules,
)

__all__ = [
    'JsonMessage',
    'JsonSchema',
    'DEFAULT_SPEC',
    '_retrieve_via_httpx',
    'transform',
    '_transform_field',
    'validate_message',
    '_validate_subschemas',
    'get_type',
    '_disjoint',
    'get_inline_tags',
    '_json_loads',
    '_json_dumps',
    '_HAS_ORJSON',
]

# JSON codec: prefer orjson for speed, but fall back to the stdlib json module
# when orjson is unavailable (e.g. on free-threaded CPython builds that do not
# yet have orjson wheels). Both implementations accept str/bytes/bytearray for
# loads and return a str from dumps. The stdlib fallback mirrors orjson's wire
# output (compact separators, non-ASCII preserved) so serialized bytes stay
# consistent.
#
# Catch any exception (not just ImportError): orjson is a compiled extension and
# may be present yet fail to import/initialize (ABI mismatch, broken shared lib,
# init error raising OSError/RuntimeError/etc.). In that case we still degrade to
# the stdlib codec rather than letting the failure break this module -- and with
# it all JSON (de)serialization. Note `except Exception` deliberately does not
# catch KeyboardInterrupt/SystemExit (those are BaseException).
try:
    import orjson

    _HAS_ORJSON = True

    def _json_loads(data: Union[str, bytes, bytearray]) -> Any:
        return orjson.loads(data)

    def _json_dumps(obj: Any) -> str:
        return orjson.dumps(obj).decode("utf-8")

except Exception as _orjson_exc:
    if not isinstance(_orjson_exc, ImportError):
        # Absence (ImportError) is the normal optional-dependency case and is
        # silent; a present-but-broken orjson is unexpected, so surface it.
        logging.getLogger(__name__).warning(
            "orjson is installed but failed to import; falling back to the " "stdlib json module",
            exc_info=True,
        )

    import json as _stdlib_json

    _HAS_ORJSON = False

    def _json_loads(data: Union[str, bytes, bytearray]) -> Any:
        # json.loads accepts bytes/bytearray (auto-detecting the encoding)
        # since Python 3.6, matching orjson.loads.
        return _stdlib_json.loads(data)

    def _json_dumps(obj: Any) -> str:
        return _stdlib_json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


JSON_TYPE = "JSON"

JsonMessage = Union[
    None,  # 'null' Avro type
    str,  # 'string' and 'enum'
    float,  # 'float' and 'double'
    int,  # 'int' and 'long'
    decimal.Decimal,  # 'fixed'
    bool,  # 'boolean'
    list,  # 'array'
    dict,  # 'map' and 'record'
]

JsonSchema = Union[bool, dict]

DEFAULT_SPEC = referencing.jsonschema.DRAFT7  # type: ignore[attr-defined]

log = logging.getLogger(__name__)


class _ContextStringIO(BytesIO):
    """
    Wrapper to allow use of StringIO via 'with' constructs.
    """

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


def _is_blocked_ip(ip) -> bool:
    mapped = getattr(ip, 'ipv4_mapped', None)
    if mapped is not None:
        ip = mapped
    return not ip.is_global


def _guard_external_uri(uri: str):
    """Resolve ``uri`` once and refuse it if any answer is non-public.

    Returns the split URI and the validated addresses. The caller must
    connect to one of these addresses instead of resolving the host again:
    a second resolution is a DNS rebinding window, where the guard sees a
    public address and the HTTP client is then handed a private one.
    """
    parts = urlsplit(uri)
    if parts.scheme not in ('http', 'https'):
        raise ValueError("Refusing to retrieve schema from non-HTTP(S) URI: {}".format(uri))
    host = parts.hostname
    if not host:
        raise ValueError("Refusing to retrieve schema from URI without a host: {}".format(uri))
    try:
        infos = socket.getaddrinfo(host, parts.port or (443 if parts.scheme == 'https' else 80))
    except socket.gaierror as ex:
        raise ValueError("Could not resolve schema URI host {}: {}".format(host, ex)) from ex
    addresses = []
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if _is_blocked_ip(ip):
            raise ValueError("Refusing to retrieve schema from non-public address: {}".format(uri))
        if ip not in addresses:
            addresses.append(ip)
    if not addresses:
        raise ValueError("Could not resolve schema URI host {}".format(host))
    return parts, addresses


def _retrieve_via_httpx(uri: str):
    parts, addresses = _guard_external_uri(uri)
    host = parts.hostname
    # Pin the connection to a validated address. The original host is kept
    # in the Host header and as the TLS server name, so virtual hosting and
    # certificate verification still use the name from the URI. Proxy
    # environment variables are ignored: a proxy would resolve the host
    # again, outside the guard.
    host_header = "[{}]".format(host) if ":" in host else host
    if parts.port is not None:
        host_header += ":{}".format(parts.port)
    userinfo = ""
    if parts.username:
        userinfo = parts.username
        if parts.password:
            userinfo += ":" + parts.password
        userinfo += "@"
    last_error = None
    # trust_env is a Client option in both httpx and httpx2.
    with httpx.Client(follow_redirects=False, trust_env=False) as client:
        for ip in addresses:
            pinned_host = "[{}]".format(ip) if ip.version == 6 else str(ip)
            netloc = userinfo + pinned_host
            if parts.port is not None:
                netloc += ":{}".format(parts.port)
            pinned_uri = urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))
            try:
                response = client.get(
                    pinned_uri,
                    headers={"Host": host_header},
                    extensions={"sni_hostname": host},
                )
                return Resource.from_contents(response.json(), default_specification=DEFAULT_SPEC)
            except Exception as ex:
                last_error = ex
    raise last_error


def transform(
    ctx: RuleContext,
    schema: JsonSchema,
    ref_registry: Registry,
    ref_resolver: Resolver,
    path: str,
    message: JsonMessage,
    field_transform: FieldTransform,
) -> Optional[JsonMessage]:
    # Only proceed to transform the message if schema is of dict type
    if message is None or schema is None or schema is False:
        return message
    if schema is True:
        # Accepts any value, as an empty schema does
        schema = {}

    field_ctx = ctx.current_field()
    if field_ctx is not None:
        field_ctx.field_type = _value_type(schema, message)
    if isinstance(schema.get("type"), list) and len(schema["type"]) > 0:
        subschema = _validate_subtypes(schema, message, ref_registry, ref_resolver)
        if subschema is not None:
            return transform(ctx, subschema, ref_registry, ref_resolver, path, message, field_transform)
    all_of = schema.get("allOf")
    any_of = schema.get("anyOf")
    one_of = schema.get("oneOf")
    if all_of is not None or any_of is not None or one_of is not None:
        # The node's own items or properties, walked below, count as concrete too
        own = _declares_own_walk(schema, message)
        if all_of is not None:
            # A conjunct that declares nothing to walk adds nothing the walk can use, so it is
            # skipped when another conjunct is concrete; otherwise it is walked.
            typed = any(_is_concrete(*_resolve_with_resolver(s, ref_resolver)) for s in all_of)
            for subschema in all_of:
                conjunct, conjunct_resolver = _resolve_with_resolver(subschema, ref_resolver)
                if (
                    not _is_concrete(conjunct, conjunct_resolver)
                    and not _reaches_nested_empty(conjunct, conjunct_resolver)
                    and (typed or (own and not _is_empty_schema(conjunct)))
                ):
                    continue
                message = transform(ctx, subschema, ref_registry, ref_resolver, path, message, field_transform)
        elif one_of is not None:
            for subschema in one_of:
                resolved = _match_subschema(subschema, message, ref_registry, ref_resolver)
                if resolved is not None and not _skips_branch(
                    resolved, one_of, message, ref_registry, ref_resolver, own
                ):
                    message = transform(ctx, resolved, ref_registry, ref_resolver, path, message, field_transform)
                    break
        elif any_of is not None:
            original = message
            for subschema in any_of:
                resolved = _match_subschema(subschema, message, ref_registry, ref_resolver)
                if resolved is not None and not _skips_branch(
                    resolved, any_of, original, ref_registry, ref_resolver, own
                ):
                    message = transform(ctx, resolved, ref_registry, ref_resolver, path, message, field_transform)
        # Also visit sibling properties/items at this level
        # (siblings to allOf/anyOf/oneOf).
        props = schema.get("properties")
        if props is not None and isinstance(message, dict):
            for prop_name, prop_schema in props.items():
                if isinstance(prop_schema, dict) or prop_schema is True:
                    _transform_field(
                        ctx, path, prop_name, message, prop_schema, ref_registry, ref_resolver, field_transform
                    )
        if ("items" in schema or "prefixItems" in schema) and isinstance(message, list):
            message = _transform_items(ctx, schema, ref_registry, ref_resolver, path, message, field_transform)
        return message
    if isinstance(message, list) and (
        "items" in schema or "prefixItems" in schema or get_type(schema) == FieldType.ARRAY
    ):
        return _transform_items(ctx, schema, ref_registry, ref_resolver, path, message, field_transform)
    ref = schema.get("$ref")
    if ref is not None:
        ref_schema = ref_resolver.lookup(ref)
        # As above: the resolver from the lookup carries the referenced resource's base URI.
        return transform(ctx, ref_schema.contents, ref_registry, ref_schema.resolver, path, message, field_transform)

    schema_type = _value_type(schema, message)
    if schema_type == FieldType.RECORD:
        props = schema.get("properties")
        if not isinstance(message, dict):
            log.warning("Incompatible message type for record schema")
            return message
        if props is not None:
            for prop_name, prop_schema in props.items():
                if isinstance(prop_schema, dict) or prop_schema is True:
                    _transform_field(
                        ctx, path, prop_name, message, prop_schema, ref_registry, ref_resolver, field_transform
                    )
        return message
    if schema_type == FieldType.MAP and isinstance(message, dict) and not message:
        return message
    # An untyped schema lands here too, as FieldType.ANY, and an object with no property
    # declared to walk, as FieldType.MAP, whole, so an executor can reject either.
    if schema_type in (
        FieldType.MAP,
        FieldType.ENUM,
        FieldType.STRING,
        FieldType.INT,
        FieldType.DOUBLE,
        FieldType.BOOLEAN,
        FieldType.ANY,
    ):
        if field_ctx is not None:
            rule_tags = ctx.rule.tags
            if not rule_tags or not _disjoint(set(rule_tags), field_ctx.tags):
                return field_transform(ctx, field_ctx, message)
    return message


def _skips_branch(
    resolved: JsonSchema, branches: List[JsonSchema], value: Any, registry: Registry, resolver: Resolver, own: bool
) -> bool:
    # As in Java, a valid branch with nothing to walk is skipped when another valid branch, or the
    # node's own items or properties, is concrete; one that is or reaches an empty schema is not
    if _is_concrete(resolved, resolver) or _is_empty_schema(resolved) or _reaches_nested_empty(resolved, resolver):
        return False
    if own:
        return True
    for branch in branches:
        other = _match_subschema(branch, value, registry, resolver)
        if other is not None and other is not resolved and _is_concrete(other, resolver):
            return True
    return False


def _declares_own_walk(schema: dict, value: Any) -> bool:
    # A single items schema for an array, or declared properties for an object, which the walk
    # visits beside the combinators; for another value they walk nothing
    if isinstance(value, list):
        return isinstance(schema.get("items"), (dict, bool)) and "prefixItems" not in schema
    return isinstance(value, dict) and bool(schema.get("properties"))


def _transform_items(
    ctx: RuleContext,
    schema: dict,
    ref_registry: Registry,
    ref_resolver: Resolver,
    path: str,
    message: list,
    field_transform: FieldTransform,
) -> list:
    if _is_tuple(schema):
        # As in Java, a tuple is not walked: a rule gets a non-empty one whole, as ARRAY
        field_ctx = ctx.current_field()
        if not message or field_ctx is None:
            return message
        field_ctx.field_type = FieldType.ARRAY
        rule_tags = ctx.rule.tags
        if not rule_tags or not _disjoint(set(rule_tags), field_ctx.tags):
            return field_transform(ctx, field_ctx, message)
        return message
    # An element with no items schema is unconstrained, as under items: {}
    items = schema.get("items")
    item_schema = items if items is not None else True
    return [transform(ctx, item_schema, ref_registry, ref_resolver, path, item, field_transform) for item in message]


def _is_tuple(schema: dict) -> bool:
    return isinstance(schema.get("items"), list) or "prefixItems" in schema


def _transform_field(
    ctx: RuleContext,
    path: str,
    prop_name: str,
    message: dict,
    prop_schema: JsonSchema,
    ref_registry: Registry,
    ref_resolver: Resolver,
    field_transform: FieldTransform,
):
    full_name = path + "." + prop_name
    try:
        value = message.get(prop_name)
        field_type = _value_type(prop_schema, value)
        if (
            isinstance(prop_schema, dict)
            and "$ref" in prop_schema
            and _is_empty_schema(_resolve_with_resolver(prop_schema, ref_resolver)[0])
        ):
            # A reference to an empty schema is entered as ANY, as a plain {} is
            field_type = FieldType.ANY
        ctx.enter_field(message, full_name, prop_name, field_type, get_inline_tags(prop_schema))
        if value is not None:
            new_value = transform(ctx, prop_schema, ref_registry, ref_resolver, full_name, value, field_transform)
            if ctx.rule.kind == RuleKind.CONDITION:
                if new_value is False:
                    raise RuleConditionError(ctx.rule)
            else:
                message[prop_name] = new_value
    finally:
        ctx.exit_field()


def validate_message(
    executor: Optional[ValidationRuleExecutor],
    schema: Optional[JsonSchema],
    ref_registry: Registry,
    ref_resolver: Resolver,
    message: JsonMessage,
    fail_fast: bool = False,
) -> List[ValidationRuleError]:
    """
    Walk ``message`` against ``schema``, evaluating every inline ``confluent:rules``
    CHECK constraint encountered and collecting all failures. Read-only — the message
    is not modified.

    Two kinds of rules are evaluated:

    - Object-level (``confluent:rules`` on an object schema) — ``this`` is the object.
    - Property-level (``confluent:rules`` on a property schema) — ``this`` is the
      property value. Honors the skip-on-null contract: a property that is absent or
      null does not have its rules invoked.

    Failures are appended with their location, rooted at ``$`` to match the JVM client
    (e.g. ``$.addr.zip``, ``$.tags[3]``). The walk continues after each failure unless
    ``fail_fast`` is set.
    """
    violations: List[ValidationRuleError] = []
    if executor is None or schema is None or message is None:
        return violations
    _validate_message(executor, schema, ref_registry, ref_resolver, "$", message, fail_fast, violations)
    return violations


def _validate_message(
    executor: ValidationRuleExecutor,
    schema: JsonSchema,
    ref_registry: Registry,
    ref_resolver: Resolver,
    path: str,
    message: JsonMessage,
    fail_fast: bool,
    out: List[ValidationRuleError],
):
    """
    Mirrors :func:`transform`'s dispatch shape: type arrays, then the combined
    keywords (allOf/anyOf/oneOf) with their sibling properties/items, then items,
    then ``$ref``, then object properties.
    """
    if message is None or schema is None or isinstance(schema, bool):
        return

    if isinstance(schema.get("type"), list) and len(schema["type"]) > 0:
        subschema = _validate_subtypes(schema, message, ref_registry, ref_resolver)
        if subschema is not None:
            _validate_message(executor, subschema, ref_registry, ref_resolver, path, message, fail_fast, out)
        return

    all_of = schema.get("allOf")
    any_of = schema.get("anyOf")
    one_of = schema.get("oneOf")
    if all_of is not None or any_of is not None or one_of is not None:
        if all_of is not None:
            for subschema in all_of:
                _validate_message(executor, subschema, ref_registry, ref_resolver, path, message, fail_fast, out)
                if fail_fast and out:
                    return
        elif one_of is not None:
            for subschema in one_of:
                resolved = _validate_subschema(subschema, message, ref_registry, ref_resolver)
                if resolved is not None:
                    _validate_message(executor, resolved, ref_registry, ref_resolver, path, message, fail_fast, out)
                    break
        elif any_of is not None:
            for subschema in any_of:
                resolved = _validate_subschema(subschema, message, ref_registry, ref_resolver)
                if resolved is not None:
                    _validate_message(executor, resolved, ref_registry, ref_resolver, path, message, fail_fast, out)
                    if fail_fast and out:
                        return
        if fail_fast and out:
            return
        # Also visit sibling properties/items at this level
        # (siblings to allOf/anyOf/oneOf).
        _validate_object(executor, schema, ref_registry, ref_resolver, path, message, fail_fast, out)
        if fail_fast and out:
            return
        items = schema.get("items")
        if items is not None and isinstance(message, list):
            for i, item in enumerate(message):
                _validate_message(executor, items, ref_registry, ref_resolver, f"{path}[{i}]", item, fail_fast, out)
                if fail_fast and out:
                    return
        return

    items = schema.get("items")
    if items is not None and isinstance(message, list):
        for i, item in enumerate(message):
            _validate_message(executor, items, ref_registry, ref_resolver, f"{path}[{i}]", item, fail_fast, out)
            if fail_fast and out:
                return
        return

    ref = schema.get("$ref")
    if ref is not None:
        ref_schema = ref_resolver.lookup(ref)
        # Recurse with the resolver the lookup returned, not the original one: it is scoped
        # to the referenced resource, so a relative $ref inside it resolves against the
        # right base URI.
        _validate_message(
            executor, ref_schema.contents, ref_registry, ref_schema.resolver, path, message, fail_fast, out
        )
        return

    _validate_object(executor, schema, ref_registry, ref_resolver, path, message, fail_fast, out)


def _validate_object(
    executor: ValidationRuleExecutor,
    schema: JsonSchema,
    ref_registry: Registry,
    ref_resolver: Resolver,
    path: str,
    message: JsonMessage,
    fail_fast: bool,
    out: List[ValidationRuleError],
):
    """
    Evaluate object-level rules, then each declared property's rules, then recurse
    into the property values. Undeclared properties (``additionalProperties`` /
    ``patternProperties``) are not walked, matching the JVM client.
    """
    if isinstance(schema, bool) or not isinstance(message, dict):
        return
    # Object-level rules: this = the object value.
    for rule in _read_validation_rules(schema):
        evaluate_validation_rule(executor, rule, schema, message, path, out)
        if fail_fast and out:
            return
    props = schema.get("properties")
    if props is None:
        return
    for prop_name, prop_schema in props.items():
        if not isinstance(prop_schema, dict):
            continue
        full_name = f"{path}.{prop_name}"
        value = message.get(prop_name)
        # Skip-on-null: an absent or null property does not invoke the executor.
        if value is not None:
            for rule in _read_validation_rules(prop_schema):
                evaluate_validation_rule(executor, rule, prop_schema, value, full_name, out)
                if fail_fast and out:
                    return
        _validate_message(executor, prop_schema, ref_registry, ref_resolver, full_name, value, fail_fast, out)
        if fail_fast and out:
            return


def _read_validation_rules(schema: JsonSchema) -> List[ValidationRule]:
    """
    Read the ``confluent:rules`` keyword off a schema. Unknown keywords are preserved
    verbatim in the parsed schema dict, so this is a plain lookup.
    """
    if not isinstance(schema, dict):
        return []
    return parse_validation_rules(schema.get(VALIDATION_RULES_PROP))


def _validate_subtypes(
    schema: dict, message: JsonMessage, registry: Registry, resolver: Optional[Resolver] = None
) -> Optional[JsonSchema]:
    """
    Validate the message against the subtypes.

    Each candidate type is tried on a shallow copy of the schema, so the parsed
    schema - which is cached and shared across concurrent serializations - is never
    mutated, not even temporarily.

    Args:
        schema: The schema to validate the message against.
        message: The message to validate.
        registry: The registry to use for the validation.
        resolver: The resolver anchored to the full document, used so that a $ref inside
            the candidate (e.g. in "items") resolves against the whole schema rather than
            just this fragment.
    Returns:
        A copy of the schema narrowed to the matching type, otherwise None.
    """
    schema_type = schema.get("type")
    if not isinstance(schema_type, list) or len(schema_type) == 0:
        return None
    for typ in schema_type:
        subschema = {**schema, "type": typ}
        try:
            kwargs = {"_resolver": resolver} if resolver is not None else {}
            validate(instance=message, schema=subschema, registry=registry, **kwargs)
            return subschema
        except (ValidationError, Unresolvable):
            pass
    return None


def _validate_subschemas(
    subschemas: List[JsonSchema],
    message: JsonMessage,
    registry: Registry,
    resolver: Resolver,
) -> Optional[JsonSchema]:
    """
    Validate the message against the subschemas.
    Args:
        subschemas: The list of subschemas to validate the message against.
        message: The message to validate.
        registry: The registry to use for the validation.
        resolver: The resolver to use for the validation.
    Returns:
        The validated schema if the message is valid against the subschemas, otherwise None.
    """
    for subschema in subschemas:
        resolved = _validate_subschema(subschema, message, registry, resolver)
        if resolved is not None:
            return resolved
    return None


def _validate_subschema(
    subschema: JsonSchema,
    message: JsonMessage,
    registry: Registry,
    resolver: Resolver,
) -> Optional[JsonSchema]:
    """
    Validate the message against a single subschema.
    Returns the resolved subschema (with $ref followed) if valid, otherwise None.
    """
    if not isinstance(subschema, dict):
        return None
    try:
        ref = subschema.get("$ref")
        if ref is not None:
            resolved = resolver.lookup(ref)
            subschema = resolved.contents
            # Pass _resolver (not resolver) to use the new referencing library's
            # Resolver with correct context for nested $ref resolution
            validate(instance=message, schema=subschema, registry=registry, _resolver=resolved.resolver)
        else:
            validate(instance=message, schema=subschema, registry=registry)
        return subschema
    except ValidationError:
        return None


def get_type(schema: JsonSchema) -> FieldType:
    if _is_untyped_schema(schema):
        return FieldType.ANY
    if isinstance(schema, bool):
        return FieldType.COMBINED

    schema_type = schema.get("type")
    if schema.get("const") is not None or schema.get("enum") is not None:
        return FieldType.ENUM
    if schema_type == "object":
        props = schema.get("properties")
        if not props:
            return FieldType.MAP
        return FieldType.RECORD
    if schema_type == "array":
        return FieldType.ARRAY
    if schema_type == "string":
        return FieldType.STRING
    if schema_type == "integer":
        return FieldType.INT
    if schema_type == "number":
        return FieldType.DOUBLE
    if schema_type == "boolean":
        return FieldType.BOOLEAN
    if schema_type == "null":
        return FieldType.NULL

    props = schema.get("properties")
    if props is not None:
        # An empty properties declares nothing to walk, as with a typed object
        return FieldType.RECORD if props else FieldType.MAP

    return FieldType.NULL


# Keywords the transform walk follows or picks a type from. A schema with none of them is untyped
# (FieldType.ANY), whatever value constraints (minLength, minItems, ...) it carries.
_TYPING_KEYWORDS = frozenset(
    "type enum const properties items prefixItems allOf anyOf oneOf $ref not if then else".split()
)

_COMBINED_KEYWORDS = frozenset({"allOf", "anyOf", "oneOf"})

# Keywords the transform walk passes over rather than transforming a value against.
_PASSED_OVER_KEYWORDS = frozenset({"not", "if", "then", "else"})


# An untyped schema with one of these is a string schema for a string value, as in Java
_STRING_KEYWORDS = frozenset({"minLength", "maxLength", "pattern", "format"})


def _value_type(schema: JsonSchema, value: Any) -> FieldType:
    schema_type = get_type(schema)
    typeless = isinstance(schema, dict) and "type" not in schema
    if schema_type == FieldType.RECORD and value is not None and not isinstance(value, dict) and typeless:
        # Typeless, its properties say nothing about a value that is not an object
        schema_type = FieldType.ANY
    if schema_type == FieldType.ANY and isinstance(value, str) and isinstance(schema, dict):
        if schema.keys() & _STRING_KEYWORDS:
            return FieldType.STRING
    return schema_type


# Keywords that constrain a value; a schema with none of them is empty and accepts anything
_VALIDATION_KEYWORDS = frozenset("""
    type enum const properties patternProperties additionalProperties required propertyNames
    minProperties maxProperties dependencies dependentRequired dependentSchemas unevaluatedProperties
    items prefixItems additionalItems contains minContains maxContains minItems maxItems uniqueItems
    unevaluatedItems minLength maxLength pattern format minimum maximum exclusiveMinimum
    exclusiveMaximum multipleOf allOf anyOf oneOf not if then else $ref $dynamicRef $recursiveRef
    """.split())


def _is_empty_schema(schema: Any) -> bool:
    return schema is True or (isinstance(schema, dict) and not (schema.keys() & _VALIDATION_KEYWORDS))


def _is_untyped_schema(schema: Any) -> bool:
    return schema is True or (isinstance(schema, dict) and not (schema.keys() & _TYPING_KEYWORDS))


def _is_concrete(schema: Any, ref_resolver: Resolver, seen: Optional[Set[int]] = None) -> bool:
    """Whether the transform walk transforms a value against this schema, rather than passing
    over it as it does a not, conditional, false, untyped or unresolved reference schema, or
    having nothing in it to walk, as a tuple or an array schema with no items, or an object
    schema with no properties. A schema that is only combined is concrete if one of its parts is."""
    if not isinstance(schema, dict) or "$ref" in schema:
        return False
    walked = schema.keys() & (_TYPING_KEYWORDS - _PASSED_OVER_KEYWORDS)
    if not walked:
        return False
    if walked <= _COMBINED_KEYWORDS:
        # The guard stops a schema that refers back to itself
        seen = set() if seen is None else seen
        if id(schema) in seen:
            return False
        seen.add(id(schema))
        for key in walked:
            for subschema in schema[key]:
                part, part_resolver = _resolve_with_resolver(subschema, ref_resolver)
                if _is_concrete(part, part_resolver, seen):
                    return True
        return False
    schema_type = get_type(schema)
    if schema_type == FieldType.ARRAY:
        # A tuple, or an array with no items schema, declares nothing to walk
        return "items" in schema and not _is_tuple(schema)
    return schema_type != FieldType.MAP


def _reaches_nested_empty(schema: Any, ref_resolver: Resolver, seen: Optional[Set[int]] = None) -> bool:
    """Whether an explicit empty schema can be reached from this one through nested allOf, anyOf,
    oneOf and $ref; such a part is never skipped, so the empty schema is still reached."""
    if not isinstance(schema, dict):
        return False
    seen = set() if seen is None else seen
    if id(schema) in seen:
        return False
    seen.add(id(schema))
    for key in _COMBINED_KEYWORDS & schema.keys():
        for subschema in schema[key]:
            part, part_resolver = _resolve_with_resolver(subschema, ref_resolver)
            if _is_empty_schema(part) or _reaches_nested_empty(part, part_resolver, seen):
                return True
    return False


def _resolve_with_resolver(schema: Any, ref_resolver: Resolver) -> Tuple[Any, Resolver]:
    seen = set()
    while isinstance(schema, dict) and "$ref" in schema and id(schema) not in seen:
        seen.add(id(schema))
        try:
            resolved = ref_resolver.lookup(schema["$ref"])
        except Unresolvable:
            break
        schema, ref_resolver = resolved.contents, resolved.resolver
    return schema, ref_resolver


def _match_subschema(
    subschema: JsonSchema, message: JsonMessage, registry: Registry, resolver: Resolver
) -> Optional[JsonSchema]:
    # A true subschema matches any value, as an empty one does
    if subschema is True:
        return subschema
    return _validate_subschema(subschema, message, registry, resolver)


def _disjoint(tags1: Set[str], tags2: Set[str]) -> bool:
    for tag in tags1:
        if tag in tags2:
            return False
    return True


def get_inline_tags(schema: JsonSchema) -> Set[str]:
    if not isinstance(schema, dict):
        return set()
    tags = schema.get("confluent:tags")
    if tags is None:
        return set()
    else:
        return set(tags)
