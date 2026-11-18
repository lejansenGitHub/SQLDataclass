"""Turning fetched rows into model instances.

Rows are hydrated like an ORM does: values from the database are trusted and set
without validation. Fields whose stored form differs from their annotation (an
enum in a string column, a model in JSON, ``Annotated`` validators) are converted
column-wise, one pydantic call per column per chunk of rows. Classes whose
validator methods or post-init hooks must run are validated row by row instead.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from functools import cache, partial
from types import UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin

from annotated_types import BaseMetadata
from pydantic import BaseModel, TypeAdapter
from pydantic.fields import FieldInfo
from sqlalchemy.engine import Result

CHUNK_SIZE = 1000
"""Rows fetched and converted per step; bounds the extra memory of column-wise conversion."""

_LIBRARY_VALIDATORS = frozenset({"__validator_migration", "_SQLModel__validator_migration"})
"""Validators the library adds itself; they only act inside ``Model.load(data)``."""

ChunkBuilder = Callable[[Sequence[Sequence[Any]]], list[Any]]


def _is_safe_type(annotation: Any) -> bool:
    """Whether a value of this annotation arrives from its auto-mapped column already in final form.

    Only the natively mapped scalar types qualify, optionally inside ``Optional``,
    ``NewType``, ``Literal``, ``list`` or ``dict``. Everything else is treated as
    needing conversion, so an unforeseen type costs speed instead of correctness.
    """
    from sqldataclass.model import _TYPE_MAP  # model imports this module

    if annotation in _TYPE_MAP or annotation in (type(None), Any, object):
        return True
    if hasattr(annotation, "__supertype__"):
        return _is_safe_type(annotation.__supertype__)
    origin = get_origin(annotation)
    if origin is Literal:
        return True
    if origin in (Union, UnionType, list, dict):
        return all(_is_safe_type(argument) for argument in get_args(annotation))
    return False


def _column_returns_annotation(sa_type: Any, annotation: Any) -> bool:
    """Whether an explicit ``sa_type`` returns values that already match the annotation.

    The column's ``python_type`` must be the annotation's type (``Optional`` aside),
    and any type arguments, such as the values of ``dict[str, Address]``, must be safe.
    """
    column_type = sa_type() if isinstance(sa_type, type) else sa_type
    try:
        python_type = column_type.python_type
    except NotImplementedError:
        return False
    is_union = get_origin(annotation) in (Union, UnionType)
    members = [member for member in get_args(annotation) if member is not type(None)] if is_union else [annotation]
    if len(members) != 1:
        return False
    member = members[0]
    return (get_origin(member) or member) is python_type and all(
        _is_safe_type(argument) for argument in get_args(member)
    )


def _is_noop_metadata(item: Any) -> bool:
    """Metadata that only describes or constrains a value, never changes it."""
    from sqldataclass.model import RelationshipInfo, SAColumnInfo  # model imports this module

    return isinstance(item, SAColumnInfo | RelationshipInfo | BaseMetadata)


def needs_conversion(field_info: FieldInfo) -> bool:
    """Whether a loaded value must be validated against the field's annotation to reach its final form.

    ``Field(convert_on_load=...)`` decides explicitly. Otherwise metadata that may
    transform the value means conversion; an explicit ``sa_type`` is judged by what
    it returns, an auto-mapped column by whether the annotation is in the safe set.
    """
    from sqldataclass.model import _get_rel_info, _get_sa_info  # model imports this module

    if _get_rel_info(field_info) is not None:
        return False
    sa_info = _get_sa_info(field_info)
    if sa_info is not None and sa_info.convert_on_load is not None:
        return sa_info.convert_on_load
    if not all(_is_noop_metadata(item) for item in field_info.metadata):
        return True
    if sa_info is not None and sa_info.sa_type is not None:
        return not _column_returns_annotation(sa_info.sa_type, field_info.annotation)
    return not _is_safe_type(field_info.annotation)


def _column_converter(field_info: FieldInfo) -> TypeAdapter[list[Any]]:
    """A validator for a whole column of one field, including its ``Annotated`` metadata."""
    annotation: Any = field_info.annotation
    if field_info.metadata:
        annotation = Annotated[(annotation, *field_info.metadata)]
    return TypeAdapter(list[annotation])


def _fields(cls: type) -> dict[str, FieldInfo]:
    fields: dict[str, FieldInfo] = getattr(cls, "__pydantic_fields__", None) or cls.model_fields  # type: ignore[attr-defined]  # BaseModel API
    return fields


def _has_load_hooks(cls: type) -> bool:
    """Whether the class defines behaviour that only full validation runs.

    Validator methods, post-init hooks (which pydantic also uses for private
    attributes) and data-dependent default factories cannot be reproduced per column.
    """
    decorators = cls.__pydantic_decorators__  # type: ignore[attr-defined]  # pydantic API
    validator_names = {*decorators.field_validators, *decorators.model_validators} - _LIBRARY_VALIDATORS
    takes_data = any(field_info.default_factory_takes_validated_data for field_info in _fields(cls).values())
    has_post_init = getattr(cls, "__pydantic_post_init__", None) is not None or hasattr(cls, "__post_init__")
    return bool(validator_names) or takes_data or has_post_init


def validates_on_load(cls: type) -> bool:
    """``validate_on_load`` if the class set it, else whether it has hooks only validation runs."""
    explicit: bool | None = getattr(cls, "__validate_on_load__", None)
    return _has_load_hooks(cls) if explicit is None else explicit


def _hydrating_builder(cls: type, keys: tuple[str, ...]) -> ChunkBuilder:
    """Generate a function that hydrates a chunk of rows with these ``keys`` into ``cls`` instances.

    Each field becomes one straight-line assignment, as stdlib ``dataclasses``
    generates ``__init__``; this avoids a per-field Python loop for every row. The
    generated source contains only field names (via ``repr``) and positions.
    """
    positions = {key: position for position, key in enumerate(keys)}
    namespace: dict[str, Any] = {"new": object.__new__, "setter": object.__setattr__, "cls": cls}
    column_converters: list[tuple[int, TypeAdapter[list[Any]]]] = []
    expressions: dict[str, str] = {}
    for index, (field_name, field_info) in enumerate(_fields(cls).items()):
        if field_name in positions:
            if needs_conversion(field_info):
                column_converters.append((positions[field_name], _column_converter(field_info)))
                expressions[field_name] = f"converted[{len(column_converters) - 1}][position]"
            else:
                expressions[field_name] = f"row[{positions[field_name]}]"
        elif field_info.is_required():
            msg = f"{cls.__name__}: the loaded row has no value for required field {field_name!r}"
            raise TypeError(msg)
        else:
            namespace[f"default_{index}"] = partial(field_info.get_default, call_default_factory=True)
            expressions[field_name] = f"default_{index}()"

    loop = "for position, row in enumerate(rows):" if column_converters else "for row in rows:"
    lines = ["def build(rows, converted):", "    instances = []", "    append = instances.append", f"    {loop}"]
    lines.append("        instance = new(cls)")
    if issubclass(cls, BaseModel):
        values = ", ".join(f"{field_name!r}: {expression}" for field_name, expression in expressions.items())
        lines.append(f"        setter(instance, '__dict__', {{{values}}})")
        lines.append("        setter(instance, '__pydantic_fields_set__', set())")
        lines.append("        setter(instance, '__pydantic_extra__', None)")
        lines.append("        setter(instance, '__pydantic_private__', None)")
    else:
        lines.extend(f"        setter(instance, {name!r}, {expression})" for name, expression in expressions.items())
    lines.extend(["        append(instance)", "    return instances"])
    exec(compile("\n".join(lines), f"<sqldataclass hydrate {cls.__qualname__}>", "exec"), namespace)
    build: Callable[[Sequence[Sequence[Any]], Sequence[list[Any]]], list[Any]] = namespace["build"]

    if not column_converters:
        return lambda rows: build(rows, ())

    def build_chunk(rows: Sequence[Sequence[Any]]) -> list[Any]:
        converted = [
            converter.validate_python([row[position] for row in rows]) for position, converter in column_converters
        ]
        return build(rows, converted)

    return build_chunk


@cache
def chunk_builder(cls: type, keys: tuple[str, ...]) -> ChunkBuilder:
    """The function that turns a chunk of rows with these ``keys`` into ``cls`` instances.

    Pydantic models are hydrated, or validated row by row when ``validates_on_load``;
    other classes (e.g. stdlib dataclasses) are called with each row as keywords.
    """
    validator = getattr(cls, "__pydantic_validator__", None)
    if validator is None:
        return lambda rows: [cls(**dict(zip(keys, row, strict=True))) for row in rows]
    if validates_on_load(cls):
        validate = validator.validate_python
        return lambda rows: [validate(dict(zip(keys, row, strict=True))) for row in rows]
    return _hydrating_builder(cls, keys)


def build_all(cls: type, result: Result[Any]) -> list[Any]:
    """Build one instance per row of ``result``, chunk by chunk."""
    build = chunk_builder(cls, tuple(result.keys()))
    instances: list[Any] = []
    for rows in result.partitions(CHUNK_SIZE):
        instances.extend(build(rows))
    return instances


def build_one(cls: type, data: dict[str, Any]) -> Any:
    """Build one instance from one row dict, through the same builder as whole results."""
    return chunk_builder(cls, tuple(data))([tuple(data.values())])[0]
