"""SQLDataclass — single-class definition combining pydantic dataclass + SQLAlchemy table.

Usage::

    from sqldataclass import SQLDataclass, Field

    class Hero(SQLDataclass, table=True):
        id: int | None = Field(default=None, primary_key=True)
        name: str
        secret_name: str
        age: int | None = None

Relationships::

    class Team(SQLDataclass, table=True):
        id: int | None = Field(default=None, primary_key=True)
        name: str

    class Hero(SQLDataclass, table=True):
        id: int | None = Field(default=None, primary_key=True)
        name: str
        team_id: int = Field(foreign_key="team.id")
        team: Team | None = Relationship()

Discriminated unions::

    class Participant(SQLDataclass, table=True):
        id: int | None = Field(default=None, primary_key=True)
        name: str
        behavior: str
        data: NormalData | BatteryData = Relationship(discriminator="behavior")
"""

from __future__ import annotations

import builtins
import re
import sys
import types
from collections.abc import Iterable, Iterator, Mapping
from collections.abc import Set as AbstractSet
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from dataclasses import fields as dc_fields
from datetime import date, datetime, time
from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from itertools import groupby
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    ForwardRef,
    Literal,
    Self,
    Sequence,
    TypeVar,
    Union,
    dataclass_transform,
    get_args,
    get_origin,
    get_type_hints,
)
from uuid import UUID

from pydantic import ConfigDict, TypeAdapter
from pydantic import Field as PydanticField
from pydantic.dataclasses import dataclass as pydantic_dataclass
from pydantic.fields import FieldInfo
from pydantic_core import PydanticUndefined
from sqlalchemy import (
    ARRAY,
    JSON,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    String,
    Table,
    Time,
    and_,
)
from sqlalchemy import Uuid as SAUuid
from sqlalchemy import (
    delete as sa_delete,
)
from sqlalchemy import select as sa_select
from sqlalchemy import (
    update as sa_update,
)
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.types import TypeEngine

# ---------------------------------------------------------------------------
# Pydantic dataclass configs
# ---------------------------------------------------------------------------
from sqldataclass.cy_function_helper import CyFunctionDetector
from sqldataclass.query import _fast_construct
from sqldataclass.query import execute_load as _execute_load
from sqldataclass.query import fetch_one as _fetch_one
from sqldataclass.query import load_all as _load_all
from sqldataclass.query import row_builder as _row_builder
from sqldataclass.versioning import (
    __DO_MIGRATION__,
    do_migration,
    version_field_name_for,
)
from sqldataclass.write import flatten_for_table as _flatten_for_table
from sqldataclass.write import insert_if_absent_returning as _insert_if_absent_returning
from sqldataclass.write import insert_many as _insert_many
from sqldataclass.write import insert_many_returning as _insert_many_returning
from sqldataclass.write import upsert_row_returning as _upsert_row_returning

_T = TypeVar("_T")


class JoinType(StrEnum):
    """Join semantics for ``Relationship``-driven hydration.

    ``OUTER`` (the default) emits ``LEFT OUTER JOIN`` — rows are returned even
    when the FK is null or the target row is missing. Optional relationships
    (``Foo | None = Relationship()``) should keep this default.

    ``INNER`` emits ``INNER JOIN`` — the parent row is excluded when the FK has
    no match in the target table. Use for many-to-one with a NOT NULL FK column
    plus an enforced FK constraint, when callers want a row's presence to imply
    the variant's presence.
    """

    OUTER = "outer"
    INNER = "inner"


_DATACLASS_CONFIG = ConfigDict(
    allow_inf_nan=False,
    arbitrary_types_allowed=True,
    extra="forbid",
    ignored_types=(CyFunctionDetector,),
)

_STI_CONFIG = ConfigDict(
    allow_inf_nan=False,
    arbitrary_types_allowed=True,
    extra="ignore",
    ignored_types=(CyFunctionDetector,),
)
"""Config of single-table bases and children: the shared table has columns of every subtype, a row all of them."""

_MAX_RELATIONSHIP_DEPTH = 5

# ---------------------------------------------------------------------------
# Type mapping: Python type → SQLAlchemy column type
# ---------------------------------------------------------------------------

_TYPE_MAP: dict[type, type[TypeEngine[Any]]] = {
    int: Integer,
    float: Float,
    str: String,
    bool: Boolean,
    bytes: LargeBinary,
    dict: JSON,
    datetime: DateTime,
    date: Date,
    time: Time,
    Decimal: Numeric,
    UUID: SAUuid,
}


def _is_union(tp: Any) -> bool:
    """Check if *tp* is ``X | Y``, ``Union[X, Y]`` or ``Optional[X]`` (one origin from Python 3.14 on, two before)."""
    origin = get_origin(tp)
    return origin is types.UnionType or origin is Union


def _unwrap_optional(tp: Any) -> tuple[Any, bool]:
    """If *tp* is ``T | None`` or ``Optional[T]``, return ``(T, True)``. Otherwise ``(tp, False)``."""
    if _is_union(tp):
        args = get_args(tp)
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1 and len(args) == 2:  # noqa: PLR2004  # T | None always has exactly 2 union members
            return non_none[0], True
    return tp, False


def _unwrap_union_variants(tp: Any) -> list[Any]:
    """Return all non-None variants from a union type, or [tp] if not a union."""
    if _is_union(tp):
        return [a for a in get_args(tp) if a is not type(None)]
    return [tp]


def _python_type_to_sa(tp: Any) -> type[TypeEngine[Any]] | TypeEngine[Any]:
    """Map a Python type to a SQLAlchemy column type.

    Returns a type class for scalar types (e.g. ``Integer``) or an instance
    for parameterised types like ``ARRAY(Float)``.
    """
    inner, _ = _unwrap_optional(tp)

    # Literal["foo", "bar"] → String
    if get_origin(inner) is Literal:
        return String

    # Annotated[X, ...] → unwrap to X
    if get_origin(inner) is Annotated:
        inner = get_args(inner)[0]

    # NewType("Kilometers", float) → unwrap to float
    while hasattr(inner, "__supertype__"):
        inner = inner.__supertype__

    # list[T] → ARRAY(sa_type_for_T)
    if get_origin(inner) is list:
        args = get_args(inner)
        if args:
            element_sa_type = _TYPE_MAP.get(args[0])
            if element_sa_type is not None:
                return ARRAY(element_sa_type)
        raise TypeError(
            f"Cannot map Python type {tp!r} to a SQLAlchemy ARRAY type. "
            f"Use Field(sa_type=ARRAY(...)) to specify the element type explicitly."
        )

    # dict[K, V] → JSON (bare dict is handled by _TYPE_MAP below)
    if get_origin(inner) is dict:
        return JSON

    sa_type = _TYPE_MAP.get(inner)
    if sa_type is None:
        raise TypeError(
            f"Cannot map Python type {tp!r} to a SQLAlchemy column type. Use Field(sa_type=...) to specify explicitly."
        )
    return sa_type


def _is_model_type(tp: Any) -> bool:
    """Check if a type is a SQLDataclass model (has __table__)."""
    return isinstance(tp, type) and hasattr(tp, "__sqldataclass_is_table__")


# ---------------------------------------------------------------------------
# SA column metadata (attached to pydantic FieldInfo)
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class SAColumnInfo:
    """SQLAlchemy column configuration attached to a Field's metadata."""

    primary_key: bool = False
    nullable: bool | None = None
    index: bool = False
    column: bool = True
    unique: bool = False
    foreign_key: str | Column[Any] | None = None
    ondelete: str | None = None
    sa_type: Any = None
    server_default: Any = None
    sa_column_kwargs: dict[str, Any] | None = None
    server_managed: bool = False  # True ⇒ never write from Python; read back via RETURNING

    def __post_init__(self) -> None:
        """Reject an ``ondelete`` action without the foreign key it belongs to."""
        if self.ondelete is not None and self.foreign_key is None:
            msg = "Field(ondelete=...) needs foreign_key=..., it is the ON DELETE action of that constraint"
            raise ValueError(msg)


def _get_sa_info(field_info: FieldInfo) -> SAColumnInfo | None:
    """Extract our ``SAColumnInfo`` from a pydantic ``FieldInfo.metadata`` list."""
    for item in field_info.metadata:
        if isinstance(item, SAColumnInfo):
            return item
    return None


# ---------------------------------------------------------------------------
# Relationship metadata (attached to pydantic FieldInfo)
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class RelationshipInfo:
    """Marks a field as a relationship (not a database column).

    For many-to-one: the FK is inferred from existing Field(foreign_key=...) columns.
    For one-to-many: type hint is ``list[ChildModel]``.
    For many-to-many: type hint is ``list[TargetModel]`` with ``link_model`` set.
    For discriminated unions: set ``discriminator`` to the column that selects the variant.

    ``foreign_key`` (str) — the name of an existing local FK column on this model.
    Use when the FK column doesn't follow the default ``{relationship_name}_id``
    convention (e.g. a domain-named ``account_id`` linking to an ``Account``
    relationship). Setting this suppresses the auto-injection of
    ``{relationship_name}_id``; the named local column is used as the join source.
    Note: this is the *local* column name on the parent model, not the
    ``target_table.target_col`` string used by ``Field(foreign_key=...)``.
    On a collection it names the column on the child (one-to-many) or link model
    (many-to-many) that references this model; it is required when several
    columns there reference this model.

    ``polymorphic_fks`` (dict) — for N:1 polymorphic reference across several
    independent catalog tables. Maps each discriminator value to a
    ``(local_fk_column, target_class)`` tuple. Each target gets its own
    LEFT JOIN via the matching local FK; the row's discriminator selects
    which variant is hydrated. Requires ``discriminator`` to also be set.
    """

    discriminator: str | None = None
    back_populates: str | None = None
    link_model: Any = None
    order_by: str | None = None
    foreign_key: str | None = None
    polymorphic_fks: dict[Any, tuple[str, Any]] | None = None
    join_type: JoinType = JoinType.OUTER


def _get_rel_info(field_info: FieldInfo) -> RelationshipInfo | None:
    """Extract ``RelationshipInfo`` from a pydantic ``FieldInfo.metadata`` list."""
    for item in field_info.metadata:
        if isinstance(item, RelationshipInfo):
            return item
    return None


def _is_relationship(default_val: Any) -> bool:
    """Check if a field default is a Relationship-bearing FieldInfo."""
    if isinstance(default_val, FieldInfo):
        return _get_rel_info(default_val) is not None
    return False


# ---------------------------------------------------------------------------
# Field() — user-facing function
# ---------------------------------------------------------------------------

_UNSET: Any = object()


def Field(  # noqa: PLR0913  # many parameters required for SA column mapping
    default: Any = _UNSET,
    *,
    default_factory: Any | None = None,
    # SA column params
    primary_key: bool = False,
    nullable: bool | None = None,
    index: bool = False,
    unique: bool = False,
    foreign_key: str | Column[Any] | None = None,
    ondelete: str | None = None,
    sa_type: Any = None,
    server_default: Any = None,
    sa_column_kwargs: dict[str, Any] | None = None,
    column: bool = True,
    server_managed: bool = False,  # exclude from all writes; populate via RETURNING
    # Pydantic params (passed through)
    alias: str | None = None,
    title: str | None = None,
    description: str | None = None,
    gt: float | None = None,
    ge: float | None = None,
    lt: float | None = None,
    le: float | None = None,
    min_length: int | None = None,
    max_length: int | None = None,
    pattern: str | None = None,
    **extra_pydantic_kwargs: Any,
) -> Any:
    """Define a field with both pydantic validation and SQLAlchemy column config.

    Accepts all pydantic ``Field()`` parameters plus SA column parameters
    (``primary_key``, ``index``, ``unique``, ``foreign_key``, ``sa_type``).
    ``foreign_key`` takes a ``"table.column"`` string or a column object such
    as ``Team.c.id``, which also carries the target's schema. ``ondelete``
    (e.g. ``"CASCADE"``, ``"SET NULL"``) becomes the constraint's ``ON DELETE``
    action, enforced by the database.
    """
    sa_info = SAColumnInfo(
        primary_key=primary_key,
        nullable=nullable,
        index=index,
        unique=unique,
        foreign_key=foreign_key,
        ondelete=ondelete,
        sa_type=sa_type,
        server_default=server_default,
        sa_column_kwargs=sa_column_kwargs,
        column=column,
        server_managed=server_managed,
    )

    pydantic_kwargs: dict[str, Any] = {
        **extra_pydantic_kwargs,
    }
    if default is not _UNSET:
        pydantic_kwargs["default"] = default
    if default_factory is not None:
        pydantic_kwargs["default_factory"] = default_factory
    if alias is not None:
        pydantic_kwargs["alias"] = alias
    if title is not None:
        pydantic_kwargs["title"] = title
    if description is not None:
        pydantic_kwargs["description"] = description
    if gt is not None:
        pydantic_kwargs["gt"] = gt
    if ge is not None:
        pydantic_kwargs["ge"] = ge
    if lt is not None:
        pydantic_kwargs["lt"] = lt
    if le is not None:
        pydantic_kwargs["le"] = le
    if min_length is not None:
        pydantic_kwargs["min_length"] = min_length
    if max_length is not None:
        pydantic_kwargs["max_length"] = max_length
    if pattern is not None:
        pydantic_kwargs["pattern"] = pattern

    field_info: Any = PydanticField(**pydantic_kwargs)
    field_info.metadata.append(sa_info)
    return field_info


def Relationship(  # noqa: PLR0913  # documented kwargs surface
    default: Any = _UNSET,
    *,
    back_populates: str | None = None,
    link_model: Any = None,
    discriminator: str | None = None,
    order_by: str | None = None,
    foreign_key: str | None = None,
    polymorphic_fks: dict[Any, tuple[str, Any]] | None = None,
    join_type: JoinType = JoinType.OUTER,
) -> Any:
    """Mark a field as a relationship — not stored as a database column.

    Many-to-one (auto-detected from FK)::

        team: Team | None = Relationship()

    One-to-many (detected from ``list[X]`` type hint)::

        heroes: list[Hero] = Relationship(back_populates="team")

    Many-to-many (via link table)::

        teams: list[Team] = Relationship(link_model=HeroTeamLink)

    Discriminated union::

        data: NormalData | BatteryData = Relationship(discriminator="behavior")

    Ordered collection::

        heroes: list[Hero] = Relationship(back_populates="team", order_by="name")

    Many-to-one bound to a domain-named FK column on this model::

        account_id: int = Field(foreign_key="accounts.id")
        account: Account | None = Relationship(foreign_key="account_id")

    The ``foreign_key`` here names the *local* column on this model (the
    column that already declares ``Field(foreign_key=...)`` pointing at the
    target). It suppresses the default auto-injection of ``{name}_id``.

    Collection bound to one of several FK columns on the child or link model::

        home_matches: list[Match] = Relationship(foreign_key="home_club_id")
        friends: list[Person] = Relationship(link_model=Friendship, foreign_key="person_id")

    On a collection, ``foreign_key`` names the column on the child or link model
    that references this model; a link model's other FK leads to the target.

    Polymorphic reference (N:1 across catalog tables)::

        class Line(SQLDataclass, table=True):
            line_id: int = Field(primary_key=True)
            line_category: LineCategory                      # discriminator on parent
            line_type_id: int | None = Field(
                default=None, foreign_key="line_types.id",
            )
            line_asym_type_id: int | None = Field(
                default=None, foreign_key="line_asym_types.id",
            )
            line_type: LineType | LineAsymType = Relationship(
                discriminator="line_category",
                polymorphic_fks={
                    LineCategory.SYMMETRIC:  ("line_type_id",      LineType),
                    LineCategory.ASYMMETRIC: ("line_asym_type_id", LineAsymType),
                },
            )

    Each target is reached via its own LEFT JOIN through the named local FK
    column; the row's discriminator selects which variant is hydrated.
    """
    if not isinstance(join_type, JoinType):
        msg = f"Relationship join_type must be a JoinType, got {type(join_type).__name__}"
        raise TypeError(msg)
    rel_info = RelationshipInfo(
        discriminator=discriminator,
        back_populates=back_populates,
        link_model=link_model,
        order_by=order_by,
        foreign_key=foreign_key,
        polymorphic_fks=polymorphic_fks,
        join_type=join_type,
    )

    pydantic_kwargs: dict[str, Any] = {}
    if default is not _UNSET:
        pydantic_kwargs["default"] = default
    elif discriminator is not None and polymorphic_fks is None:
        pass  # shared-PK discriminated unions are always materialized; field is required
    else:
        # Default: None for scalar, list factory for collections.
        # The actual default_factory for list[] types is set here;
        # pydantic can't distinguish scalar vs list from FieldInfo alone,
        # so callers should use default_factory=list for list fields.
        # For simplicity, default to None — _hydrate_row initializes [] for collections,
        # and _populate_collections fills them in. Manual construction needs explicit [].
        pydantic_kwargs["default"] = None

    field_info: Any = PydanticField(**pydantic_kwargs)
    field_info.metadata.append(rel_info)
    return field_info


# ---------------------------------------------------------------------------
# Table builder
# ---------------------------------------------------------------------------


def _default_tablename(class_name: str) -> str:
    """Convert CamelCase class name to snake_case table name."""
    s1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", class_name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def _build_sa_column(
    field_name: str,
    type_hint: Any,
    sa_info: SAColumnInfo | None,
) -> Column[Any]:
    """Build one SQLAlchemy ``Column`` from a field's type hint and SA metadata."""
    inner_type, is_optional = _unwrap_optional(type_hint)

    if sa_info is None:
        sa_info = SAColumnInfo()

    # Column type
    col_type: Any = sa_info.sa_type if sa_info.sa_type is not None else _python_type_to_sa(inner_type)

    # Nullable
    if sa_info.nullable is not None:
        nullable = sa_info.nullable
    elif sa_info.primary_key:
        nullable = False
    else:
        nullable = is_optional

    # Positional args
    col_args: list[Any] = [field_name, col_type]
    if sa_info.foreign_key is not None:
        col_args.append(ForeignKey(sa_info.foreign_key, ondelete=sa_info.ondelete))

    # Keyword args
    col_kwargs: dict[str, Any] = {
        "primary_key": sa_info.primary_key,
        "nullable": nullable,
        "index": sa_info.index,
        "unique": sa_info.unique,
    }
    if sa_info.server_default is not None:
        col_kwargs["server_default"] = sa_info.server_default
    if sa_info.sa_column_kwargs:
        col_kwargs.update(sa_info.sa_column_kwargs)

    return Column(*col_args, **col_kwargs)


def _inject_implicit_fk_fields(  # noqa: PLR0912  # branches scale with relationship variants
    resolved_hints: dict[str, Any],
    namespace: dict[str, Any],
    annotations: dict[str, Any],
    relationship_fields: set[str],
) -> None:
    """Auto-create ``{name}_id`` FK fields for many-to-one relationships that lack an explicit FK.

    Mutates *resolved_hints*, *namespace*, and *annotations* in place.
    Only acts on scalar (non-list, non-discriminated) relationship fields
    whose target class has a ``__tablename__`` and a primary-key column.

    Skips injection for any relationship whose ``RelationshipInfo.foreign_key``
    is set — that case explicitly binds the relationship to a local column
    declared elsewhere on the model.
    """
    for field_name in list(relationship_fields):
        # Honor explicit Relationship(foreign_key="<local_col>"): skip injection
        # and instead validate that the named local column exists.
        rel_default = namespace.get(field_name)
        rel_info = _get_rel_info(rel_default) if isinstance(rel_default, FieldInfo) else None
        type_hint = resolved_hints.get(field_name)
        inner = _unwrap_optional(type_hint)[0] if type_hint is not None else None

        if rel_info is not None and rel_info.foreign_key is not None:
            if get_origin(inner) is list:
                continue  # names a column on the child or link model, resolved when loading
            local_fk_name = rel_info.foreign_key
            if local_fk_name not in resolved_hints and local_fk_name not in annotations:
                msg = (
                    f"Relationship {field_name!r} declares foreign_key="
                    f"{local_fk_name!r} but no such field is defined on the model. "
                    "The foreign_key argument names a local column that must also "
                    "be declared via Field(foreign_key='target.column')."
                )
                raise TypeError(msg)
            continue

        # Polymorphic-FK relationships use their own per-variant FK columns
        # declared explicitly on the model; never auto-inject {name}_id.
        if rel_info is not None and rel_info.polymorphic_fks is not None:
            for local_fk_name, _target_cls in rel_info.polymorphic_fks.values():
                if local_fk_name not in resolved_hints and local_fk_name not in annotations:
                    msg = (
                        f"Relationship {field_name!r} polymorphic_fks names "
                        f"local column {local_fk_name!r} which is not declared "
                        "on the model. Add a Field(foreign_key='...') for it."
                    )
                    raise TypeError(msg)
            continue

        fk_field_name = f"{field_name}_id"
        if fk_field_name in resolved_hints or fk_field_name in annotations:
            continue  # explicit FK already declared

        if type_hint is None:
            continue

        # Skip collections (one-to-many / many-to-many) and unions (discriminated)
        if get_origin(inner) is list:
            continue
        if _is_union(inner):
            continue

        # inner should be the target model class
        target_tablename = getattr(inner, "__tablename__", None)
        if target_tablename is None:
            continue

        # Find the PK column name on the target table
        target_table = getattr(inner, "__table__", None)
        if target_table is None:
            continue
        pk_cols = [col.name for col in target_table.primary_key.columns]
        if len(pk_cols) != 1:
            continue  # skip composite PKs
        pk_name = pk_cols[0]

        # Inject the FK field
        fk_target = f"{target_table.fullname}.{pk_name}"
        fk_field_info = Field(default=None, foreign_key=fk_target)
        resolved_hints[fk_field_name] = int | None
        annotations[fk_field_name] = "int | None"
        namespace[fk_field_name] = fk_field_info


def _classify_fields(annotations: dict[str, Any], namespace: dict[str, Any]) -> tuple[set[str], set[str], set[str]]:
    """Return the relationship, ``column=False`` and ``server_managed`` field names among *annotations*."""
    relationship_fields: set[str] = set()
    non_column_fields: set[str] = set()
    server_managed_fields: set[str] = set()
    for field_name in annotations:
        default_val = namespace.get(field_name)
        if _is_relationship(default_val):
            relationship_fields.add(field_name)
        elif isinstance(default_val, FieldInfo):
            sa_info = _get_sa_info(default_val)
            if sa_info is None:
                continue
            if not sa_info.column:
                # column=False fields may or may not declare a default. If they don't,
                # pydantic enforces required-at-construction via its own validator,
                # which produces a clearer error path than a hand-rolled TypeError here.
                non_column_fields.add(field_name)
            if sa_info.server_managed:
                server_managed_fields.add(field_name)
    return relationship_fields, non_column_fields, server_managed_fields


def _build_columns(
    resolved_hints: dict[str, Any],
    namespace: dict[str, Any],
    *,
    relationship_fields: set[str],
) -> list[Column[Any]]:
    """Build the columns for resolved type hints and their ``Field(...)`` options.

    Fields in *relationship_fields*, ``ClassVar`` fields and fields with ``column=False`` are skipped.
    """
    columns: list[Column[Any]] = []
    for field_name, type_hint in resolved_hints.items():
        if field_name in relationship_fields:
            continue
        # ClassVar[X] annotations declare class-level constants, not instance
        # fields. Skip them — they have no place on the SA table.
        if get_origin(type_hint) is ClassVar:
            continue
        default_val = namespace.get(field_name)
        sa_info: SAColumnInfo | None = None
        if isinstance(default_val, FieldInfo):
            sa_info = _get_sa_info(default_val)
        if sa_info is not None and not sa_info.column:
            continue
        columns.append(_build_sa_column(field_name, type_hint, sa_info))
    return columns


def _build_table(  # noqa: PLR0913  # internal builder, clarity over arg count
    tablename: str,
    resolved_hints: dict[str, Any],
    namespace: dict[str, Any],
    target_metadata: MetaData,
    *,
    relationship_fields: set[str],
    table_args: tuple[Any, ...] | None = None,
) -> Table:
    """Create a SQLAlchemy ``Table`` from resolved type hints and field defaults.

    *table_args* is the value of ``__table_args__`` on the model class, following
    the SQLAlchemy convention: either a tuple of constraints/indexes optionally
    ending with a dict of keyword arguments, or a plain dict of keyword arguments.
    """
    columns = _build_columns(resolved_hints, namespace, relationship_fields=relationship_fields)
    extra_args: tuple[Any, ...] = ()
    table_kwargs: dict[str, Any] = {}
    if table_args is not None:
        if isinstance(table_args, dict):
            table_kwargs = table_args
        elif isinstance(table_args, tuple):
            if table_args and isinstance(table_args[-1], dict):
                extra_args = table_args[:-1]
                table_kwargs = table_args[-1]
            else:
                extra_args = table_args

    return Table(tablename, target_metadata, *columns, *extra_args, **table_kwargs)


# ---------------------------------------------------------------------------
# Relationship query builder and hydration
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _ResolvedRelationship:
    """Fully resolved relationship metadata for query building."""

    field_name: str
    target_types: list[Any]  # [Team] for many-to-one, [NormalData, BatteryData] for union
    discriminator: str | None
    is_optional: bool
    kind: str  # "many_to_one", "one_to_many", "many_to_many", "discriminated", "polymorphic_fk"
    # Table of the declaring model (a joined-table child inherits its parent's): holds or is referenced by the FK.
    source_table: Table
    back_populates: str | None = None
    link_model: Any = None
    order_by: str | None = None
    # For "polymorphic_fk" kind: {discriminator_value: (local_fk_column, target_class)}
    polymorphic_fks: dict[Any, tuple[str, Any]] | None = None
    # Many-to-one only: OUTER (default) or INNER. Polymorphic/discriminated
    # variants always use OUTER because variants are mutually exclusive.
    join_type: JoinType = JoinType.OUTER
    # Relationship(foreign_key=...); for collections the child / link column referencing this model.
    foreign_key: str | None = None


def _forward_ref_name(target_type: Any) -> Any:
    """Return a forward-referenced target (``ForwardRef("Team")``, ``"Team | None"``) as its class name.

    That name is the form ``_resolve_forward_ref`` looks up later. Other targets pass through.
    """
    if isinstance(target_type, ForwardRef):
        target_type = target_type.__forward_arg__
    if isinstance(target_type, str):
        names = [name.strip() for name in target_type.split("|") if name.strip() != "None"]
        if len(names) == 1:
            return names[0]
    return target_type


def _resolve_relationships(
    cls: Any,
    annotations: dict[str, Any],
    namespace: dict[str, Any],
    *,
    source_table: Table,
) -> dict[str, _ResolvedRelationship]:
    """Build resolved relationship info from annotations and field defaults; *source_table* is the model's table."""
    rels: dict[str, _ResolvedRelationship] = {}
    for field_name, type_hint in annotations.items():
        default_val = namespace.get(field_name)
        if not _is_relationship(default_val):
            continue

        rel_info = _get_rel_info(default_val)  # type: ignore[arg-type]  # default_val narrowed at runtime
        if rel_info is None:
            msg = f"Field {field_name!r} is marked as a relationship but has no RelationshipInfo metadata"
            raise TypeError(msg)

        inner, is_optional = _unwrap_optional(type_hint)

        # Detect kind from type hint and metadata
        if rel_info.polymorphic_fks is not None:
            # N:1 polymorphic reference — independent catalog tables joined
            # via per-variant FK columns on the parent.
            if rel_info.discriminator is None:
                msg = (
                    f"Relationship {field_name!r} sets polymorphic_fks but no "
                    "discriminator. polymorphic_fks requires a discriminator "
                    "column to select the active variant."
                )
                raise TypeError(msg)
            kind = "polymorphic_fk"
            target_types = [target_cls for (_, target_cls) in rel_info.polymorphic_fks.values()]
        elif rel_info.discriminator:
            kind = "discriminated"
            variants = _unwrap_union_variants(inner)
            target_types = variants
        elif get_origin(inner) is list:
            # list[X] → one-to-many or many-to-many
            args = get_args(inner)
            element_type = args[0] if args else Any
            target_types = [element_type]
            kind = "many_to_many" if rel_info.link_model is not None else "one_to_many"
        else:
            kind = "many_to_one"
            target_types = [inner]

        rels[field_name] = _ResolvedRelationship(
            field_name=field_name,
            target_types=[_forward_ref_name(target_type) for target_type in target_types],
            discriminator=rel_info.discriminator,
            is_optional=is_optional or kind in ("many_to_one", "polymorphic_fk"),
            kind=kind,
            source_table=source_table,
            back_populates=rel_info.back_populates,
            link_model=rel_info.link_model,
            order_by=rel_info.order_by,
            polymorphic_fks=rel_info.polymorphic_fks,
            join_type=rel_info.join_type,
            foreign_key=rel_info.foreign_key,
        )
    return rels


def _find_fk_join_condition(
    source_table: Table, target_table: Table, target_from: Any, relationship: _ResolvedRelationship
) -> Any | None:
    """Find the join condition of *relationship* from source to target, on ``target_from`` (the table or its alias)."""
    foreign_key = _scalar_relationship_foreign_key(source_table, target_table, relationship)
    if foreign_key is not None:
        return foreign_key.parent == target_from.c[foreign_key.column.name]
    # Also check reverse: target FK → source
    for col in target_table.columns:
        for fk in col.foreign_keys:
            if fk.column.table is source_table:
                return target_from.c[col.name] == fk.column
    return None


def _selected_relationships(cls: Any, field_names: AbstractSet[str] | None) -> dict[str, _ResolvedRelationship]:
    """The relationships of *cls* named in *field_names* (``None``: all).

    Raises ``ValueError`` on a name that is no relationship, and when a relationship without a default is left out.
    """
    relationships: dict[str, _ResolvedRelationship] = getattr(cls, "__relationships__", {})
    if field_names is None:
        return relationships
    unknown_names = field_names - relationships.keys()
    if unknown_names:
        msg = f"{cls.__name__} has no relationship {', '.join(repr(name) for name in sorted(unknown_names))}"
        raise ValueError(msg)
    fields = cls.__pydantic_fields__
    required_skipped = [name for name in relationships if name not in field_names and fields[name].is_required()]
    if required_skipped:
        qualified_names = ", ".join(f"{cls.__name__}.{name}" for name in required_skipped)
        msg = f"{qualified_names} has no default, so it cannot be skipped"
        raise ValueError(msg)
    return {name: relationship for name, relationship in relationships.items() if name in field_names}


def _has_join_relationships(relationships: dict[str, _ResolvedRelationship]) -> bool:
    """Check if any relationships require JOINs (many-to-one, discriminated, or polymorphic-FK)."""
    return any(rel.kind in ("many_to_one", "discriminated", "polymorphic_fk") for rel in relationships.values())


def _build_jti_query(cls: Any, where: Any = None, order_by: Any = None) -> Any:
    """Build a SELECT that JOINs a JTI child through its full ancestor chain.

    Returns a flat result set with all ancestor + child columns (excluding
    duplicate PK columns since they all equal the root PK).
    """
    child_table: Table = cls.__table__
    ancestor_tables: tuple[Table, ...] = cls.__jti_ancestor_tables__

    # Columns: root table first, then each intermediate's non-PK, then leaf's non-PK
    root = ancestor_tables[0]
    columns = list(root.columns)
    for ancestor in ancestor_tables[1:]:
        columns.extend(col for col in ancestor.columns if not col.primary_key)
    columns.extend(col for col in child_table.columns if not col.primary_key)

    # Chain JOINs: root → ancestor1 → ancestor2 → ... → child
    all_tables = (*ancestor_tables, child_table)
    joined: Any = all_tables[0]
    for i in range(1, len(all_tables)):
        prev_pk = list(all_tables[i - 1].primary_key.columns)[0]
        curr_pk = list(all_tables[i].primary_key.columns)[0]
        joined = joined.join(all_tables[i], prev_pk == curr_pk)

    query = sa_select(*columns).select_from(joined)
    if where is not None:
        query = query.where(where)
    if order_by is not None:
        query = query.order_by(*order_by) if isinstance(order_by, list | tuple) else query.order_by(order_by)
    return query


def _build_joined_query(  # noqa: PLR0912  # branches scale with relationship kinds
    cls: Any, relationships: dict[str, _ResolvedRelationship], where: Any = None, order_by: Any = None
) -> Any:
    """Build a SELECT with labeled columns and JOINs for the scalar ones of *relationships* (of *cls*).

    Collection relationships (one-to-many, many-to-many) are loaded via
    separate queries in ``_populate_collections``, not via JOINs. The first join
    of a table stays unaliased, so ``where=Team.c.name == ...`` filters it; a
    table already in the FROM (self-reference, second relationship to it) is
    joined through a per-field alias.
    """
    base_table: Table = cls.__table__

    # Label base table columns with prefix to avoid name collisions
    labeled: list[Any] = [c.label(f"__base__{c.name}") for c in base_table.columns]

    # Build join chain — only for scalar relationships (many-to-one, discriminated,
    # polymorphic-FK).
    base_from: Any = base_table
    joined_tables: set[Table] = {base_table}
    for field_name, rel in relationships.items():
        if rel.kind in ("one_to_many", "many_to_many"):
            continue  # loaded separately
        if rel.kind == "polymorphic_fk":
            # Each variant gets its own LEFT JOIN through its dedicated FK column.
            # Use a per-entry SA alias so two entries can point at the same target
            # table (e.g. {"primary": ("primary_id", Tag), "backup": ("backup_id", Tag)})
            # without an "ambiguous column" error at compile time. Label prefixes
            # use the *local FK column* so they remain unique even when target tables collide.
            assert rel.polymorphic_fks is not None  # kind invariant
            for local_fk_name, target_cls in rel.polymorphic_fks.values():
                if not hasattr(target_cls, "__table__"):
                    continue
                target_table = target_cls.__table__
                target_pk_cols = list(target_table.primary_key.columns)
                if len(target_pk_cols) != 1:
                    continue  # composite PKs unsupported here
                pk_name = target_pk_cols[0].name
                target_alias = target_table.alias(f"{field_name}__{local_fk_name}")
                prefix = f"__{field_name}__{local_fk_name}__"
                labeled.extend(c.label(f"{prefix}{c.name}") for c in target_alias.columns)
                local_col = base_table.c[local_fk_name]
                base_from = base_from.outerjoin(
                    target_alias,
                    local_col == target_alias.c[pk_name],
                )
            continue
        _ensure_resolved(rel)
        for target_type in rel.target_types:
            if not hasattr(target_type, "__table__"):
                continue
            target_table = target_type.__table__
            target_from = (
                target_table.alias(f"{field_name}__{target_table.name}")
                if target_table in joined_tables
                else target_table
            )
            joined_tables.add(target_table)
            prefix = f"__{field_name}__{target_table.name}__"
            labeled.extend(c.label(f"{prefix}{c.name}") for c in target_from.columns)

            join_cond = _find_fk_join_condition(base_table, target_table, target_from, rel)
            if join_cond is not None:
                if rel.join_type is JoinType.INNER:
                    base_from = base_from.join(target_from, join_cond)
                else:
                    base_from = base_from.outerjoin(target_from, join_cond)

    query = sa_select(*labeled).select_from(base_from)

    if where is not None:
        query = query.where(where)
    if order_by is not None:
        if isinstance(order_by, list | tuple):
            query = query.order_by(*order_by)
        else:
            query = query.order_by(*order_by) if isinstance(order_by, list | tuple) else query.order_by(order_by)
    return query


class _PrefixedColumns:
    """The labelled columns of one query's result, grouped by label prefix on first use.

    The labels are the same for every row, so each prefix is matched against them once
    per query instead of once per row.
    """

    def __init__(self, keys: Iterable[str]) -> None:
        self._keys = tuple(keys)
        self._positions_by_prefix: dict[str, dict[str, int]] = {}

    def positions(self, prefix: str) -> dict[str, int]:
        """Row positions of the columns labelled with *prefix*, keyed by the label without it; cached per prefix."""
        positions = self._positions_by_prefix.get(prefix)
        if positions is None:
            positions = self._positions_by_prefix[prefix] = {
                key.removeprefix(prefix): position for position, key in enumerate(self._keys) if key.startswith(prefix)
            }
        return positions

    def extract(self, row: Sequence[Any], prefix: str) -> dict[str, Any]:
        """The values of *row* in the columns labelled with *prefix*, keyed by the label without it."""
        return {name: row[position] for name, position in self.positions(prefix).items()}


def _hydrate_discriminated(
    row: Sequence[Any],
    columns: _PrefixedColumns,
    base_data: dict[str, Any],
    rel: _ResolvedRelationship,
) -> Any:
    """Hydrate a discriminated union relationship field."""
    disc_value = base_data.get(rel.discriminator)  # type: ignore[arg-type]  # discriminator is str at runtime
    active_type = _find_active_variant(rel.target_types, rel.discriminator, disc_value)  # type: ignore[arg-type]  # discriminator is str at runtime
    if active_type is None or not hasattr(active_type, "__table__"):
        return None
    target_table: Table = active_type.__table__
    prefix = f"__{rel.field_name}__{target_table.name}__"
    nested = columns.extract(row, prefix)
    disc_key: str = rel.discriminator  # type: ignore[assignment]  # narrowed to str after None check above
    if disc_key not in nested:
        nested[disc_key] = disc_value
    return _fast_construct(active_type, nested)


def _hydrate_polymorphic_fk(
    row: Sequence[Any],
    columns: _PrefixedColumns,
    base_data: dict[str, Any],
    rel: _ResolvedRelationship,
) -> Any:
    """Hydrate a polymorphic-FK relationship: pick the active variant via the
    discriminator value, then construct it from the row's prefixed columns."""
    assert rel.polymorphic_fks is not None  # kind invariant
    assert rel.discriminator is not None  # kind invariant
    disc_value = base_data.get(rel.discriminator)
    entry = rel.polymorphic_fks.get(disc_value)
    if entry is None:
        return None
    local_fk, target_cls = entry
    if not hasattr(target_cls, "__table__"):
        return None
    target_table: Table = target_cls.__table__
    # Prefix is keyed by the local FK column (not the target table name) to
    # disambiguate same-target entries (e.g. primary_tag_id + backup_tag_id
    # both pointing at Tag).
    prefix = f"__{rel.field_name}__{local_fk}__"
    nested = columns.extract(row, prefix)
    # If the LEFT JOIN had no match (FK was NULL or pointed to a missing row),
    # all variant columns will be NULL — distinguish by checking the variant PK.
    pk_cols = list(target_table.primary_key.columns)
    if pk_cols and nested.get(pk_cols[0].name) is None:
        return None
    return _fast_construct(target_cls, nested)


def _find_active_variant(variants: list[Any], discriminator: str, disc_value: Any) -> Any:
    """Find which union variant matches the discriminator value."""
    for variant in variants:
        variant_hints = get_type_hints(variant)
        if discriminator in variant_hints:
            for lit_val in get_args(variant_hints[discriminator]):
                if lit_val == disc_value:
                    return variant
    return None


def _hydrate_many_to_one(
    row: Sequence[Any],
    columns: _PrefixedColumns,
    rel: _ResolvedRelationship,
    targets_by_class: dict[type, dict[Any, Any]],
) -> Any:
    """Hydrate a simple many-to-one relationship field, building each target once per primary key.

    Adds new targets to *targets_by_class* (per class, keyed by primary key: the value itself for a
    single column, so no key object per row, else a tuple), so the rows of one load share them.
    A NULL primary key means the outer join found no target. A target without a primary key has nothing to
    share by and is built per row.
    """
    target_type = rel.target_types[0]
    if not hasattr(target_type, "__table__"):
        return None
    target_table: Table = target_type.__table__
    prefix = f"__{rel.field_name}__{target_table.name}__"
    primary_key_columns = target_table.primary_key.columns
    if not primary_key_columns:
        nested = columns.extract(row, prefix)
        return _fast_construct(target_type, nested) if any(value is not None for value in nested.values()) else None
    positions = columns.positions(prefix)
    primary_key_values = [row[positions[column.name]] for column in primary_key_columns]
    if primary_key_values[0] is None:
        return None
    primary_key = primary_key_values[0] if len(primary_key_values) == 1 else tuple(primary_key_values)
    targets = targets_by_class.get(target_type)
    if targets is None:
        targets = targets_by_class[target_type] = {}
    target = targets.get(primary_key)
    if target is None:
        target = targets[primary_key] = _fast_construct(target_type, columns.extract(row, prefix))
    return target


def _hydrate_row(
    cls: Any,
    row: Sequence[Any],
    columns: _PrefixedColumns,
    targets_by_class: dict[type, dict[Any, Any]],
    relationships: dict[str, _ResolvedRelationship],
) -> Any:
    """Hydrate a flat row (with labeled *columns*) into a nested model instance with *relationships* set.

    Fields of other relationships keep their defaults. *targets_by_class* holds the many-to-one targets
    built so far in this load; new ones are added to it.
    """
    base_data = columns.extract(row, "__base__")

    for field_name, rel in relationships.items():
        if rel.kind in ("one_to_many", "many_to_many"):
            base_data[field_name] = []  # placeholder, populated later
        elif rel.kind == "discriminated":
            base_data[field_name] = _hydrate_discriminated(row, columns, base_data, rel)
        elif rel.kind == "polymorphic_fk":
            base_data[field_name] = _hydrate_polymorphic_fk(row, columns, base_data, rel)
        else:
            base_data[field_name] = _hydrate_many_to_one(row, columns, rel, targets_by_class)

    return _fast_construct(_single_table_class(cls, base_data), base_data)


# ---------------------------------------------------------------------------
# Collection relationship loading (one-to-many, many-to-many)
# ---------------------------------------------------------------------------

_MODEL_REGISTRY: dict[str, Any] = {}
"""Maps ``Table.fullname`` (``schema.table``, or the bare name without a schema) → model class."""


def _foreign_key_to(
    table: Table,
    referenced_table: Table,
    field_name: str,
    *,
    column_name: str | None = None,
    exclude: Column[Any] | None = None,
) -> ForeignKey | None:
    """Return the one FK on *table* that references *referenced_table*.

    Only the column *column_name* is considered if given, *exclude* never. Raises ``TypeError``
    instead of guessing when several FKs qualify or the named column has none.
    """
    candidates = [
        foreign_key
        for column in table.columns
        if column is not exclude and (column_name is None or column.name == column_name)
        for foreign_key in column.foreign_keys
        if foreign_key.column.table is referenced_table
    ]
    if column_name is not None and not candidates:
        msg = (
            f"Relationship {field_name!r} names foreign_key={column_name!r}, "
            f"but {table.name}.{column_name} has no foreign key to {referenced_table.name}"
        )
        raise TypeError(msg)
    if len(candidates) > 1:
        column_names = ", ".join(foreign_key.parent.name for foreign_key in candidates)
        msg = (
            f"Relationship {field_name!r} cannot choose between the foreign keys {column_names} "
            f"of {table.name} to {referenced_table.name}; name the column to use with "
            "Relationship(foreign_key=...)"
        )
        raise TypeError(msg)
    return candidates[0] if candidates else None


def _scalar_relationship_foreign_key(
    table: Table, target_table: Table, relationship: _ResolvedRelationship
) -> ForeignKey | None:
    """Return the FK on *table* that the scalar *relationship* loads through.

    That is the column named by ``Relationship(foreign_key=...)``, else the ``{field}_id`` column when it
    references *target_table*, else the only FK to *target_table*.
    """
    column_name = relationship.foreign_key
    implicit_column = table.columns.get(f"{relationship.field_name}_id")
    if (
        column_name is None
        and implicit_column is not None
        and any(foreign_key.column.table is target_table for foreign_key in implicit_column.foreign_keys)
    ):
        column_name = implicit_column.name
    return _foreign_key_to(table, target_table, relationship.field_name, column_name=column_name)


def _parents_by_value(parents: list[Any], column_name: str) -> dict[Any, list[Any]]:
    """Group *parents* by their value in *column_name*, the column a collection's FK references."""
    parents_by_value: dict[Any, list[Any]] = {}
    for parent in parents:
        parents_by_value.setdefault(getattr(parent, column_name), []).append(parent)
    return parents_by_value


_MAX_IDS_PER_IN = 999
"""Values per ``IN`` list: 999 is SQLite's bound-parameter limit before 3.32, the lowest of the supported databases."""


def _in_batches(column: ColumnElement[Any], values: Sequence[Any]) -> Iterator[ColumnElement[bool]]:
    """Yield ``column IN (...)`` conditions covering *values*, at most ``_MAX_IDS_PER_IN`` values each."""
    for start in range(0, len(values), _MAX_IDS_PER_IN):
        yield column.in_(values[start : start + _MAX_IDS_PER_IN])


def _resolve_forward_ref(tp: Any) -> Any:
    """Resolve a string forward reference to a model class via the registry.

    Tries the registry key (``schema.table`` or a schema-less table name) and its snake case,
    then the bare table name of schema-qualified models, then the class name.
    """
    if isinstance(tp, str):
        snake_case_name = _default_tablename(tp)
        for key in (tp, snake_case_name):
            resolved = _MODEL_REGISTRY.get(key)
            if resolved is not None:
                return resolved
        for registered_cls in _MODEL_REGISTRY.values():
            if registered_cls.__tablename__ in (tp, snake_case_name):
                return registered_cls
        for registered_cls in _MODEL_REGISTRY.values():
            if registered_cls.__name__ == tp:
                return registered_cls
    return tp


def _ensure_resolved(rel: _ResolvedRelationship) -> None:
    """Resolve any string forward references in target_types (cached after first call)."""
    if all(not isinstance(t, str) for t in rel.target_types):
        return  # already resolved
    rel.target_types = [_resolve_forward_ref(t) for t in rel.target_types]


class _UndefinedNamesAsForwardRefs(dict[str, Any]):
    """Eval namespace in which a name that is not defined (yet) evaluates to itself as a string."""

    def __missing__(self, name: str) -> Any:
        return getattr(builtins, name, name)


def _type_hints_keeping_forward_refs(temp_cls: type) -> dict[str, Any]:
    """Resolve the annotations of *temp_cls*, keeping names of models defined later as string forward references.

    ``get_type_hints`` fails as a whole when one annotation names a model defined later. The fallback
    evaluates each string annotation (``from __future__ import annotations``) on its own, so ``list[Hero]``
    becomes ``list["Hero"]``, the shape written by hand without the import, whose string target
    ``_resolve_forward_ref`` replaces on first load. Module globals win over the class body, as in
    ``get_type_hints``. An annotation that still fails to evaluate stays as written.
    """
    try:
        return get_type_hints(temp_cls)
    except Exception:
        pass
    module_globals = getattr(sys.modules.get(temp_cls.__module__), "__dict__", {})
    names = _UndefinedNamesAsForwardRefs({**vars(temp_cls), **module_globals})
    hints: dict[str, Any] = {}
    for field_name, annotation in vars(temp_cls)["__annotations__"].items():
        hints[field_name] = annotation
        if isinstance(annotation, str):
            try:
                hints[field_name] = eval(annotation, {}, names)
            except Exception:
                pass
    return hints


def _populate_collections(
    parents: list[Any],
    conn: Connection,
    relationships: dict[str, _ResolvedRelationship],
    *,
    _depth: int = 0,
) -> None:
    """Load the one-to-many and many-to-many children of *relationships* and attach to parent instances.

    Uses a two-query strategy: one query per collection relationship that loads
    ALL children for ALL parents at once (no N+1).

    After loading children, recursively populates their relationships too
    (nested relationship loading), up to a max depth to prevent infinite loops.
    """
    if _depth > _MAX_RELATIONSHIP_DEPTH:  # prevent infinite recursion on circular relationships
        return

    collection_rels = {k: v for k, v in relationships.items() if v.kind in ("one_to_many", "many_to_many")}
    if not collection_rels or not parents:
        return

    all_loaded_children: list[Any] = []

    for field_name, rel in collection_rels.items():
        _ensure_resolved(rel)
        child_type = rel.target_types[0]
        if not hasattr(child_type, "__table__"):
            continue

        if rel.kind == "one_to_many":
            _load_one_to_many(
                conn,
                field_name,
                child_type=child_type,
                parent_table=rel.source_table,
                parents=parents,
                foreign_key=rel.foreign_key,
                order_by=rel.order_by,
                back_populates=rel.back_populates,
            )
        elif rel.kind == "many_to_many" and rel.link_model is not None:
            _load_many_to_many(
                conn,
                field_name,
                target_type=child_type,
                link_model=rel.link_model,
                parent_table=rel.source_table,
                parents=parents,
                foreign_key=rel.foreign_key,
                order_by=rel.order_by,
            )

        # Collect all loaded children for recursive population
        for parent in parents:
            children = getattr(parent, field_name, None)
            if isinstance(children, list):
                all_loaded_children.extend(children)

    # Recursively populate ONLY collection relationships on loaded children.
    # Skip M2M/scalar reloads on children — they weren't explicitly requested.
    # This handles the League → Team → Hero chain without loading hero.tags etc.
    if all_loaded_children and _depth < _MAX_RELATIONSHIP_DEPTH:
        by_type: dict[type, list[Any]] = {}
        for child in all_loaded_children:
            by_type.setdefault(type(child), []).append(child)
        for child_cls, children in by_type.items():
            child_rels = getattr(child_cls, "__relationships__", {})
            has_child_collections = any(r.kind == "one_to_many" for r in child_rels.values())
            if has_child_collections:
                _populate_collections(children, conn, child_rels, _depth=_depth + 1)


def _reload_scalar_relationships(objects: list[Any], rels: dict[str, _ResolvedRelationship], conn: Connection) -> None:
    """For objects whose scalar (many-to-one) *rels* are None, load them via query."""
    for rel in rels.values():
        if rel.kind != "many_to_one":
            continue
        _ensure_resolved(rel)
        target_type = rel.target_types[0]
        if not hasattr(target_type, "__table__"):
            continue

        foreign_key = _scalar_relationship_foreign_key(rel.source_table, target_type.__table__, rel)
        if foreign_key is None:
            continue
        fk_field = foreign_key.parent.name
        referenced_column = foreign_key.column

        # Collect FK values for objects where this relationship is None
        fk_values: set[Any] = set()
        for obj in objects:
            if getattr(obj, rel.field_name, None) is None:
                fk_val = getattr(obj, fk_field, None)
                if fk_val is not None:
                    fk_values.add(fk_val)

        if not fk_values:
            continue

        # Load target objects in batch
        target_table: Table = target_type.__table__
        targets_by_value: dict[Any, Any] = {}
        for condition in _in_batches(referenced_column, list(fk_values)):
            result = conn.execute(sa_select(target_table).where(condition))
            keys = tuple(result.keys())
            build = _row_builder(target_type, keys)
            referenced_position = keys.index(referenced_column.name)
            targets_by_value.update((row[referenced_position], build(row)) for row in result)

        # Assign to objects
        for obj in objects:
            if getattr(obj, rel.field_name, None) is None:
                fk_val = getattr(obj, fk_field, None)
                if fk_val in targets_by_value:
                    object.__setattr__(obj, rel.field_name, targets_by_value[fk_val])


def _populate_scalar_chains(
    objects: list[Any],
    conn: Connection,
    *,
    relationships: dict[str, _ResolvedRelationship] | None = None,
    _depth: int = 0,
) -> None:
    """Populate unfilled scalar (many-to-one) relationship chains.

    Follows *relationships* on *objects* (``None``: every relationship of each object's class), and every
    relationship further down. Only handles many-to-one chains (Hero → team → league). Does NOT trigger
    collection (one-to-many, many-to-many) loading on nested objects — that
    would be an expensive N+1 pattern for unrelated relationships. A target
    shared by several objects goes down the chain once.
    """
    if _depth > _MAX_RELATIONSHIP_DEPTH:
        return

    by_type: dict[type, list[Any]] = {}
    for obj in objects:
        by_type.setdefault(type(obj), []).append(obj)

    for cls, instances in by_type.items():
        rels: dict[str, _ResolvedRelationship] = (
            getattr(cls, "__relationships__", {}) if relationships is None else relationships
        )
        for rel in rels.values():
            if rel.kind != "many_to_one":
                continue
            _ensure_resolved(rel)
            target_type = rel.target_types[0]
            if not hasattr(target_type, "__table__"):
                continue
            # Single pass: collect nested values and check if any need loading
            fname = rel.field_name
            nested_values = [getattr(inst, fname, None) for inst in instances]
            needs_load = any(v is None for v in nested_values)

            if needs_load:
                _reload_scalar_relationships(instances, rels, conn)
                nested_values = [getattr(inst, fname, None) for inst in instances]

            nested = list({id(value): value for value in nested_values if value is not None}.values())
            if nested:
                _populate_scalar_chains(nested, conn, _depth=_depth + 1)


def _load_one_to_many(  # noqa: PLR0913  # relationship loading needs all context params
    conn: Connection,
    field_name: str,
    *,
    child_type: Any,
    parent_table: Table,
    parents: list[Any],
    foreign_key: str | None = None,
    order_by: str | None = None,
    back_populates: str | None = None,
) -> None:
    """Load children for a one-to-many relationship."""
    child_table: Table = child_type.__table__
    parent_foreign_key = _foreign_key_to(child_table, parent_table, field_name, column_name=foreign_key)
    if parent_foreign_key is None:
        return
    fk_col = parent_foreign_key.parent
    if back_populates is not None and back_populates not in child_type.__pydantic_fields__:
        msg = (
            f"back_populates={back_populates!r} names no field on {child_type.__name__}; "
            f"declare it there, e.g. {back_populates}: Parent | None = Relationship()"
        )
        raise TypeError(msg)

    parents_by_value = _parents_by_value(parents, parent_foreign_key.column.name)
    query = sa_select(child_table)
    if order_by is not None and order_by in child_table.c:
        query = query.order_by(child_table.c[order_by])
    children_by_fk: dict[Any, list[Any]] = {}
    for condition in _in_batches(fk_col, list(parents_by_value)):
        result = conn.execute(query.where(condition))
        keys = tuple(result.keys())
        build = _row_builder(child_type, keys)
        fk_position = keys.index(fk_col.name)
        for row in result:
            children_by_fk.setdefault(row[fk_position], []).append(build(row))

    for value, parent_list in parents_by_value.items():
        children = children_by_fk.get(value, [])
        for parent in parent_list:
            object.__setattr__(parent, field_name, children)
            # Set back-reference on children → parent (no extra query needed)
            if back_populates is not None:
                for child in children:
                    object.__setattr__(child, back_populates, parent)


def _load_many_to_many(  # noqa: PLR0913  # relationship loading needs all context params
    conn: Connection,
    field_name: str,
    *,
    target_type: Any,
    link_model: Any,
    parent_table: Table,
    parents: list[Any],
    foreign_key: str | None = None,
    order_by: str | None = None,
) -> None:
    """Load targets for a many-to-many relationship via a link table."""
    if not hasattr(link_model, "__table__") or not hasattr(target_type, "__table__"):
        return

    link_table: Table = link_model.__table__
    target_table: Table = target_type.__table__

    # Find FK from link → parent (source) and, on another link column, link → target
    source_foreign_key = _foreign_key_to(link_table, parent_table, field_name, column_name=foreign_key)
    if source_foreign_key is None:
        return
    target_foreign_key = _foreign_key_to(link_table, target_table, field_name, exclude=source_foreign_key.parent)
    if target_foreign_key is None:
        return
    source_fk_col = source_foreign_key.parent
    parents_by_value = _parents_by_value(parents, source_foreign_key.column.name)

    # Find the PK column on target
    target_pk_cols = list(target_table.primary_key.columns)
    if not target_pk_cols:
        return
    target_pk = target_pk_cols[0]

    # SELECT link.source_fk, target.* FROM link JOIN target ON link.target_fk = target.<referenced column>
    # WHERE link.source_fk IN (parent values of the column source_fk references), in batches
    labeled_source_fk = source_fk_col.label("__link_source_fk__")
    target_labeled = [c.label(f"__target__{c.name}") for c in target_table.columns]

    query = sa_select(labeled_source_fk, *target_labeled).select_from(
        link_table.join(target_table, target_foreign_key.parent == target_foreign_key.column)
    )
    if order_by is not None and order_by in target_table.c:
        query = query.order_by(target_table.c[order_by])

    # Cache targets by PK to deduplicate (e.g., 20 tags shared across 5000 heroes)
    target_pk_name = target_pk.name
    target_cache: dict[Any, Any] = {}
    targets_by_source: dict[Any, list[Any]] = {}
    for condition in _in_batches(source_fk_col, list(parents_by_value)):
        result = conn.execute(query.where(condition))
        columns = _PrefixedColumns(result.keys())
        for row in result:
            source_fk_val = row[0]
            target_data = columns.extract(row, "__target__")
            pk_val = target_data.get(target_pk_name)
            if pk_val not in target_cache:
                target_cache[pk_val] = _fast_construct(target_type, target_data)
            targets_by_source.setdefault(source_fk_val, []).append(target_cache[pk_val])

    for value, parent_list in parents_by_value.items():
        targets = targets_by_source.get(value, [])
        for parent in parent_list:
            object.__setattr__(parent, field_name, targets)


# ---------------------------------------------------------------------------
# Metaclass
# ---------------------------------------------------------------------------

_BUILDING: set[str] = set()


def _class_body_annotations(namespace: dict[str, Any]) -> dict[str, Any]:
    """Return the annotations of a class body before the class exists.

    CPython 3.14 (PEP 649) puts a lazy annotate function into the namespace instead of ``__annotations__``.
    ``Format.FORWARDREF`` evaluates it like an eager class body but keeps undefined names as forward references.
    The metaclass stores the result as ``__annotations__``, which the builders read, merge and extend.
    """
    annotations: dict[str, Any] = namespace.get("__annotations__", {})
    if sys.version_info >= (3, 14) and "__annotations__" not in namespace:
        import annotationlib

        annotate = annotationlib.get_annotate_from_class_namespace(namespace)
        if annotate is not None:
            annotations = annotationlib.call_annotate_function(annotate, annotationlib.Format.FORWARDREF)
    return annotations


class _ClassAttributeOverSlot:
    """Class access returns the class attribute, instance access the field's slot."""

    __slots__ = ("class_attribute", "slot")

    def __init__(self, class_attribute: Any, slot: types.MemberDescriptorType) -> None:
        self.class_attribute = class_attribute
        self.slot = slot

    def __get__(self, instance: object, owner: type | None = None) -> Any:
        if instance is not None:
            return self.slot.__get__(instance, owner)
        class_attribute_getter = getattr(type(self.class_attribute), "__get__", None)
        if class_attribute_getter is None:
            return self.class_attribute
        return class_attribute_getter(self.class_attribute, None, owner)

    def __set__(self, instance: object, value: Any) -> None:
        self.slot.__set__(instance, value)


@dataclass_transform(kw_only_default=True, field_specifiers=(Field, Relationship))
class SQLDataclassMeta(type):
    """Metaclass that transforms a class into a pydantic dataclass with an optional SA table."""

    if not TYPE_CHECKING:

        def __setattr__(cls, name: str, value: Any) -> None:
            """Keep a field's slot when a class attribute of the same name (``c``, ``metadata``, ...) is attached.

            Runtime only, so type checkers keep flagging unknown class attributes.
            """
            slot = cls.__dict__.get(name)
            if isinstance(slot, types.MemberDescriptorType):
                value = _ClassAttributeOverSlot(value, slot)
            super().__setattr__(name, value)

    def __new__(  # noqa: PLR0913  # every class keyword is part of the public model-definition API
        mcs,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        *,
        table: bool = False,
        versioned: bool = False,
        frozen: bool | None = None,
        **kwargs: Any,
    ) -> type:
        # Base class itself — just create it normally
        if name == "SQLDataclass":
            cls = super().__new__(mcs, name, bases, namespace)
            cls.metadata = MetaData()  # type: ignore[attr-defined]  # SA table attrs set dynamically by metaclass
            return cls

        # Enforce no cross-inheritance with SQLModel
        for base in bases:
            if getattr(base, "__sqlmodel_is_basemodel__", False):
                msg = f"{name} cannot inherit from both SQLDataclass and SQLModel. Use composition instead."
                raise TypeError(msg)

        namespace["__annotations__"] = _class_body_annotations(namespace)

        # Single-table inheritance: auto-detect if parent has __discriminator__
        sti_parent = _find_sti_parent(bases)
        if sti_parent is not None and not table:
            inherited: type = _build_sti_child(mcs, name, bases, namespace, sti_parent, frozen=frozen)
            return inherited

        # Joined-table inheritance: table=True child of table=True parent (no discriminator)
        if table:
            jti_parent = _find_table_parent(bases)
            if jti_parent is not None:
                qualname = f"{namespace.get('__module__', '')}.{name}"
                _BUILDING.add(qualname)
                try:
                    jti_child: type = _build_jti_child(mcs, name, bases, namespace, jti_parent, frozen=frozen)
                    return jti_child
                finally:
                    _BUILDING.discard(qualname)

        # Response model: table=False child of table=True parent
        table_parent = _find_table_parent(bases)
        if table_parent is not None and not table:
            exclude = kwargs.pop("exclude", None) or frozenset()
            include = kwargs.pop("include", None)
            response: type = _build_response_model(
                mcs,
                name,
                bases,
                namespace,
                table_parent,
                exclude=frozenset(exclude),
                include=frozenset(include) if include is not None else None,
                frozen=frozen,
            )
            return response

        # Re-entry guard: pydantic_dataclass with slots=True internally calls
        # type(cls)(name, bases, ns) which re-enters this metaclass.
        qualname = f"{namespace.get('__module__', '')}.{name}"
        if qualname in _BUILDING:
            return super().__new__(mcs, name, bases, namespace)

        _BUILDING.add(qualname)
        try:
            result: type = _build_sqldataclass(
                mcs,
                name,
                bases,
                namespace,
                table=table,
                versioned=versioned,
                frozen=bool(frozen),
                **kwargs,
            )
            return result
        finally:
            _BUILDING.discard(qualname)


def _make_migration_validator(
    ArgsKwargs: type,  # pydantic-internal type, no public generic param
    migration_cv: ContextVar[bool],
) -> classmethod:  # type: ignore[type-arg]  # pydantic decorator-typing is imprecise
    """Create a pydantic before-validator for versioned dataclass migration.

    The validator reads ``migration_cv`` — the class's bound migration
    contextvar (either SQLDataclass's built-in or a user-supplied one). When the
    contextvar is True, the incoming dict is run through ``cls.migrate()``.
    """
    from pydantic import model_validator

    def _validator_fn(cls: type, obj: Any) -> Any:
        obj = obj.kwargs or {} if isinstance(obj, ArgsKwargs) else obj  # type: ignore[attr-defined]  # ArgsKwargs.kwargs exists at runtime
        if migration_cv.get():
            return do_migration(obj, cls)
        return obj

    return model_validator(mode="before")(classmethod(_validator_fn))  # type: ignore[arg-type,return-value]  # pydantic validator decorator typing is imprecise


_STI_REGISTRY: dict[str, dict[str, Any]] = {}
"""Maps the parent's ``Table.fullname`` → {discriminator_value: child_class}."""


def _find_sti_parent(bases: tuple[type, ...]) -> Any | None:
    """Return the parent class if it has __discriminator__ (STI base)."""
    for base in bases:
        if getattr(base, "__discriminator__", None) is not None:
            return base
    return None


def _find_table_parent(bases: tuple[type, ...]) -> Any | None:
    """Return the first base that is a table=True SQLDataclass (without __discriminator__)."""
    for base in bases:
        if getattr(base, "__sqldataclass_is_table__", False) and not getattr(base, "__discriminator__", None):
            return base
    return None


def _resolve_frozen(parent: Any, *, frozen: bool | None) -> bool:
    """Inherit the parent's frozen setting unless the child overrides it."""
    return bool(parent.__dataclass_params__.frozen) if frozen is None else frozen


def _build_sti_child(  # noqa: PLR0913, PLR0915  # single-table inheritance setup is inherently complex
    mcs: type,
    name: str,
    bases: tuple[type, ...],
    namespace: dict[str, Any],
    parent: Any,
    *,
    frozen: bool | None = None,
) -> Any:
    """Build a single-table inheritance child class.

    The child:
    - Shares the parent's ``__table__``
    - Appends its new fields as nullable columns to the parent table
    - Auto-filters queries by discriminator value
    - Auto-sets discriminator on insert
    """
    discriminator_column: str = parent.__discriminator__
    discriminator_value: str = namespace.pop(
        "__discriminator_value__",
        name.lower(),
    )

    # Append child-specific columns to parent table, built like the columns of a plain table
    child_annotations = namespace.get("__annotations__", {})
    parent_table: Table = parent.__table__
    relationship_fields, non_column_fields, server_managed_fields = _classify_fields(child_annotations, namespace)
    temp_for_hints = type.__new__(type, name, (object,), {**namespace, "__annotations__": child_annotations})
    try:
        resolved = get_type_hints(temp_for_hints)
    except Exception:
        resolved = dict(child_annotations)
    _inject_implicit_fk_fields(resolved, namespace, child_annotations, relationship_fields)
    new_column_hints = {field_name: hint for field_name, hint in resolved.items() if field_name not in parent_table.c}
    for column in _build_columns(new_column_hints, namespace, relationship_fields=relationship_fields):
        # Force nullable since not all subtypes have this column
        column.nullable = True
        parent_table.append_column(column)
    child_relationships = _resolve_relationships(temp_for_hints, resolved, namespace, source_table=parent_table)

    # Build pydantic dataclass: merge parent + child fields
    qualname = f"{namespace.get('__module__', '')}.{name}"
    _BUILDING.add(qualname)
    try:
        parent_annotations: dict[str, Any] = {}
        if hasattr(parent, "__pydantic_fields__"):
            for field_name, field_info in parent.__pydantic_fields__.items():
                parent_annotations[field_name] = field_info.annotation

        merged_annotations = {**parent_annotations, **child_annotations}
        namespace["__annotations__"] = merged_annotations

        # Copy parent defaults for fields not overridden by child
        for field_name in parent_annotations:
            if field_name not in namespace and hasattr(parent, "__pydantic_fields__"):
                pfield = parent.__pydantic_fields__[field_name]
                if pfield.default is not PydanticUndefined:
                    namespace[field_name] = pfield.default
                elif pfield.default_factory is not None:
                    namespace[field_name] = PydanticField(default_factory=pfield.default_factory)

        clean_bases = tuple(b for b in bases if not isinstance(b, SQLDataclassMeta)) or (object,)
        cls: Any = type.__new__(mcs, name, clean_bases, namespace)
        dc_cls: Any = pydantic_dataclass(
            cls, config=_STI_CONFIG, slots=True, kw_only=True, frozen=_resolve_frozen(parent, frozen=frozen)
        )
    finally:
        _BUILDING.discard(qualname)

    # Share parent's table and metadata
    dc_cls.__table__ = parent.__table__
    dc_cls.__tablename__ = parent.__tablename__
    dc_cls.__discriminator__ = discriminator_column
    dc_cls.__sqldataclass_is_table__ = True
    dc_cls.__sqldataclass_inherit__ = True
    dc_cls.__sqldataclass_discriminator_column__ = discriminator_column
    dc_cls.__sqldataclass_discriminator_value__ = discriminator_value
    dc_cls.__relationships__ = {**getattr(parent, "__relationships__", {}), **child_relationships}
    dc_cls.__non_column_fields__ = getattr(parent, "__non_column_fields__", frozenset[str]()) | non_column_fields
    dc_cls.__server_managed_columns__ = (
        getattr(parent, "__server_managed_columns__", frozenset[str]()) | server_managed_fields
    )
    dc_cls.metadata = getattr(parent, "metadata", MetaData())
    dc_cls.c = parent.__table__.c
    mapped_columns = [column for column in parent_table.columns if column.name in dc_cls.__pydantic_fields__]
    dc_cls.__table_col_names__ = frozenset(column.name for column in mapped_columns)

    # Register subtype for polymorphic loading
    parent_key = parent.__table__.fullname
    _STI_REGISTRY.setdefault(parent_key, {})[discriminator_value] = dc_cls

    # Store registry ref on parent for polymorphic load_all
    if not hasattr(parent, "__sqldataclass_sti_registry__"):
        parent.__sqldataclass_sti_registry__ = _STI_REGISTRY[parent_key]
        parent.__sqldataclass_sti_column__ = discriminator_column

    _attach_convenience_methods(dc_cls)
    _MODEL_REGISTRY[f"{parent_key}__{discriminator_value}"] = dc_cls

    return dc_cls


def _build_response_model(  # noqa: PLR0912, PLR0913, PLR0915  # subset-view builder; include/exclude composition adds branches
    mcs: type,
    name: str,
    bases: tuple[type, ...],
    namespace: dict[str, Any],
    parent: Any,
    *,
    exclude: frozenset[str] = frozenset(),
    include: frozenset[str] | None = None,
    frozen: bool | None = None,
) -> Any:
    """Build a pure pydantic dataclass that inherits fields from a table=True parent.

    The child has no SQLAlchemy table, no convenience methods (load_all, insert, etc.),
    and is not registered in the model registry. It is suitable for use as a FastAPI
    response model.

    ``exclude`` removes named fields from the parent set; ``include`` (when set)
    keeps *only* the named fields (allowlist). When both are passed, ``exclude``
    is applied after ``include``. Child-declared fields are always kept regardless
    of ``include``.
    """
    # Validate exclude against parent fields
    parent_field_names = set(parent.__pydantic_fields__) if hasattr(parent, "__pydantic_fields__") else set()
    child_annotations = namespace.get("__annotations__", {})
    available_fields = parent_field_names | set(child_annotations)
    unknown_exclude = exclude - available_fields
    if unknown_exclude:
        msg = f"{name}: exclude contains fields not present on parent or child: {unknown_exclude}"
        raise TypeError(msg)
    if include is not None:
        unknown_include = include - available_fields
        if unknown_include:
            msg = f"{name}: include contains fields not present on parent or child: {unknown_include}"
            raise TypeError(msg)

    # Merge parent annotations + defaults into child namespace (same approach as _build_sti_child)
    # Use get_type_hints with include_extras=True to preserve Annotated metadata (e.g. UnitMeta),
    # since pydantic's field_info.annotation strips the Annotated wrapper.
    parent_relationships: set[str] = set(getattr(parent, "__relationships__", {}))

    parent_annotations: dict[str, Any] = {}
    original_hints = get_type_hints(parent, include_extras=True) if hasattr(parent, "__pydantic_fields__") else {}
    for field_name in parent.__pydantic_fields__ if hasattr(parent, "__pydantic_fields__") else ():
        if field_name in parent_relationships:
            continue  # response models don't inherit relationships
        if field_name in original_hints:
            parent_annotations[field_name] = original_hints[field_name]

    merged_annotations = {**parent_annotations, **child_annotations}

    # Copy parent defaults for fields not overridden by child
    for field_name in parent_annotations:
        if field_name not in namespace and hasattr(parent, "__pydantic_fields__"):
            pfield = parent.__pydantic_fields__[field_name]
            if pfield.default is not PydanticUndefined:
                namespace[field_name] = pfield.default
            elif pfield.default_factory is not None:
                namespace[field_name] = PydanticField(default_factory=pfield.default_factory)

    # Apply include first (allowlist of parent fields; child-declared fields always pass).
    if include is not None:
        child_only = set(child_annotations)
        for field_name in list(merged_annotations):
            if field_name in child_only:
                continue
            if field_name not in include:
                merged_annotations.pop(field_name, None)
                namespace.pop(field_name, None)

    # Apply exclude: remove from annotations and defaults. Exclude wins when
    # both are passed for the same field.
    for field_name in exclude:
        merged_annotations.pop(field_name, None)
        namespace.pop(field_name, None)

    namespace["__annotations__"] = merged_annotations

    # Build on clean bases to avoid inheriting table machinery via MRO
    qualname = f"{namespace.get('__module__', '')}.{name}"
    _BUILDING.add(qualname)
    try:
        clean_bases = tuple(b for b in bases if not isinstance(b, SQLDataclassMeta)) or (object,)
        cls: Any = type.__new__(mcs, name, clean_bases, namespace)
        dc_cls: Any = pydantic_dataclass(
            cls, config=_DATACLASS_CONFIG, slots=True, kw_only=True, frozen=_resolve_frozen(parent, frozen=frozen)
        )
    finally:
        _BUILDING.discard(qualname)

    dc_cls.__sqldataclass_is_table__ = False
    dc_cls.__relationships__ = {}
    dc_cls.__non_column_fields__ = frozenset()

    def _from_parent(cls: Any, /, parent_instance: Any, **overrides: Any) -> Any:
        """Construct this response model from a parent (table=True) instance.

        Takes the parent's field values, keeps only the fields that exist
        on this child, and applies any keyword overrides.
        """
        own_fields = set(cls.__pydantic_fields__)
        data = {key: value for key, value in parent_instance.to_dict().items() if key in own_fields}
        data.update(overrides)
        return cls(**data)

    dc_cls.from_parent = classmethod(_from_parent)

    return dc_cls


class _MergedColumns:
    """Column accessor that checks the child table first, then ancestor tables.

    Allows ``Manager.c.name`` to resolve a column defined on any ancestor table.
    """

    __slots__ = ("_tables",)

    def __init__(self, child_table: Table, ancestor_tables: tuple[Table, ...]) -> None:
        # Order: child first, then ancestors from most-specific to root
        object.__setattr__(self, "_tables", (child_table.c, *(t.c for t in reversed(ancestor_tables))))

    def __getattr__(self, name: str) -> Column[Any]:
        for table_c in object.__getattribute__(self, "_tables"):
            try:
                return getattr(table_c, name)  # type: ignore[no-any-return]  # SA column accessor returns Column
            except AttributeError:
                continue
        raise AttributeError(name)

    def __getitem__(self, name: str) -> Column[Any]:
        for table_c in object.__getattribute__(self, "_tables"):
            try:
                return table_c[name]  # type: ignore[no-any-return]  # SA column accessor returns Column
            except KeyError:
                continue
        raise KeyError(name)


def _build_jti_child(  # noqa: PLR0912, PLR0913, PLR0915  # joined-table inheritance setup is inherently complex
    mcs: type,
    name: str,
    bases: tuple[type, ...],
    namespace: dict[str, Any],
    parent: Any,
    *,
    frozen: bool | None = None,
) -> Any:
    """Build a joined-table inheritance child class.

    The child:
    - Gets its own SA ``Table`` with only child-specific columns + a PK/FK to the parent
    - Inherits all parent fields at the Python (pydantic) level
    - Auto-JOINs the parent table on load
    - Cascading inserts: parent row first, then child row
    """
    # --- Extract table config ---
    tablename = namespace.pop("__tablename__", _default_tablename(name))
    table_args = namespace.pop("__table_args__", None)
    target_metadata = _find_metadata(bases)

    # --- Build ancestor chain (multi-level JTI) ---
    # If parent is itself a JTI child, extend its ancestor chain; otherwise start a new one.
    if getattr(parent, "__sqldataclass_is_jti_child__", False):
        ancestor_tables: tuple[Table, ...] = parent.__jti_ancestor_tables__ + (parent.__table__,)
    else:
        ancestor_tables = (parent.__table__,)
    root_table = ancestor_tables[0]

    # --- Validate root PK (single-column only) ---
    root_pk_cols = list(root_table.primary_key.columns)
    if len(root_pk_cols) != 1:
        msg = (
            f"Joined-table inheritance requires a single-column primary key on root "
            f"{root_table.name}, got {len(root_pk_cols)}"
        )
        raise TypeError(msg)
    pk_name: str = root_pk_cols[0].name
    parent_pk_col = list(parent.__table__.primary_key.columns)[0]

    # --- Identify parent and child field sets (all ancestors) ---
    parent_relationships: set[str] = set(getattr(parent, "__relationships__", {}))
    parent_non_column: set[str] = set(getattr(parent, "__non_column_fields__", ()))

    parent_annotations: dict[str, Any] = {}
    original_hints = get_type_hints(parent, include_extras=True) if hasattr(parent, "__pydantic_fields__") else {}
    parent_column_fields: set[str] = set()
    for field_name in parent.__pydantic_fields__ if hasattr(parent, "__pydantic_fields__") else ():
        if field_name in original_hints:
            parent_annotations[field_name] = original_hints[field_name]
        if field_name not in parent_relationships and field_name not in parent_non_column:
            parent_column_fields.add(field_name)

    child_annotations = namespace.get("__annotations__", {})

    # Detect child relationship and non-column fields
    child_relationship_fields: set[str] = set()
    child_non_column_fields: set[str] = set()
    for field_name in child_annotations:
        default_val = namespace.get(field_name)
        if _is_relationship(default_val):
            child_relationship_fields.add(field_name)
        elif isinstance(default_val, FieldInfo):
            sa_info = _get_sa_info(default_val)
            if sa_info is not None and not sa_info.column:
                child_non_column_fields.add(field_name)

    # --- Merge parent + child annotations ---
    merged_annotations = {**parent_annotations, **child_annotations}
    namespace["__annotations__"] = merged_annotations

    # Copy parent defaults for fields not overridden by child
    for field_name in parent_annotations:
        if field_name not in namespace and hasattr(parent, "__pydantic_fields__"):
            pfield = parent.__pydantic_fields__[field_name]
            if pfield.default is not PydanticUndefined:
                namespace[field_name] = pfield.default
            elif pfield.default_factory is not None:
                namespace[field_name] = PydanticField(default_factory=pfield.default_factory)

    # --- Build child SA Table (child-specific columns + PK/FK only) ---
    # Resolve type hints for column-only fields (skip relationships and non-column to
    # avoid forward-reference errors from unresolved relationship types like list[Report])
    column_annotations = {
        k: v
        for k, v in child_annotations.items()
        if k not in child_relationship_fields and k not in child_non_column_fields
    }
    temp_for_hints = type.__new__(type, name, (object,), {**namespace, "__annotations__": column_annotations})
    child_resolved = _type_hints_keeping_forward_refs(temp_for_hints)

    child_columns: list[Column[Any]] = []
    # PK/FK column referencing parent PK
    child_columns.append(
        Column(
            pk_name, type(parent_pk_col.type)(), ForeignKey(f"{parent.__table__.fullname}.{pk_name}"), primary_key=True
        )
    )
    # Child-specific data columns
    for field_name, type_hint in child_resolved.items():
        if field_name == pk_name:
            continue  # PK already added as FK
        default_val = namespace.get(field_name)
        sa_info = _get_sa_info(default_val) if isinstance(default_val, FieldInfo) else None
        child_columns.append(_build_sa_column(field_name, type_hint, sa_info))

    # Handle __table_args__
    extra_args: tuple[Any, ...] = ()
    table_kwargs: dict[str, Any] = {}
    if table_args is not None:
        if isinstance(table_args, dict):
            table_kwargs = table_args
        elif isinstance(table_args, tuple):
            if table_args and isinstance(table_args[-1], dict):
                extra_args = table_args[:-1]
                table_kwargs = table_args[-1]
            else:
                extra_args = table_args

    child_table = Table(tablename, target_metadata, *child_columns, *extra_args, **table_kwargs)

    # --- Resolve child relationships ---
    resolved_rels: dict[str, _ResolvedRelationship] = {}
    if child_relationship_fields:
        temp_merged = type.__new__(type, name, (object,), {**namespace, "__annotations__": merged_annotations})
        merged_resolved = _type_hints_keeping_forward_refs(temp_merged)
        resolved_rels = _resolve_relationships(temp_merged, merged_resolved, namespace, source_table=child_table)

    # --- Build pydantic dataclass ---
    clean_bases = tuple(b for b in bases if not isinstance(b, SQLDataclassMeta)) or (object,)
    cls: Any = type.__new__(mcs, name, clean_bases, namespace)
    dc_cls: Any = pydantic_dataclass(
        cls, config=_DATACLASS_CONFIG, slots=True, kw_only=True, frozen=_resolve_frozen(parent, frozen=frozen)
    )

    # --- Attach metadata ---
    dc_cls.__table__ = child_table
    dc_cls.__tablename__ = tablename
    dc_cls.__sqldataclass_is_table__ = True
    dc_cls.__sqldataclass_is_jti_child__ = True
    dc_cls.__jti_parent__ = parent
    dc_cls.__jti_parent_table__ = parent.__table__
    dc_cls.__jti_ancestor_tables__ = ancestor_tables
    dc_cls.__jti_parent_fields__ = frozenset(parent_column_fields)
    dc_cls.__relationships__ = {**getattr(parent, "__relationships__", {}), **resolved_rels}
    dc_cls.__non_column_fields__ = frozenset(child_non_column_fields | parent_non_column)
    dc_cls.metadata = target_metadata
    dc_cls.c = _MergedColumns(child_table, ancestor_tables)

    dc_cls.__table_col_names__ = frozenset(
        column.name for table in (*ancestor_tables, child_table) for column in table.columns
    )

    _attach_convenience_methods(dc_cls)
    _MODEL_REGISTRY[child_table.fullname] = dc_cls

    return dc_cls


def _find_metadata(bases: tuple[type, ...]) -> MetaData:
    """Walk bases to find the SQLDataclass.metadata instance."""
    for base in bases:
        meta = getattr(base, "metadata", None)
        if isinstance(meta, MetaData):
            return meta
    return MetaData()


def _build_sqldataclass(  # noqa: PLR0913, PLR0915  # metaclass builder is inherently complex
    mcs: type,
    name: str,
    bases: tuple[type, ...],
    namespace: dict[str, Any],
    *,
    table: bool,
    versioned: bool = False,
    frozen: bool = False,
    **kwargs: Any,
) -> Any:
    """Core logic for building a SQLDataclass (called from metaclass __new__)."""
    annotations = namespace.get("__annotations__", {})
    tablename = namespace.pop("__tablename__", _default_tablename(name))
    table_args = namespace.pop("__table_args__", None)
    target_metadata = _find_metadata(bases)

    relationship_fields, non_column_fields, server_managed_fields = _classify_fields(annotations, namespace)
    resolved_rels: dict[str, _ResolvedRelationship] = {}

    # Build SA table before pydantic transforms the class
    sa_table: Table | None = None
    if table:
        # Resolve type hints using a temporary class (needed for forward refs)
        temp_for_hints = type.__new__(type, name, (object,), {**namespace, "__annotations__": annotations})
        resolved = _type_hints_keeping_forward_refs(temp_for_hints)

        # Auto-create implicit FK fields for many-to-one relationships
        _inject_implicit_fk_fields(resolved, namespace, annotations, relationship_fields)

        sa_table = _build_table(
            tablename,
            resolved,
            namespace,
            target_metadata,
            relationship_fields=relationship_fields,
            table_args=table_args,
        )

        # Resolve relationships (needs resolved type hints)
        resolved_rels = _resolve_relationships(temp_for_hints, resolved, namespace, source_table=sa_table)

    # Resolve the migration contextvar for versioned models. The class may
    # override SQLDataclass's built-in by declaring ``__migration_contextvar__`` at
    # class-body scope (alongside ``__tablename__``, ``__table_args__``);
    # otherwise SQLDataclass's ``__DO_MIGRATION__`` is used.
    migration_cv: ContextVar[bool] | None = None
    if versioned:
        override = namespace.get("__migration_contextvar__")
        migration_cv = override if override is not None else __DO_MIGRATION__
        if not isinstance(migration_cv, ContextVar):
            msg = f"{name}.__migration_contextvar__ must be a ContextVar[bool], got {type(migration_cv).__name__}"
            raise TypeError(msg)

        from pydantic_core import ArgsKwargs

        namespace["__validator_migration"] = _make_migration_validator(
            ArgsKwargs,
            migration_cv,
        )

    # Create the actual class via the metaclass (keeps SQLDataclass in bases)
    cls: Any = type.__new__(mcs, name, bases, namespace, **kwargs)

    # Apply pydantic dataclass with slots for memory efficiency
    config = _STI_CONFIG if namespace.get("__discriminator__") is not None else _DATACLASS_CONFIG
    dc_cls: Any = pydantic_dataclass(cls, config=config, slots=True, kw_only=True, frozen=frozen)

    # Attach SA table, relationships, non-column fields, and metadata
    dc_cls.__sqldataclass_is_table__ = table
    dc_cls.__versioned__ = bool(versioned)
    dc_cls.__migration_contextvar__ = migration_cv
    dc_cls.__relationships__ = resolved_rels
    dc_cls.__non_column_fields__ = frozenset(non_column_fields)
    if sa_table is not None:
        dc_cls.__table__ = sa_table
        dc_cls.__tablename__ = tablename
        dc_cls.metadata = target_metadata
        dc_cls.c = sa_table.c
        dc_cls.__table_col_names__ = frozenset(c.name for c in sa_table.columns)
        dc_cls.__server_managed_columns__ = frozenset(server_managed_fields)
        _attach_convenience_methods(dc_cls)
        # Register for forward reference resolution
        _MODEL_REGISTRY[sa_table.fullname] = dc_cls
    else:
        dc_cls.metadata = target_metadata

    # Versioned models: validate the version field exists and is correct
    if versioned:
        vf_name = version_field_name_for(name)
        # Check the field exists in annotations
        all_fields = {f.name for f in dc_fields(dc_cls)}
        if vf_name not in all_fields:
            msg = f"Versioned model {name} requires a field '{vf_name}: int = <VERSION_NUM>'"
            raise AttributeError(msg)
        # Check it has an int default
        for f in dc_fields(dc_cls):
            if f.name == vf_name:
                default = f.default
                if isinstance(default, FieldInfo):
                    default = default.default
                if not isinstance(default, int):
                    msg = f"Version field '{vf_name}' must have an int default, got {type(default).__name__}"
                    raise AttributeError(msg)
                break

    return dc_cls


# ---------------------------------------------------------------------------
# Engine binding
# ---------------------------------------------------------------------------

_BOUND_ENGINE: Engine | None = None


def _get_engine(cls: Any) -> Engine:
    """Get the bound engine, or raise if not bound."""
    engine = getattr(cls, "__sqldataclass_engine__", None) or _BOUND_ENGINE
    if engine is None:
        msg = "No connection provided and no engine bound. Either pass conn= or call SQLDataclass.bind(engine) first."
        raise RuntimeError(msg)
    return engine


# ---------------------------------------------------------------------------
# Convenience methods (attached to table classes)
# ---------------------------------------------------------------------------


def _polymorphic_load(conn: Connection, query: Any, cls: type[_T], *, stream: bool = False) -> list[_T]:
    """Load rows, constructing the correct STI subtype for each row if applicable."""
    sti_registry = getattr(cls, "__sqldataclass_sti_registry__", None)
    sti_column = getattr(cls, "__sqldataclass_sti_column__", None)

    if sti_registry is None or sti_column is None:
        # No STI — just construct cls for every row
        return _load_all(conn, query, cls, stream=stream)

    # Polymorphic: pick the right subtype per row
    with _execute_load(conn, query, stream=stream) as result:
        keys = tuple(result.keys())
        sti_position = keys.index(sti_column) if sti_column in keys else None
        target_classes: set[type] = {cls, *sti_registry.values()}
        builders = {target_cls: _row_builder(target_cls, keys) for target_cls in target_classes}
        results: list[_T] = []
        for row in result:
            target_cls = cls if sti_position is None else sti_registry.get(row[sti_position], cls)
            results.append(builders[target_cls](row))
    return results


def _single_table_class(cls: Any, row: Mapping[str, Any]) -> Any:
    """The single-table subtype of *cls* that *row* is stored as; *cls* for its own or an unknown discriminator."""
    registry = getattr(cls, "__sqldataclass_sti_registry__", None)
    if registry is None:
        return cls
    return registry.get(row.get(cls.__sqldataclass_sti_column__), cls)


def _apply_discriminator_filter(klass: Any, where: Any) -> Any:
    """If klass is an inherited subtype, prepend the discriminator filter."""
    if not getattr(klass, "__sqldataclass_inherit__", False):
        return where
    col_name = klass.__sqldataclass_discriminator_column__
    col_val = klass.__sqldataclass_discriminator_value__
    disc_filter = klass.__table__.c[col_name] == col_val
    if where is not None:
        return disc_filter & where
    return disc_filter


def _apply_default_where(klass: Any, where: Any, apply: bool) -> Any:  # noqa: FBT001  # bool flag is the opt-out switch
    """If ``klass.__default_where__`` is set and ``apply`` is True, AND it into ``where``.

    ``__default_where__`` may be a callable returning a SA expression (recommended,
    so the expression is built lazily after ``__table__`` is constructed) or a
    plain SA expression.
    """
    if not apply:
        return where
    default = getattr(klass, "__default_where__", None)
    if default is None:
        return where
    expr = default() if callable(default) else default
    if where is not None:
        return expr & where
    return expr


def _insert_values(instance: Any) -> dict[str, Any]:
    """Column values every insert path writes for *instance*, with the STI discriminator set."""
    klass = type(instance)
    values = _flatten_for_table(instance)
    if getattr(klass, "__sqldataclass_inherit__", False):
        values[klass.__sqldataclass_discriminator_column__] = klass.__sqldataclass_discriminator_value__
    return values


def _insert_relationships(instance: Any, conn: Connection) -> None:
    """Cascade-insert many-to-one and polymorphic-FK relationships before the parent INSERT.

    For each many-to-one relationship field that holds a non-None value whose
    PK is not yet set, insert the related object; then copy the column the
    relationship's FK references into that FK column on the parent instance. Polymorphic-FK relationships use the
    instance's discriminator to choose which local FK column to populate; the
    other FK columns in the polymorphic_fks mapping are nulled out.
    """
    _insert_relationships_of_type(type(instance), [instance], conn)


def _insert_relationships_of_type(object_type: Any, objects: Sequence[Any], conn: Connection) -> None:
    """Run ``_insert_relationships`` for *objects*, all of *object_type*, finding each foreign key once."""
    for rel in getattr(object_type, "__relationships__", {}).values():
        if rel.kind == "many_to_one":
            _insert_many_to_one_relationship(objects, rel, conn)
        elif rel.kind == "polymorphic_fk":
            for instance in objects:
                _insert_polymorphic_fk_relationship(instance, rel, conn)


def _has_unset_primary_key(instance: Any) -> bool:
    """Whether *instance* is a table model with a single-column primary key that has no value yet."""
    target_table = getattr(type(instance), "__table__", None)
    if target_table is None:
        return False
    primary_key_columns = list(target_table.primary_key.columns)
    return len(primary_key_columns) == 1 and getattr(instance, primary_key_columns[0].name, None) is None


def _insert_many_relationships(klass: Any, objects: Sequence[Any], conn: Connection) -> None:
    """Cascade many-to-one and polymorphic-FK targets for a bulk insert, then set every object's foreign keys.

    Targets without a primary key are inserted once each, in one ``insert_many(returning=True)`` per target
    class, so their keys are known; the objects themselves stay on the fast path.
    """
    relationships = [
        relationship
        for relationship in getattr(klass, "__relationships__", {}).values()
        if relationship.kind in ("many_to_one", "polymorphic_fk")
    ]
    if not relationships:
        return
    unset_targets_by_class: dict[Any, dict[int, Any]] = {}
    for relationship in relationships:
        for domain_object in objects:
            target = getattr(domain_object, relationship.field_name, None)
            if target is not None and _has_unset_primary_key(target):
                unset_targets_by_class.setdefault(type(target), {})[id(target)] = target
    for target_class, targets in unset_targets_by_class.items():
        target_class.insert_many(conn, objects=list(targets.values()), returning=True)
    objects_by_type: dict[Any, list[Any]] = {}
    for domain_object in objects:
        objects_by_type.setdefault(type(domain_object), []).append(domain_object)
    for object_type, objects_of_type in objects_by_type.items():
        _insert_relationships_of_type(object_type, objects_of_type, conn)


def _insert_many_to_one_relationship(objects: Sequence[Any], rel: _ResolvedRelationship, conn: Connection) -> None:
    """Insert the unsaved targets of *rel* and copy the column its foreign key references into each object."""
    _ensure_resolved(rel)
    target_table = getattr(rel.target_types[0], "__table__", None)
    if target_table is None:
        return
    foreign_key = _scalar_relationship_foreign_key(rel.source_table, target_table, rel)
    if foreign_key is None:
        return
    for instance in objects:
        related = getattr(instance, rel.field_name, None)
        if related is None:
            continue
        if _has_unset_primary_key(related):
            related.insert(conn)
        object.__setattr__(instance, foreign_key.parent.name, getattr(related, foreign_key.column.name))


def _insert_polymorphic_fk_relationship(
    instance: Any,
    rel: _ResolvedRelationship,
    conn: Connection,
) -> None:
    """Insert/link the polymorphic-FK relationship for *instance*.

    Routes the related object's PK into the local FK column matching the
    instance's discriminator value, and nulls every other local FK in the
    polymorphic_fks mapping. Raises ``ValueError`` if the relationship value's
    type doesn't match the discriminator (typed mismatch is always a caller bug).
    """
    assert rel.polymorphic_fks is not None  # kind invariant
    assert rel.discriminator is not None  # kind invariant

    disc_value = getattr(instance, rel.discriminator, None)
    related = getattr(instance, rel.field_name, None)

    if related is None:
        # No variant attached — leave the FK columns as the caller set them.
        return

    # Variant attached — null the inactive FKs, then populate the active one.
    fk_columns = {local_fk for (local_fk, _) in rel.polymorphic_fks.values()}
    for local_fk in fk_columns:
        object.__setattr__(instance, local_fk, None)

    entry = rel.polymorphic_fks.get(disc_value)
    if entry is None:
        msg = (
            f"{type(instance).__name__}.{rel.field_name}: discriminator "
            f"{rel.discriminator}={disc_value!r} has no entry in polymorphic_fks. "
            f"Known values: {sorted(map(repr, rel.polymorphic_fks))}."
        )
        raise ValueError(msg)
    local_fk_name, target_cls = entry
    if not isinstance(related, target_cls):
        msg = (
            f"{type(instance).__name__}.{rel.field_name}: discriminator "
            f"{rel.discriminator}={disc_value!r} expects {target_cls.__name__}, "
            f"got {type(related).__name__}."
        )
        raise ValueError(msg)

    target_table = type(related).__table__
    pk_cols = [col.name for col in target_table.primary_key.columns]
    if len(pk_cols) != 1:
        return  # composite PKs unsupported
    pk_name = pk_cols[0]
    pk_value = getattr(related, pk_name, None)
    if pk_value is None:
        related.insert(conn)
        pk_value = getattr(related, pk_name)
    object.__setattr__(instance, local_fk_name, pk_value)


def _server_default_columns(sa_table: Table) -> frozenset[str]:
    """Return column names with server defaults or autoincrement — None values should be omitted from INSERT."""
    return frozenset(
        col.name
        for col in sa_table.columns
        if col.server_default is not None or (col.primary_key and col.autoincrement is not False)
    )


def _jti_insert_many(klass: Any, objects: Sequence[Any], conn: Connection) -> None:
    """Insert JTI children through the ancestor chain, root first; ``insert()`` passes one object.

    Per table, None is left out for server-default columns (the database fills them), and each run of rows
    with the same columns goes into one ``INSERT ... RETURNING`` that propagates PKs to the next level.
    """
    child_table: Table = klass.__table__
    ancestor_tables: tuple[Table, ...] = klass.__jti_ancestor_tables__
    all_tables = (*ancestor_tables, child_table)
    pk_name: str = list(ancestor_tables[0].primary_key.columns)[0].name
    excluded = set(klass.__relationships__) | set(klass.__non_column_fields__)
    pydantic_fields = klass.__pydantic_fields__

    # Build raw dicts once
    raw_list = [{field_name: getattr(obj, field_name) for field_name in pydantic_fields} for obj in objects]

    # Bulk INSERT each table in order: root → ... → leaf
    for idx, table in enumerate(all_tables):
        value_columns = frozenset(c.name for c in table.columns) - excluded
        server_defaults = _server_default_columns(table)

        rows: list[dict[str, Any]] = []
        for obj, raw in zip(objects, raw_list, strict=True):
            row_data = {
                k: v for k, v in raw.items() if k in value_columns and (v is not None or k not in server_defaults)
            }
            if idx == 0:
                row_data.pop(pk_name, None) if row_data.get(pk_name) is None else None
            else:
                row_data[pk_name] = getattr(obj, pk_name)
            rows.append(row_data)

        statement = table.insert().returning(table)
        run_start = 0
        for _, run in groupby(rows, key=dict.keys):
            run_rows = list(run)
            result = conn.execute(statement, run_rows)
            run_objects = objects[run_start : run_start + len(run_rows)]
            for obj, returned_row in zip(run_objects, result.mappings(), strict=True):
                for key, value in returned_row.items():
                    if hasattr(obj, key):
                        object.__setattr__(obj, key, value)
            run_start += len(run_rows)


def _jti_update(klass: Any, values: dict[str, Any], conn: Connection, where: Any) -> int:
    """Update a JTI child: route fields to the correct table in the ancestor chain."""
    child_table: Table = klass.__table__
    ancestor_tables: tuple[Table, ...] = klass.__jti_ancestor_tables__
    all_tables = (*ancestor_tables, child_table)
    pk_name: str = list(ancestor_tables[0].primary_key.columns)[0].name

    # Build PK subquery joining all tables
    joined: Any = all_tables[0]
    for i in range(1, len(all_tables)):
        prev_pk = list(all_tables[i - 1].primary_key.columns)[0]
        curr_pk = list(all_tables[i].primary_key.columns)[0]
        joined = joined.join(all_tables[i], prev_pk == curr_pk)
    pk_subquery = sa_select(all_tables[0].c[pk_name]).select_from(joined)
    if where is not None:
        pk_subquery = pk_subquery.where(where)

    # Route values to the correct table and update
    rowcount = 0
    for table in all_tables:
        table_col_names = {c.name for c in table.columns}
        table_values = {k: v for k, v in values.items() if k in table_col_names}
        if table_values:
            stmt = sa_update(table).values(table_values).where(table.c[pk_name].in_(pk_subquery))
            rowcount = max(rowcount, conn.execute(stmt).rowcount)

    return rowcount


def _jti_delete(klass: Any, conn: Connection, where: Any) -> int:
    """Delete a JTI child: leaf first, root last (FK constraint order)."""
    child_table: Table = klass.__table__
    ancestor_tables: tuple[Table, ...] = klass.__jti_ancestor_tables__
    all_tables = (*ancestor_tables, child_table)
    pk_name: str = list(ancestor_tables[0].primary_key.columns)[0].name

    # Build joined query to find matching PKs
    joined: Any = all_tables[0]
    for i in range(1, len(all_tables)):
        prev_pk = list(all_tables[i - 1].primary_key.columns)[0]
        curr_pk = list(all_tables[i].primary_key.columns)[0]
        joined = joined.join(all_tables[i], prev_pk == curr_pk)
    find_query = sa_select(all_tables[0].c[pk_name]).select_from(joined)
    if where is not None:
        find_query = find_query.where(where)
    pk_values = [row[0] for row in conn.execute(find_query)]

    if not pk_values:
        return 0

    # Delete in reverse order: leaf → ... → root (respects FK constraints)
    for table in reversed(all_tables):
        for condition in _in_batches(table.c[pk_name], pk_values):
            conn.execute(sa_delete(table).where(condition))
    return len(pk_values)


def _primary_key_where(instance: Any) -> Any:
    """``WHERE`` clause that matches the row of *instance* by its primary key."""
    klass = type(instance)
    primary_key_columns = list(klass.__table__.primary_key.columns)
    if not primary_key_columns:
        msg = f"{klass.__name__} has no primary key, so a single row cannot be addressed"
        raise ValueError(msg)
    values = [getattr(instance, column.name) for column in primary_key_columns]
    if any(value is None for value in values):
        msg = f"{klass.__name__} instance has no primary key value; insert it first"
        raise ValueError(msg)
    return and_(*(column == value for column, value in zip(primary_key_columns, values, strict=True)))


def _attach_convenience_methods(cls: Any) -> None:  # noqa: PLR0915  # attaches many methods in one pass
    """Attach query/write convenience methods to a table class."""

    def _select(klass: Any, *, apply_default_where: bool = True) -> Any:
        """Build a ``SELECT`` for this table.

        If the class declares ``__default_where__``, the resulting select is
        pre-filtered. Pass ``apply_default_where=False`` to skip.
        """
        stmt = sa_select(klass.__table__)
        default = _apply_default_where(klass, None, apply_default_where)
        if default is not None:
            stmt = stmt.where(default)
        return stmt

    def _model_load_all(  # noqa: PLR0913  # mirrors query.load_all signature
        klass: Any,
        conn: Connection | None = None,
        *,
        where: Any = None,
        order_by: Any = None,
        limit: int | None = None,
        offset: int | None = None,
        apply_default_where: bool = True,
        stream: bool = False,
        relationships: AbstractSet[str] | None = None,
    ) -> list[Any]:
        """Load all matching rows as instances of this class.

        If *conn* is ``None``, auto-creates a connection from the bound engine.
        If the class declares ``__default_where__``, it is AND-combined with
        any caller-supplied ``where``. Set ``apply_default_where=False`` to skip.
        ``stream=True`` reads the main query through a server-side cursor on PostgreSQL.
        *relationships* names the relationship fields to load (``None``: all); the others keep their defaults.
        """
        selected_relationships = _selected_relationships(klass, relationships)
        where = _apply_discriminator_filter(klass, where)
        where = _apply_default_where(klass, where, apply_default_where)
        if conn is None:
            with _get_engine(klass).connect() as auto_conn:
                # Already-applied filters are baked into `where`; skip in recursive call.
                return _model_load_all(
                    klass,
                    auto_conn,
                    where=where,
                    order_by=order_by,
                    limit=limit,
                    offset=offset,
                    apply_default_where=False,
                    stream=stream,
                    relationships=relationships,
                )

        def _apply_pagination(q: Any) -> Any:
            if limit is not None:
                q = q.limit(limit)
            if offset is not None:
                q = q.offset(offset)
            return q

        is_jti = getattr(klass, "__sqldataclass_is_jti_child__", False)
        rels: dict[str, _ResolvedRelationship] = getattr(klass, "__relationships__", {})

        if is_jti:
            query = _apply_pagination(_build_jti_query(klass, where=where, order_by=order_by))
            results = _load_all(conn, query, klass, stream=stream)
        elif _has_join_relationships(rels):
            query = _apply_pagination(
                _build_joined_query(klass, selected_relationships, where=where, order_by=order_by)
            )
            with _execute_load(conn, query, stream=stream) as result:
                columns = _PrefixedColumns(result.keys())
                targets_by_class: dict[type, dict[Any, Any]] = {}
                results = [
                    _hydrate_row(klass, row, columns, targets_by_class, selected_relationships) for row in result
                ]
        elif rels:
            query = sa_select(klass.__table__)
            if where is not None:
                query = query.where(where)
            if order_by is not None:
                query = query.order_by(*order_by) if isinstance(order_by, list | tuple) else query.order_by(order_by)
            query = _apply_pagination(query)
            results = _polymorphic_load(conn, query, klass, stream=stream)
        else:
            query = sa_select(klass.__table__)
            if where is not None:
                query = query.where(where)
            if order_by is not None:
                query = query.order_by(*order_by) if isinstance(order_by, list | tuple) else query.order_by(order_by)
            query = _apply_pagination(query)
            return _polymorphic_load(conn, query, klass, stream=stream)

        _populate_collections(results, conn, selected_relationships)
        _populate_scalar_chains(results, conn, relationships=selected_relationships)
        return results

    def _model_load_one(  # noqa: PLR0911  # JTI + default-where add return paths
        klass: Any,
        conn: Connection | None = None,
        where: Any = None,
        apply_default_where: bool = True,  # noqa: FBT001, FBT002  # opt-out switch for __default_where__
        *,
        relationships: AbstractSet[str] | None = None,
    ) -> Any | None:
        """Load a single row, or ``None`` if not found.

        Applies ``__default_where__`` if declared. Pass
        ``apply_default_where=False`` to skip.
        *relationships* names the relationship fields to load (``None``: all); the others keep their defaults.
        """
        selected_relationships = _selected_relationships(klass, relationships)
        where = _apply_discriminator_filter(klass, where)
        where = _apply_default_where(klass, where, apply_default_where)
        if conn is None:
            with _get_engine(klass).connect() as auto_conn:
                return _model_load_one(
                    klass,
                    auto_conn,
                    where=where,
                    apply_default_where=False,
                    relationships=relationships,
                )

        is_jti = getattr(klass, "__sqldataclass_is_jti_child__", False)
        rels: dict[str, _ResolvedRelationship] = getattr(klass, "__relationships__", {})

        if is_jti:
            query = _build_jti_query(klass, where=where)
            flat_row = _fetch_one(conn, query)
            if flat_row is None:
                return None
            result = _fast_construct(klass, flat_row)
        elif _has_join_relationships(rels):
            query = _build_joined_query(klass, selected_relationships, where=where)
            joined_result = conn.execute(query)
            columns = _PrefixedColumns(joined_result.keys())
            row = joined_result.one_or_none()
            if row is None:
                return None
            result = _hydrate_row(klass, row, columns, {}, selected_relationships)
        elif rels:
            query = sa_select(klass.__table__)
            if where is not None:
                query = query.where(where)
            flat_row = _fetch_one(conn, query)
            if flat_row is None:
                return None
            result = _fast_construct(_single_table_class(klass, flat_row), flat_row)
        else:
            query = sa_select(klass.__table__)
            if where is not None:
                query = query.where(where)
            flat_row = _fetch_one(conn, query)
            if flat_row is None:
                return None
            return _fast_construct(_single_table_class(klass, flat_row), flat_row)

        _populate_collections([result], conn, selected_relationships)
        _populate_scalar_chains([result], conn, relationships=selected_relationships)
        return result

    def _model_insert_many(
        klass: Any,
        conn: Connection | None = None,
        objects: Sequence[Any] | None = None,
        *,
        returning: bool = False,
    ) -> None:
        """Bulk-insert multiple instances.

        ``returning=True`` sets generated values (primary keys, server defaults) on the instances; it costs
        about 2.5x the insert time on PostgreSQL, so it is opt-in. Joined-table children always get them.
        """
        if objects is None:
            objects = []
        if not objects:
            return
        if conn is None:
            with _get_engine(klass).begin() as auto_conn:
                _model_insert_many(klass, auto_conn, objects=objects, returning=returning)
                return
        _insert_many_relationships(klass, objects, conn)
        if getattr(klass, "__sqldataclass_is_jti_child__", False):
            _jti_insert_many(klass, objects, conn)
            return
        rows = [_insert_values(obj) for obj in objects]
        if returning:
            _insert_many_returning(conn, klass, objects, rows)
        else:
            _insert_many(conn, klass, rows)

    def _model_insert(self: Any, conn: Connection | None = None) -> None:
        """Insert this instance into the database.

        Cascades: many-to-one relationship values that have no PK are inserted
        first, and their generated PK is copied into the FK column.

        Uses RETURNING to populate DB-generated fields (e.g. autoincrement id,
        server defaults) on the instance in place.
        """
        if conn is None:
            with _get_engine(type(self)).begin() as auto_conn:
                _model_insert(self, auto_conn)
                return
        _insert_relationships(self, conn)

        if getattr(type(self), "__sqldataclass_is_jti_child__", False):
            _jti_insert_many(type(self), [self], conn)
            return

        flat = _insert_values(self)
        target_table = type(self).__table__
        result = conn.execute(target_table.insert().values(flat).returning(target_table))
        row = result.mappings().fetchone()
        if row:
            for key, value in row.items():
                if hasattr(self, key):
                    object.__setattr__(self, key, value)

    def _model_upsert(self: Any, conn: Connection | None = None, *, index_elements: list[str]) -> None:
        """Upsert (PostgreSQL ON CONFLICT) this instance.

        Uses RETURNING to populate DB-generated fields on the instance in place.
        """
        if getattr(type(self), "__sqldataclass_is_jti_child__", False):
            msg = "upsert() is not supported on joined-table inheritance children. Use insert() or update() instead."
            raise NotImplementedError(msg)
        if conn is None:
            with _get_engine(type(self)).begin() as auto_conn:
                _model_upsert(self, auto_conn, index_elements=index_elements)
                return
        flat = _insert_values(self)
        _upsert_row_returning(conn, type(self), self, flat, index_elements=index_elements)

    def _model_insert_if_absent(
        self: Any,
        conn: Connection | None = None,
        *,
        conflict_columns: list[str],
    ) -> bool:
        """``INSERT ... ON CONFLICT DO NOTHING`` for this instance.

        Returns ``True`` if a row was inserted (and DB-generated columns are
        hydrated on the instance via RETURNING), ``False`` if a row matching
        *conflict_columns* already existed and the insert was suppressed.

        Cascades many-to-one relationship inserts the same way ``insert()``
        does. Not supported on joined-table inheritance children.
        """
        if getattr(type(self), "__sqldataclass_is_jti_child__", False):
            msg = (
                "insert_if_absent() is not supported on joined-table "
                "inheritance children. Use insert() or update() instead."
            )
            raise NotImplementedError(msg)
        if conn is None:
            with _get_engine(type(self)).begin() as auto_conn:
                return _model_insert_if_absent(
                    self,
                    auto_conn,
                    conflict_columns=conflict_columns,
                )
        _insert_relationships(self, conn)
        flat = _insert_values(self)
        return _insert_if_absent_returning(
            conn,
            type(self),
            self,
            flat,
            conflict_columns=conflict_columns,
        )

    def _model_update(
        klass: Any,
        values: dict[str, Any],
        conn: Connection | None = None,
        where: Any = None,
        apply_default_where: bool = True,  # noqa: FBT001, FBT002  # opt-out switch for __default_where__
    ) -> int:
        """Update rows matching *where* with *values*. Returns number of rows updated.

        Applies ``__default_where__`` if declared. Pass
        ``apply_default_where=False`` to update across the default filter.

        Raises ``ValueError`` if *values* contains a column declared
        ``server_managed=True`` — those columns are DB-owned (e.g. via a
        BEFORE INSERT/UPDATE trigger) and must not be written from Python.
        """
        server_managed: frozenset[str] = getattr(
            klass,
            "__server_managed_columns__",
            frozenset(),
        )
        if server_managed:
            attempted = set(values) & server_managed
            if attempted:
                msg = (
                    f"{klass.__name__}.update() refused: columns "
                    f"{sorted(attempted)} are server_managed=True and "
                    "cannot be written from Python."
                )
                raise ValueError(msg)
        relationship_fields: set[str] = set(getattr(klass, "__relationships__", {}))
        if relationship_fields:
            attempted_rels = set(values) & relationship_fields
            if attempted_rels:
                msg = (
                    f"{klass.__name__}.update() does not support relationship "
                    f"keys (got {sorted(attempted_rels)}). Update the underlying "
                    "FK column(s) and discriminator (if any) directly, or fetch "
                    "an instance and reassign the relationship attribute followed "
                    "by insert/save."
                )
                raise ValueError(msg)
        where = _apply_discriminator_filter(klass, where)
        where = _apply_default_where(klass, where, apply_default_where)
        if conn is None:
            with _get_engine(klass).begin() as auto_conn:
                return _model_update(
                    klass,
                    values,
                    auto_conn,
                    where=where,
                    apply_default_where=False,
                )

        if getattr(klass, "__sqldataclass_is_jti_child__", False):
            return _jti_update(klass, values, conn, where)

        stmt = sa_update(klass.__table__).values(values)
        if where is not None:
            stmt = stmt.where(where)
        result = conn.execute(stmt)
        return result.rowcount

    def _model_delete(
        klass: Any,
        conn: Connection | None = None,
        where: Any = None,
        apply_default_where: bool = True,  # noqa: FBT001, FBT002  # opt-out switch for __default_where__
    ) -> int:
        """Delete rows matching *where*. Returns number of rows deleted.

        Applies ``__default_where__`` if declared. Pass
        ``apply_default_where=False`` to delete across the default filter.
        """
        where = _apply_discriminator_filter(klass, where)
        where = _apply_default_where(klass, where, apply_default_where)
        if conn is None:
            with _get_engine(klass).begin() as auto_conn:
                return _model_delete(
                    klass,
                    auto_conn,
                    where=where,
                    apply_default_where=False,
                )

        if getattr(klass, "__sqldataclass_is_jti_child__", False):
            return _jti_delete(klass, conn, where)

        stmt = sa_delete(klass.__table__)
        if where is not None:
            stmt = stmt.where(where)
        result = conn.execute(stmt)
        return result.rowcount

    def _model_update_row(self: Any, conn: Connection | None = None, *, fields: Iterable[str] | None = None) -> bool:
        """Write this instance's column values to its row, found by primary key.

        *fields* limits the update to those columns; by default every column
        except the primary key and ``server_managed`` columns is written.
        Returns ``False`` when no row has this primary key.
        """
        klass = type(self)
        where = _primary_key_where(self)
        primary_key_names = frozenset(column.name for column in klass.__table__.primary_key.columns)
        values = _flatten_for_table(self, exclude_keys=primary_key_names, strip_server_defaults=False)
        if fields is not None:
            requested = frozenset(fields)
            unknown = requested - values.keys()
            if unknown:
                msg = (
                    f"{klass.__name__}.update_row() cannot write {sorted(unknown)}: only non-key, "
                    "non-server-managed columns can be updated"
                )
                raise ValueError(msg)
            values = {name: values[name] for name in requested}
        return _model_update(klass, values, conn, where=where) > 0

    def _model_delete_row(self: Any, conn: Connection | None = None) -> bool:
        """Delete this instance's row, found by primary key. Returns ``False`` when no row has this key."""
        return _model_delete(type(self), conn, where=_primary_key_where(self)) > 0

    def _model_to_dict(self: Any, *, exclude_keys: frozenset[str] = frozenset()) -> dict[str, Any]:
        """Convert to a flat dict of all column fields, including None values."""
        return _flatten_for_table(self, exclude_keys=exclude_keys, strip_server_defaults=False)

    cls.select = classmethod(_select)
    cls.load_all = classmethod(_model_load_all)
    cls.load_one = classmethod(_model_load_one)
    cls.insert_many = classmethod(_model_insert_many)
    cls.update = classmethod(_model_update)
    cls.delete = classmethod(_model_delete)
    cls.insert = _model_insert
    cls.upsert = _model_upsert
    cls.insert_if_absent = _model_insert_if_absent
    cls.update_row = _model_update_row
    cls.delete_row = _model_delete_row
    cls.to_dict = _model_to_dict


# ---------------------------------------------------------------------------
# SQLDataclass base class
# ---------------------------------------------------------------------------


class SQLDataclass(metaclass=SQLDataclassMeta):
    """Base class for SQLDataclass models.

    Subclass with ``table=True`` to create a database-backed model::

        class Hero(SQLDataclass, table=True):
            id: int | None = Field(default=None, primary_key=True)
            name: str

    Subclass without ``table=True`` for pure data models (API schemas)::

        class HeroCreate(SQLDataclass):
            name: str

    Relationships are declared with ``Relationship()``::

        class Hero(SQLDataclass, table=True):
            team_id: int = Field(foreign_key="team.id")
            team: Team | None = Relationship()
    """

    __slots__ = ()

    metadata: ClassVar[MetaData]

    @classmethod
    def load(cls, data: dict[str, Any]) -> Self:
        """Create an instance from a dict (e.g. JSON-deserialized data).

        For versioned models, this triggers migration if the data has an
        older schema version (or no version key at all). The contextvar
        toggled here is the one bound at class-construction time
        (``cls.__migration_contextvar__``) — either SQLDataclass's built-in
        ``__DO_MIGRATION__`` or a user-supplied ``ContextVar[bool]``.
        """
        migration_cv: ContextVar[bool] | None = getattr(cls, "__migration_contextvar__", None)
        if migration_cv is not None:
            token = migration_cv.set(True)
            try:
                return cls(**data)
            finally:
                migration_cv.reset(token)
        return cls(**data)

    def dump(self) -> dict[str, Any]:
        """Serialize to a dict suitable for JSON.

        Excludes relationship fields and ``column=False`` fields — *except*
        the version field on versioned models, which is always preserved so
        a dump/load round-trip can correctly identify the schema version
        (and skip migration when the data is already current).

        Subclassing note:
            SQLDataclass uses pydantic dataclasses with ``slots=True``, which
            (per CPython issue #96249) is incompatible with ``super()``.
            If you override ``dump()`` and need to call the base implementation,
            invoke it explicitly: ``SQLDataclass.dump(self)`` — not
            ``super().dump()`` (which raises ``TypeError: __class__ set to ...``
            at class construction time).
        """
        cls = type(self)
        non_col: frozenset[str] = getattr(cls, "__non_column_fields__", frozenset())
        rel_keys: set[str] = set(getattr(cls, "__relationships__", {}))
        exclude = non_col | rel_keys
        if getattr(cls, "__versioned__", False):
            # Keep the version field in the dump so round-tripping versioned
            # blobs preserves the schema version explicitly. do_migration
            # treats a missing version as "oldest" and runs the full chain;
            # without this carve-out, fresh dumps would be misclassified.
            exclude = exclude - {cls.get_version_field_name()}
        result: dict[str, Any] = TypeAdapter(cls).dump_python(
            self,
            warnings="error",
            mode="json",
            by_alias=True,
        )
        if exclude:
            for key in exclude:
                result.pop(key, None)
        return result

    def clone(self, *, deep: bool = False) -> Self:
        """Create a copy of this instance via dump + reload (the load path, so ``init=False`` values are kept)."""
        data = TypeAdapter(type(self)).dump_python(self, by_alias=True)
        new: Self = _fast_construct(type(self), data)
        return deepcopy(new) if deep else new

    @staticmethod
    def validate_private_field(annotation: Any, value: Any) -> Any:
        """Validate a value against a type annotation using pydantic."""
        return TypeAdapter(annotation).validate_python(value)

    @classmethod
    @lru_cache
    def model_field_names(cls) -> frozenset[str]:
        """Return all field names (using aliases where defined)."""
        result: set[str] = set()
        for field in dc_fields(cls):
            if isinstance(field.default, FieldInfo) and field.default.alias is not None:
                result.add(field.default.alias)
            else:
                result.add(field.name)
        return frozenset(result)

    @classmethod
    @lru_cache
    def data_fields(cls) -> frozenset[str]:
        """Return field names suitable for data operations.

        For versioned models, excludes ``_VERSION`` fields.
        """
        names = cls.model_field_names()
        if getattr(cls, "__versioned__", False):
            return frozenset(n for n in names if not n.endswith("_VERSION"))
        return names

    @classmethod
    def migrate(cls, obj: dict[str, Any]) -> dict[str, Any]:
        """Override in versioned subclasses to transform old data.

        Only called when ``load()`` detects an older schema version.
        """
        return obj

    @classmethod
    @lru_cache
    def get_version_field_name(cls) -> str:
        """Return the auto-generated version field name for this class."""
        return version_field_name_for(cls.__name__)

    @classmethod
    @lru_cache
    def get_schema_version(cls) -> int:
        """Return the current schema version (the field's default value)."""
        vf = cls.get_version_field_name()
        for f in dc_fields(cls):
            if f.name == vf:
                default = f.default
                if isinstance(default, FieldInfo):
                    result: int = default.default
                    return result
                return int(default)  # type: ignore[arg-type]  # default is numeric at runtime after branch check
        msg = f"Version field '{vf}' not found on {cls.__name__}"
        raise AttributeError(msg)

    @classmethod
    def outdated(cls, obj: dict[str, Any]) -> bool:
        """Return True if the dict has an older schema version."""
        schema_ver = cls.get_schema_version()
        current: int = obj.get(cls.get_version_field_name(), 1)
        return current < schema_ver

    @classmethod
    def bind(cls, engine: Engine) -> None:
        """Bind an engine so ``conn`` becomes optional on all methods.

        Global binding (all models)::

            SQLDataclass.bind(engine)

        Per-model binding (overrides global)::

            Hero.bind(hero_engine)
            Team.bind(team_engine)

        Per-model engines take priority over the global engine.
        """
        if cls is SQLDataclass or cls.__name__ == "SQLDataclass":
            global _BOUND_ENGINE  # noqa: PLW0603  # module-level engine is the intended bind target
            _BOUND_ENGINE = engine
        else:
            cls.__sqldataclass_engine__ = engine  # type: ignore[attr-defined]  # per-model engine stored dynamically

    if TYPE_CHECKING:
        __table__: ClassVar[Table]
        __tablename__: ClassVar[str]
        __sqldataclass_is_table__: ClassVar[bool]
        __relationships__: ClassVar[dict[str, _ResolvedRelationship]]
        c: ClassVar[Any]

        @classmethod
        def select(cls) -> Any: ...

        @classmethod
        def load_all(  # noqa: PLR0913  # mirrors the attached _model_load_all
            cls,
            conn: Connection | None = None,
            where: Any = None,
            order_by: Any = None,
            limit: int | None = None,
            offset: int | None = None,
            *,
            stream: bool = False,
            relationships: AbstractSet[str] | None = None,
        ) -> list[Self]: ...

        @classmethod
        def load_one(
            cls,
            conn: Connection | None = None,
            where: Any = None,
            *,
            relationships: AbstractSet[str] | None = None,
        ) -> Self | None: ...

        @classmethod
        def insert_many(
            cls, conn: Connection | None = None, objects: Sequence[Self] | None = None, *, returning: bool = False
        ) -> None: ...

        @classmethod
        def update(cls, values: dict[str, Any], conn: Connection | None = None, where: Any = None) -> int: ...

        @classmethod
        def delete(cls, conn: Connection | None = None, where: Any = None) -> int: ...

        def insert(self, conn: Connection | None = None) -> None: ...

        def upsert(self, conn: Connection | None = None, *, index_elements: list[str]) -> None: ...

        def insert_if_absent(self, conn: Connection | None = None, *, conflict_columns: list[str]) -> bool: ...

        def update_row(self, conn: Connection | None = None, *, fields: Iterable[str] | None = None) -> bool: ...

        def delete_row(self, conn: Connection | None = None) -> bool: ...

        def to_dict(self, *, exclude_keys: frozenset[str] = frozenset()) -> dict[str, Any]: ...

        @classmethod
        def from_parent(cls, parent_instance: Any, **overrides: Any) -> Self: ...
