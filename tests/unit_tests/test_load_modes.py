"""Unit tests for loading: hydration with automatic conversion, and validation on load.

Hydration trusts the database like an ORM. Fields whose stored form differs from their
annotation are converted column-wise. Classes with validator methods or post-init hooks
validate on load automatically; ``validate_on_load`` overrides that in both directions.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Annotated, Any, Literal, NewType
from uuid import UUID

import pytest
from pydantic import BaseModel, BeforeValidator, field_validator, model_validator
from pydantic.fields import FieldInfo
from sqlalchemy import JSON, MetaData, String, Table, create_engine, insert
from sqlalchemy import Enum as SAEnum
from sqlalchemy.engine import Connection
from sqlalchemy.types import UserDefinedType

from sqldataclass import Field, Relationship, SQLDataclass, SQLModel
from sqldataclass.loading import CHUNK_SIZE, needs_conversion, validates_on_load
from sqldataclass.validators import FillValueIfNone


class Color(Enum):
    RED = "red"


class Address(BaseModel):
    city: str


Upper = Annotated[str, BeforeValidator(str.upper)]
Kilometers = NewType("Kilometers", float)


class LmHero(SQLDataclass, table=True):
    __tablename__ = "lm_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    nickname: Annotated[str | None, FillValueIfNone(default="unnamed")] = None
    color: Color = Field(default=Color.RED, sa_type=String)
    raw_color: Color = Field(default=Color.RED, sa_type=String, convert_on_load=False)
    code: Upper = ""
    address: Address | None = Field(default=None, sa_type=JSON)


_model_metadata = MetaData()


class LmModelHero(SQLModel, table=True):
    __tablename__ = "lm_model_heroes"
    metadata = _model_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    nickname: Annotated[str | None, FillValueIfNone(default="unnamed")] = None
    color: Color = Field(default=Color.RED, sa_type=String)
    raw_color: Color = Field(default=Color.RED, sa_type=String, convert_on_load=False)
    code: Upper = ""
    address: Address | None = Field(default=None, sa_type=JSON)
    tags: list[str] = Field(default_factory=list, column=False)


class LmStrippedHero(SQLDataclass, table=True):
    __tablename__ = "lm_stripped_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()


class LmStrippedModelHero(SQLModel, table=True):
    __tablename__ = "lm_stripped_model_heroes"
    metadata = _model_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""

    @model_validator(mode="after")
    def strip_name(self) -> "LmStrippedModelHero":
        self.name = self.name.strip()
        return self


class LmForcedHydrationHero(SQLDataclass, table=True, validate_on_load=False):
    __tablename__ = "lm_forced_hydration_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()


class LmVehicle(SQLDataclass, table=True, validate_on_load=True):
    __tablename__ = "lm_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""


class LmCar(LmVehicle):
    car_code: Upper = Field(default="", convert_on_load=False)


class LmTruck(LmVehicle, validate_on_load=False):
    truck_code: Upper = Field(default="", convert_on_load=False)


class LmValidatedModelHero(SQLModel, table=True, validate_on_load=True):
    __tablename__ = "lm_validated_model_heroes"
    metadata = _model_metadata
    id: int | None = Field(default=None, primary_key=True)
    raw_color: Color = Field(default=Color.RED, sa_type=String, convert_on_load=False)


class LmNormalData(SQLDataclass, table=True):
    __tablename__ = "lm_normal_data"
    id: int | None = Field(default=None, primary_key=True)
    participant_id: int = Field(foreign_key="lm_participants.id")
    behavior: Literal["normal"] = "normal"
    p_max: float = 0.0


class LmBatteryData(SQLDataclass, table=True):
    __tablename__ = "lm_battery_data"
    id: int | None = Field(default=None, primary_key=True)
    participant_id: int = Field(foreign_key="lm_participants.id")
    behavior: Literal["battery"] = "battery"
    capacity: float = 0.0


class LmParticipant(SQLDataclass, table=True):
    __tablename__ = "lm_participants"
    id: int | None = Field(default=None, primary_key=True)
    behavior: str = ""
    data: LmNormalData | LmBatteryData = Relationship(discriminator="behavior")


class LmRequiredExtra(SQLDataclass, table=True):
    __tablename__ = "lm_required_extra"
    id: int | None = Field(default=None, primary_key=True)
    computed: float = Field(column=False)


_STORED_ROW: dict[str, Any] = {
    "id": 1,
    "name": "  padded  ",
    "nickname": None,
    "color": "red",
    "raw_color": "red",
    "code": "abc",
    "address": {"city": "Aachen"},
}


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database; the engine is disposed afterwards."""
    engine = create_engine("sqlite:///:memory:")
    tables: list[Table] = [
        LmHero.__table__,
        LmStrippedHero.__table__,
        LmForcedHydrationHero.__table__,
        LmVehicle.__table__,
        LmRequiredExtra.__table__,
        LmParticipant.__table__,
        LmNormalData.__table__,
        LmBatteryData.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    _model_metadata.create_all(engine)
    try:
        with engine.connect() as conn:
            yield conn
    finally:
        engine.dispose()


def _load_stored_rows(model: Any, rows: list[dict[str, Any]]) -> list[Any]:
    with _connection() as conn:
        conn.execute(insert(model.__table__), rows)
        return list(model.load_all(conn))


# --- Automatic conversion during hydration ---


_HYDRATED_MODELS = (LmHero, LmModelHero)


def test_hydration_converts_fields_whose_stored_form_differs() -> None:
    """Enum-in-string, FillValueIfNone, a BeforeValidator type and a model in JSON reach their annotated form."""
    # --- Act ---
    heroes = [_load_stored_rows(model, [_STORED_ROW])[0] for model in _HYDRATED_MODELS]

    # --- Assert ---
    for hero in heroes:
        assert hero.color is Color.RED
        assert hero.nickname == "unnamed"
        assert hero.code == "ABC"
        assert hero.address == Address(city="Aachen")


def test_convert_on_load_false_keeps_the_stored_value() -> None:
    """``raw_color`` opts out of conversion, so the stored string arrives unchanged."""
    # --- Act ---
    heroes = [_load_stored_rows(model, [_STORED_ROW])[0] for model in _HYDRATED_MODELS]

    # --- Assert ---
    for hero in heroes:
        assert hero.raw_color == "red"
        assert not isinstance(hero.raw_color, Color)


def test_conversion_spans_several_chunks() -> None:
    """Columns are converted per chunk, so every row of a multi-chunk result must still get its own value."""
    # --- Arrange ---
    row_count = 2 * CHUNK_SIZE + 3
    rows = [{**_STORED_ROW, "id": index, "code": f"c{index}"} for index in range(row_count)]

    # --- Act ---
    loaded = [_load_stored_rows(model, rows) for model in _HYDRATED_MODELS]

    # --- Assert ---
    for heroes in loaded:
        assert [hero.code for hero in heroes] == [f"C{index}" for index in range(row_count)]
        assert all(hero.color is Color.RED for hero in heroes)


# --- Choosing between hydration and validation ---


def test_classes_with_validator_methods_validate_on_load_automatically() -> None:
    """A field or model validator cannot run per column, so such classes are validated and the name is stripped."""
    # --- Act ---
    models = (LmStrippedHero, LmStrippedModelHero)
    heroes = [_load_stored_rows(model, [{"id": 1, "name": "  padded  "}])[0] for model in models]

    # --- Assert ---
    assert [validates_on_load(model) for model in models] == [True, True]
    assert [hero.name for hero in heroes] == ["padded", "padded"]


def test_validate_on_load_false_forces_hydration_despite_validator_methods() -> None:
    """The explicit opt-out wins over automatic detection, so ``strip_name`` does not run on load."""
    # --- Act ---
    hero = _load_stored_rows(LmForcedHydrationHero, [{"id": 1, "name": "  padded  "}])[0]

    # --- Assert ---
    assert validates_on_load(LmForcedHydrationHero) is False
    assert hero.name == "  padded  "


def test_classes_without_hooks_hydrate() -> None:
    """Plain models, including SQLModel with its library migration validator, hydrate by default."""
    # --- Assert ---
    assert [validates_on_load(model) for model in _HYDRATED_MODELS] == [False, False]


def test_validate_on_load_true_validates_sqlmodel_rows() -> None:
    """Explicit validation converts every field, including one that opts out of hydration conversion."""
    # --- Act ---
    hero = _load_stored_rows(LmValidatedModelHero, [{"id": 1, "raw_color": "red"}])[0]

    # --- Assert ---
    assert validates_on_load(LmValidatedModelHero) is True
    assert hero.raw_color is Color.RED


def test_single_table_inheritance_children_inherit_or_override_the_load_mode() -> None:
    """LmCar inherits ``validate_on_load=True`` and uppercases its code; LmTruck opts out and keeps it as stored.

    The codes are declared on the children: single-table children currently lose the
    field definitions they inherit (see ``_build_sti_child``), including ``convert_on_load``.
    """
    # --- Arrange ---
    rows = [
        {"id": 1, "type": "lmcar", "car_code": "abc", "truck_code": None},
        {"id": 2, "type": "lmtruck", "car_code": None, "truck_code": "abc"},
    ]

    # --- Act ---
    with _connection() as conn:
        conn.execute(insert(LmVehicle.__table__), rows)
        car, truck = LmVehicle.load_all(conn, order_by=LmVehicle.c.id)

    # --- Assert ---
    assert type(car) is LmCar
    assert car.car_code == "ABC"
    assert type(truck) is LmTruck
    assert truck.truck_code == "abc"


# --- Which fields get a converter ---


def _field(annotation: Any, field_info: Any = None) -> FieldInfo:
    """A FieldInfo as pydantic builds it for ``name: annotation = field_info``."""
    return FieldInfo.from_annotated_attribute(annotation, field_info)


@pytest.mark.parametrize(
    "annotation",
    [int, float, str, bool, bytes, dict, datetime, date, Decimal, UUID, int | None, Literal["a", "b"], Kilometers]
    + [list[int], dict[str, object], dict[str, int]],
)
def test_natively_mapped_types_need_no_conversion(annotation: Any) -> None:
    """These arrive from their auto-mapped column already as the annotated type, so converting would be wasted work."""
    # --- Assert ---
    assert needs_conversion(_field(annotation)) is False


@pytest.mark.parametrize(
    "annotation",
    [Color, Color | None, Address, tuple[int, int], set[str], list[Address], dict[str, Address], Upper],
)
def test_types_outside_the_safe_set_need_conversion(annotation: Any) -> None:
    """Anything the column cannot return as is — enums, models, tuples, sets, validator types — is converted."""
    # --- Assert ---
    assert needs_conversion(_field(annotation)) is True


def test_value_constraints_need_no_conversion() -> None:
    """``gt=0`` only checks a value and never changes it, so trusted data needs no conversion."""
    # --- Assert ---
    assert needs_conversion(_field(int, Field(default=1, gt=0))) is False


def test_sa_type_matching_the_annotation_needs_no_conversion() -> None:
    """SQLAlchemy's ``Enum(Color)`` already returns ``Color`` members."""
    # --- Assert ---
    assert needs_conversion(_field(Color, Field(default=Color.RED, sa_type=SAEnum(Color)))) is False


def test_sa_type_returning_another_type_needs_conversion() -> None:
    """A ``String`` column returns ``str`` for a ``Color`` field, so the value must be converted."""
    # --- Assert ---
    assert needs_conversion(_field(Color, Field(default=Color.RED, sa_type=String))) is True


def test_sa_type_with_matching_container_but_unsafe_values_needs_conversion() -> None:
    """A JSON column returns ``dict`` for ``dict[str, Address]``, but its values are still plain dicts to convert."""
    # --- Assert ---
    assert needs_conversion(_field(dict[str, Address], Field(default_factory=dict, sa_type=JSON))) is True


class _OpaqueType(UserDefinedType[Any]):
    cache_ok = True

    def get_col_spec(self) -> str:
        return "OPAQUE"


def test_sa_type_with_unknown_python_type_needs_conversion() -> None:
    """A column type that cannot name its Python type (e.g. geometry) is converted to be safe."""
    # --- Assert ---
    assert needs_conversion(_field(bytes, Field(default=b"", sa_type=_OpaqueType()))) is True


def test_convert_on_load_overrides_the_automatic_decision() -> None:
    """An explicit ``convert_on_load`` wins in both directions."""
    # --- Assert ---
    assert needs_conversion(_field(Color, Field(default=Color.RED, convert_on_load=False))) is False
    assert needs_conversion(_field(int, Field(default=0, convert_on_load=True))) is True


# --- Hydrated objects ---


def test_hydrated_sqlmodel_is_a_working_basemodel_with_empty_fields_set() -> None:
    """Hydration sets pydantic's internal attributes; the empty fields set matches SQLAlchemy-backed SQLModel."""
    # --- Arrange ---
    hero = _load_stored_rows(LmModelHero, [_STORED_ROW])[0]
    fields_set_after_load = set(hero.model_fields_set)

    # --- Act ---
    copy = hero.model_copy(update={"name": "copy"})
    hero.name = "renamed"

    # --- Assert ---
    assert fields_set_after_load == set()
    assert copy.name == "copy"
    assert hero.name == "renamed"
    assert hero == hero.model_copy()


def test_hydration_fills_default_factory_for_fields_missing_from_the_row() -> None:
    """``tags`` has no column; hydration calls its ``default_factory`` so each object gets its own list."""
    # --- Act ---
    first, second = _load_stored_rows(LmModelHero, [_STORED_ROW, {**_STORED_ROW, "id": 2}])

    # --- Assert ---
    assert first.tags == []
    assert first.tags is not second.tags


def test_hydration_raises_for_required_field_missing_from_the_row() -> None:
    """``computed`` is required but not a column, so the row cannot supply it and loading fails immediately."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LmRequiredExtra.__table__), [{"id": 1}])

        # --- Act / Assert ---
        with pytest.raises(TypeError, match="required field 'computed'"):
            LmRequiredExtra.load_all(conn)


# --- Discriminated unions ---


def test_discriminated_union_loads_the_variant_named_by_the_discriminator() -> None:
    """``behavior="battery"`` selects LmBatteryData, which is hydrated from its joined columns."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LmParticipant.__table__), [{"id": 1, "behavior": "battery"}])
        battery_row = {"id": 7, "participant_id": 1, "behavior": "battery", "capacity": 13.5}
        conn.execute(insert(LmBatteryData.__table__), [battery_row])

        # --- Act ---
        participant = LmParticipant.load_one(conn, where=LmParticipant.c.id == 1)

    # --- Assert ---
    assert participant is not None
    assert type(participant.data) is LmBatteryData
    assert participant.data.capacity == 13.5


def test_discriminated_union_rejects_an_unknown_discriminator_value() -> None:
    """No variant is declared for "wind", so loading fails instead of putting None into the required union."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LmParticipant.__table__), [{"id": 1, "behavior": "wind"}])

        # --- Act / Assert ---
        with pytest.raises(ValueError, match="'wind' matches no variant"):
            LmParticipant.load_one(conn, where=LmParticipant.c.id == 1)
