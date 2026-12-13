"""Inheritance children keep their parent's field definitions and validators.

Single-table, joined-table and response-model children are rebuilt without their parent
in the MRO, so these tests pin that the parent's ``Field(...)`` settings, ``Annotated``
validators and validator methods are carried over explicitly.
"""

from typing import Annotated

import pytest
from pydantic import BeforeValidator, ValidationError, field_validator, model_validator

from sqldataclass import Field, SQLDataclass

Upper = Annotated[str, BeforeValidator(str.upper)]


class IdVehicle(SQLDataclass, table=True):
    __tablename__ = "id_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = Field(default="", max_length=10)
    code: Upper = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()

    @model_validator(mode="after")
    def reject_forbidden(self) -> "IdVehicle":
        if self.name == "forbidden":
            msg = "forbidden name"
            raise ValueError(msg)
        return self


class IdCar(IdVehicle):
    doors: int | None = None


class IdLongNameCar(IdVehicle):
    name: str = Field(default="", max_length=20)


class IdPerson(SQLDataclass, table=True):
    __tablename__ = "id_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(default="", max_length=10)
    nickname: str = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()

    @field_validator("nickname")
    @classmethod
    def lower_nickname(cls, nickname: str) -> str:
        return nickname.lower()

    @model_validator(mode="after")
    def reject_forbidden(self) -> "IdPerson":
        if self.name == "forbidden":
            msg = "forbidden name"
            raise ValueError(msg)
        return self


class IdEmployee(IdPerson, table=True):
    __tablename__ = "id_employees"
    salary: float = 0.0


class IdPersonPublic(IdPerson, exclude={"id", "nickname"}):
    pass


# --- Single-table children ---


def test_single_table_child_runs_the_parent_field_validator() -> None:
    """``strip_name`` is defined on IdVehicle; IdCar must strip too, as a subclass would."""
    # --- Act ---
    car = IdCar(name="  civic  ")

    # --- Assert ---
    assert car.name == "civic"


def test_single_table_child_runs_the_parent_model_validator() -> None:
    """``reject_forbidden`` is a model-level check of IdVehicle, so constructing IdCar with that name fails."""
    # --- Act / Assert ---
    with pytest.raises(ValidationError, match="forbidden name"):
        IdCar(name="forbidden")


def test_single_table_child_keeps_the_parent_field_settings() -> None:
    """``max_length=10`` and the uppercasing ``Annotated`` validator belong to the parent's fields."""
    # --- Act ---
    car = IdCar(code="abc")

    # --- Assert ---
    assert car.code == "ABC"
    with pytest.raises(ValidationError, match="at most 10 characters"):
        IdCar(name="much too long")


def test_child_redefinition_of_a_field_wins_over_the_parent() -> None:
    """IdLongNameCar redeclares ``name`` with ``max_length=20``, so the parent's limit of 10 no longer applies."""
    # --- Act ---
    car = IdLongNameCar(name="much too long")

    # --- Assert ---
    assert car.name == "much too long"


# --- Joined-table children ---


def test_joined_table_child_keeps_parent_validators_and_field_settings() -> None:
    """IdEmployee has its own table but the same fields as IdPerson, so it validates them the same way."""
    # --- Act ---
    employee = IdEmployee(name="  ada  ", nickname="ADA")

    # --- Assert ---
    assert employee.name == "ada"
    assert employee.nickname == "ada"
    with pytest.raises(ValidationError, match="at most 10 characters"):
        IdEmployee(name="much too long")
    with pytest.raises(ValidationError, match="forbidden name"):
        IdEmployee(name="forbidden")


# --- Response models ---


def test_response_model_keeps_validators_and_settings_of_its_fields() -> None:
    """IdPersonPublic still has ``name``, so its validator and ``max_length`` come along."""
    # --- Act ---
    person = IdPersonPublic(name="  ada  ")

    # --- Assert ---
    assert person.name == "ada"
    with pytest.raises(ValidationError, match="at most 10 characters"):
        IdPersonPublic(name="much too long")


def test_response_model_drops_validators_of_excluded_fields_and_model_validators() -> None:
    """``nickname`` is excluded and model validators may read excluded fields, so neither applies to the view."""
    # --- Act ---
    person = IdPersonPublic(name="forbidden")

    # --- Assert ---
    assert "lower_nickname" not in IdPersonPublic.__pydantic_decorators__.field_validators
    assert person.name == "forbidden"
