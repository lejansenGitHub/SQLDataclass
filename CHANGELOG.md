# Changelog

All notable changes to SQLDataclass will be documented in this file.

## [0.5.0] - 2026-12-20

### Fixed

- **A joined-table child keeps the relationships declared on its parent**:
  `Employee(Person)` loaded `team=None` while `team_id` was set, left the
  parent's collections unloaded, and `insert()` / `insert_many()` dropped an
  unsaved `team` without inserting it or setting `team_id`. The child now
  has its parent's relationships next to its own, at every level, and each
  loads and inserts through the foreign key on the table that declares it.

- **A joined-table child loads its discriminated and polymorphic-FK
  relationships**: they were never loaded, so a required one (a
  discriminated relationship has no default) raised `ValidationError` on
  every row. The child's scalar relationships now join into its load query
  like on a plain table, so `join_type=JoinType.INNER` filters its rows too
  and many-to-one targets are shared per load. 100k rows on PostgreSQL:
  with a team per row 720 → 506 ms; with 100 shared teams 383 → 426 ms,
  the joined row building that plain tables pay as well.

- **A single-table base loads next to its subtypes' columns, each row as
  its subtype**: once a subtype added a column, `Vehicle.load_all()` raised
  `ValidationError` on every row stored as a plain `Vehicle`, and a base
  with relationships or `Vehicle.load_one()` raised on every row (or, for
  a subtype without columns of its own, built its rows as `Vehicle`). The
  base now ignores fields it does not declare, like its subtypes (also in
  the constructor: `Vehicle(doors=4)` drops `doors`), and
  every load path builds each row as the subtype its discriminator names.
  Relationships declared only on a subtype keep their defaults when
  loading through the base.

- **Two many-to-one relationships to the same table load their own
  targets**: both loaded through the first foreign key to that table, so
  `team` and `former_team = Relationship(foreign_key="former_team_id")`
  returned the same team. Each now loads through the column named by
  `foreign_key=`, else its `{name}_id` column, else the only foreign key to
  the target; when several remain, loading raises `TypeError` instead of
  guessing.

- **`insert()` and `insert_many()` store two many-to-one relationships to
  the same table in their own foreign keys**: both wrote their target's key
  into the same column, so `team_id` got the former team and
  `former_team_id` stayed `NULL`. The column is now chosen like on loading.
  A target that is a joined-table child of the declared class (a `ProTeam`
  assigned to `hero.team`) now gets its key stored too; before, `team_id`
  stayed `NULL`.

- **`insert_many()` keeps many-to-one relationships** — it ignored them, so
  `Hero.insert_many(objects=[Hero(name="Thor", team=avengers)])` stored the
  hero without `team_id`, even when the team was already stored. It now
  cascades like `insert()`: new targets go in one bulk insert per class
  (with `returning=True`, so their keys are known), then every object's
  foreign key is set. 100k heroes on PostgreSQL: the cascade adds 26 ms.

- **`to_dict()` of a joined-table child keeps list and dict values of
  parent columns** — ARRAY and JSON columns declared on a parent table were
  dropped, because the child knew only its own table's columns.

- **Positional loading works on pydantic 2.13 and newer** (pydantic-core
  2.42+) — the load-only validator was replaced by the class's own
  keyword-only one, so every row raised, was validated again from a dict,
  and `SQLDataclass` loading was slower than before 0.4.3 (results stayed
  correct). Self-referencing classes never loaded positionally on any
  version. SQLite, 100k × 20, pydantic-core 2.50.5: building the objects
  3,837 → 1,293 ns/row; `load_all` 6,281 → 3,742 ns/row.

- **Fields with `Field(alias=...)` load** — insert stores them under the
  field (column) name, but loading accepted only the alias, so
  `load_all`/`load_one` and relationship loads raised `ValidationError`, and
  an aliased field on a single-table child silently loaded as its default.
  Loading now accepts the field name as well as the alias; aliased classes
  also take the positional path. The same load validator keeps the stored
  value of an `init=False` column with a default, which used to break every
  load and `clone()`.

- **Relationship loading works for any number of parents** — one-to-many,
  many-to-many and many-to-one chain loading bound every parent id as its own
  parameter of one `IN (...)` list, and so did deleting joined-table
  inheritance children. `load_all` over 100,000 heroes with a many-to-many
  relationship failed on Postgres with "number of parameters must be between
  0 and 65535"; SQLite raised "too many SQL variables" above its limit (999
  before 3.32, 32,766 after). The ids now go in batches of 999.

- **Single-table inheritance children map their own fields like a plain
  table** — child columns were built from the raw annotation alone: `unique`,
  `index`, `foreign_key`, `sa_type`, `server_default`, `server_managed` and
  `column=False` were ignored, string annotations (`from __future__ import
  annotations`) and `Annotated[...]` fields got no column, a `Relationship()`
  on the child was dropped, and child `dict`/`list` values were stored as
  NULL. A child field whose type has no column mapping now raises `TypeError`
  like on a plain table instead of being skipped silently.

- **`insert_many()` and `upsert()` set the single-table discriminator** — the
  rows were written with an empty discriminator, so `Child.load_all()` never
  returned them.

- **`insert_many()` writes every row's values** — rows leave out None for
  the primary key and server-default columns, but the bulk INSERT took its
  columns from the first row: `[Hero(name="a"), Hero(id=100, status="approved")]`
  stored the second row with a generated id and the default status, and the
  reverse order raised "A value is required for bind parameter 'id'". Each run
  of rows with the same columns now gets its own statement. Joined-table
  inheritance `insert_many()` wrote explicit NULL into server-default columns
  where `insert()` let the database fill them; both now share one path.

- **Collections load through the foreign key they mean** — a self-referential
  many-to-many (friends) returned each person as their own friend, and a
  one-to-many whose child has two FKs to the parent (home and away club) was
  filled through whichever FK came first. `Relationship(foreign_key=...)` on a
  collection now names the column on the child or link model that references
  this model (it raised `TypeError` before); a link model's other FK leads to
  the target. Loading raises `TypeError` instead of guessing when several
  columns qualify. Collections and nested many-to-one reloads also match FK
  values against the column the FK references instead of the primary key, so
  an FK to a unique non-PK column no longer attaches children to the parent
  whose id equals that value.

- **Models with the same table name in two schemas stay apart** — the model
  and single-table-inheritance registries were keyed by the bare table name.
  With `hero`/`team` in the schemas `live` and `archive`, loading a live team
  joined on the archive hero's foreign key: a cartesian product, every live
  hero repeated once per archive hero. Two STI hierarchies on same-named
  tables built rows as the other hierarchy's classes and lost their fields.
  Generated foreign keys (implicit `{name}_id`, the joined-inheritance child
  key) dropped the target's schema, so `create_all` raised
  `NoReferencedTableError`. Registries and generated foreign keys now use the
  schema-qualified table name.

- **Models build their tables on Python 3.14** — on CPython 3.14 a model module
  without `from __future__ import annotations` produced a table without
  columns: `select()` rendered `SELECT  FROM hero`, `create_all` failed on
  SQLite and loading from Postgres failed with "Field required". Single-table
  and joined-table inheritance children and response models lost their own
  fields the same way. Python 3.14 is now tested in CI.

- **One-to-many targets given as `ForwardRef` load their children** — a
  relationship whose target class is defined later, written `list[Hero]` on
  Python 3.14 or `List["Hero"]` on any version, silently loaded as `None`.

- **Many-to-one targets named as forward references load** — a relationship
  to a model defined later, written `"Team | None"` (or `Team | None` on
  Python 3.14), silently loaded as `None`; a non-optional `"Team"` raised a
  `ValidationError` on `load_all` and `load_one`. Such targets now resolve
  on first load like `list["Hero"]`. A self-reference
  (`manager: "Employee | None"`) loads instead of failing with "ambiguous
  column name": a table already in the query is joined through an alias,
  while the first join of a table stays unaliased, so filters on target
  columns (`where=Team.c.name == ...`) keep working.

- **`SQLDataclass` fields may be named `c`, `metadata` or like a query
  method** — a table model with a field named `c`, `metadata`, `select`,
  `load_all`, `load_one`, `insert_many`, `update`, `delete`, `insert`,
  `upsert`, `insert_if_absent` or `to_dict` could not be created or loaded:
  `AttributeError: '...' object attribute 'c' is read-only`. Instances now
  hold the field and the class keeps `Model.c`, `Model.metadata` and the
  query methods, as `SQLModel` already did.

- **Models that reference each other work with `from __future__ import
  annotations`** — a model whose relationship names a model defined later in
  the module (`heroes: list[Hero]` before `class Hero`) failed at import with
  "Cannot map Python type 'int' to a SQLAlchemy column type". Column
  annotations now resolve, and the relationship target stays a forward
  reference until the first load, as with `list["Hero"]` without the import.
  Joined-table inheritance children are fixed the same way.

- **`Optional[X]` and `Union[X, Y]` read like `X | None` and `X | Y`** — on
  Python 3.11 to 3.13 `typing.Optional`/`typing.Union` were not recognised.
  An `Optional[int]` column raised `TypeError`; `Optional[str]` with
  `sa_type=` became silently `NOT NULL`; a discriminated
  `Union[A, B]` relationship raised `TypeError` on load. **Schema change:**
  a model with `team: Optional[Team] = Relationship()` and no explicit FK
  now gets the implicit `team_id` column, as `Team | None` always did.
  Before, the link was silently lost: the column was missing and the
  relationship was neither inserted nor loaded.

- **Closing the `from_psycopg()` connection keeps the caller's transaction** —
  `close()` (also at the end of `with from_psycopg(cur) as conn:`) rolled back
  the caller's psycopg transaction: the caller's uncommitted writes and the
  writes made through the wrapper were gone, and a later `commit()` committed
  nothing. Closing now leaves the transaction open; an explicit `rollback()`
  on the wrapper still rolls back.

### Added

- **`Field(ondelete=...)`** sets the `ON DELETE` action of the field's foreign
  key constraint, e.g. `Field(foreign_key="teams.id", ondelete="CASCADE")` or
  `"SET NULL"`. The database enforces it, so deleting a parent removes or
  detaches its children without loading them. Works with a string target and
  a column object target; `ondelete` without `foreign_key` raises `ValueError`.

- **`insert_many(..., returning=True)`** sets generated primary keys and
  server defaults on the inserted objects, like `insert()` does. Opt-in:
  `RETURNING` with the row order kept costs about 2.5x the insert time on
  PostgreSQL (100k rows: 726 → 1,815 ms) and 1.8x on SQLite.

- **`instance.update_row()` and `instance.delete_row()`** — write or delete
  the row of one instance, found by its primary key, without spelling out a
  `where`. `update_row(fields=...)` limits the update to those columns; by
  default every column except the primary key and `server_managed` columns
  is written. Both return `False` when no row has the key and go through
  `Model.update` / `Model.delete`, so joined-table children write and delete
  parent and child rows and `__default_where__` applies.

- **`load_all(..., stream=True)`** reads the load query through a server-side
  cursor on PostgreSQL (`stream_results`, 10,000 rows buffered), so libpq no
  longer holds the whole result in C memory until the last row is built.
  100k rows, 20 fields: whole-process peak 1,314 → 987 B/row, same time on
  localhost. Opt-in because every buffer refill is a round trip: 14 % slower
  at 1 ms and 34 % slower at 5 ms round-trip time. PostgreSQL declares
  cursors only in a transaction, so `stream=True` on an autocommit
  connection raises. Other databases keep the client-side cursor.

- **`load_all(..., relationships={...})`** and `load_one(...,
  relationships={...})` load only the named relationship fields of the
  loaded class; `relationships=set()` loads none, the default `None` loads
  all as before. Skipped fields keep their declared default (`None` for a
  plain `Relationship()`, collections included) and cost no join or query;
  foreign key columns such as `team_id` still load. Loaded targets load
  their own relationships as before. An unknown name raises `ValueError`, so
  does skipping a relationship without a default (a discriminated union).
  A skipped `JoinType.INNER` relationship is not joined, so it no longer
  filters rows: the same rows for a NOT NULL foreign key with a constraint,
  but with a nullable one, rows without a target now appear. PostgreSQL,
  100k heroes with a team (100 teams, each with a league) and one power
  each, `load_all`: all relationships 1,477 → 1,488 ms (noise), retained
  1,238 and peak 1,500 B/row (unchanged); `relationships={"team"}` 418 ms;
  `relationships=set()` 287 ms, retained 981 and peak 989 B/row.

### Changed

- **Faster loading through many-to-one relationships.** `load_all` and
  `load_one` built a dict per joined row and scanned all its labels once for
  the base columns and once per relationship. The labels are the same for
  every row, so their grouping by prefix is now resolved once per query and
  each nested dict is built straight from the row tuple. PostgreSQL, 100k
  heroes with a team, 20 columns each: `load_all` 862 → 637 ms (100 teams)
  and 925 → 691 ms (a team per hero); retained and peak memory unchanged.

- **One load shares many-to-one targets by primary key.** `load_all` built
  a new target per row, so 100k heroes in 100 teams gave 100k `Team`
  objects. Within one `load_all` or `load_one` call, rows pointing at the
  same target (same class and primary key, also through different
  relationships) now get the same object, as many-to-many targets already
  did: mutating `hero_1.team.name` shows on `hero_2.team`. Separate calls
  still build separate objects. PostgreSQL, 100k heroes in 100 teams, 20
  columns each: `load_all` 640 → 423 ms, retained 1,631 → 973 B/row. With a
  team per hero nothing can be shared: `load_all` stays at 709 ms, peak
  2,021 → 2,140 B/row.

## [0.4.3] - 2026-11-20

### Changed

- **Faster `SQLDataclass` loading, still fully validated** — rows go to
  pydantic positionally, straight from the row tuple, instead of as a dict per
  row. `SQLDataclass` classes are keyword-only, so loading compiles a
  load-only validator per class from the same schema with keyword-only
  switched off; validators, `__post_init__`, defaults and constraints behave
  exactly as before, and a failing row is re-validated by name so the error
  still names the field. Used by `load_all`, single-table inheritance and
  relationship loading. Rows the positional path can't serve identically
  (aliased fields, duplicate or unknown columns on classes that forbid extra
  input) fall back to dict validation. SQLite, 100k × 20: building the objects
  207 → 126 ms; `load_all` 428 → 371 ms including the fetch (~195 ms).

## [0.4.2] - 2026-11-19

### Fixed

- **Loaded `SQLModel` objects are complete `BaseModel` instances** — loading
  used to set the instance `__dict__` directly, without pydantic's internal
  attributes. On a loaded object, attribute assignment, `==`, `model_copy()`,
  `model_fields_set` and `model_dump(exclude_unset=True)` raised
  `AttributeError`.

### Changed

- **`SQLModel` loading validates every row**, like `SQLDataclass` loading
  already did: field and model validators and `FillValueIfNone` now run on
  rows from the database, and a required `column=False` field without a
  value raises `ValidationError` on load. Cost on SQLite (10k × 20):
  `SQLModel` `load_all` 29 → 47 ms and 1,246 → 3,342 B/row; most of the
  memory is pydantic's per-instance set of field names.
- **README benchmarks use 100k rows** (was 10k), so fixed per-call costs
  don't dominate the times.

## [0.4.1] - 2026-11-18

### Changed

- **Faster multi-row loading** — `load_all`, `fetch_all`, relationship
  loading (many-to-one, one-to-many, many-to-many) and single-table
  inheritance read rows as tuples zipped with the column keys instead of
  SQLAlchemy's per-row `.mappings()` view. `SQLModel` `load_all` uses each row
  dict as the instance `__dict__` instead of copying it. Validation is
  unchanged. Measured on SQLite: flat `load_all` 48 → 39 ms (10k × 20),
  `SQLModel` `load_all` 36 → 28 ms, `fetch_all` 34 → 26 ms, one-to-many
  9.3 → 6.8 ms, many-to-one + many-to-many 49 → 39 ms.

### Documentation

- **README benchmark tables regenerated** by the new
  `benchmarks/readme_tables.py` (`uv run python -m benchmarks.readme_tables`).
  Time and memory are now measured in separate runs, because `tracemalloc`
  makes allocation-heavy code about 3x slower. The old times were most likely
  taken with it active (`load_all`: 211 ms in the old table, 48 ms now).

## [0.4.0] - 2026-11-18

### Added

- **`frozen=True` class option** — builds the model as a frozen pydantic
  dataclass. Field assignment raises `FrozenInstanceError` and instances hash
  by value. `insert()`, relationship stitching and `load_all()` are unaffected
  because the library hydrates instances with `object.__setattr__`.
  Single-table, joined-table and response-model children inherit the parent's
  setting unless they pass `frozen=` explicitly.

  ```python
  class Node(SQLDataclass, table=True, frozen=True):
      node_id: int = Field(primary_key=True)
      name: str
  ```

- **`Field(foreign_key=Team.c.id)`** — `foreign_key` accepts a column object
  in addition to a `"table.column"` string. The reference is resolved by
  Python, follows renames, and carries the target table's schema.

### Changed

- **`SQLDataclass` declares `__slots__ = ()`** — instances no longer carry
  `__dict__` and `__weakref__` pointers, saving 16 bytes per instance
  (measured: 104 → 88 B/row for a 2-field model, 248 → 232 B/row for 20
  fields). Assigning an attribute that is not a declared field now raises
  `AttributeError` instead of silently landing in a stray instance dict.
  Inheritance children were already built without the dict. As a
  consequence, `Relationship(back_populates=...)` now raises a `TypeError`
  at load time when the child model does not declare that field; the
  back-reference used to be written into the stray dict.
- **`Model.load_all()` options are keyword-only** — only `conn` may be
  passed positionally; `where`, `order_by`, `limit`, `offset` and
  `apply_default_where` must be named, as the documentation already shows.

## [0.3.3] - 2026-06-02

### Added

- **`instance.insert_if_absent(conn, *, conflict_columns=[...])`** —
  `INSERT ... ON CONFLICT DO NOTHING` with `RETURNING *`. Returns `True`
  if a row was inserted (and DB-generated columns are hydrated on the
  instance), `False` if a row matching *conflict_columns* already existed.

  ```python
  new_type = LineType(label="…", un_id=42, …)
  if new_type.insert_if_absent(conn, conflict_columns=["line_type_hash"]):
      return new_type.line_type_id  # freshly assigned PK
  return None  # hash already existed; row untouched
  ```

  Cascades many-to-one relationship inserts the same way `insert()` does.
  Not supported on joined-table-inheritance children (raises
  `NotImplementedError`).

## [0.3.2] - 2026-06-02

### Added

- **`Relationship(join_type=JoinType.INNER)`** — many-to-one relationships
  default to `LEFT OUTER JOIN` (so optional `Foo | None` relationships
  return rows even when the FK is null or the target was deleted). Set
  `join_type=JoinType.INNER` to emit `INNER JOIN` instead — rows whose FK
  has no match in the target are excluded entirely. The new `JoinType`
  enum is re-exported from the top-level package.

  ```python
  from sqldataclass import Field, JoinType, Relationship, SQLDataclass

  class Cable(SQLDataclass, table=True):
      id: int | None = Field(default=None, primary_key=True)
      voltage_id: int = Field(foreign_key="voltage.id")
      voltage: Voltage = Relationship(
          foreign_key="voltage_id",
          join_type=JoinType.INNER,
      )
  ```

  Polymorphic-FK and discriminated-union variants always use `LEFT OUTER
  JOIN` regardless of `join_type` — their semantics require it
  (mutually-exclusive variants).

  Validation: passing anything other than a `JoinType` value raises
  `TypeError` at class construction.

## [0.3.1] - 2026-05-29

### Fixed

- **Polymorphic `Model.update({"<relationship>": ...})` produces a clear
  error** instead of an opaque `CompileError`. Routing a relationship through
  UPDATE has no safe semantic across many rows; SQLDataclass now raises `ValueError`
  with guidance to update the FK column(s) + discriminator directly.
- **Polymorphic FK with two entries pointing at the same target class**
  (e.g. `{"primary": ("primary_id", Tag), "backup": ("backup_id", Tag)}`)
  now joins correctly. The join uses a per-entry SA alias so the SELECT no
  longer fails with "ambiguous column" at compile time. Label prefixes
  switched from target-table to local-FK column to disambiguate same-target
  hydration.

### Tested

- Verified subclasses overriding `__migration_contextvar__` correctly use the
  child's contextvar; added regression test pinning the behavior.

## [0.3.0] - 2026-05-29

### Added — polymorphic FK across N columns (#5)

- **`Relationship(discriminator="...", polymorphic_fks={...})`** — first-class
  support for N:1 polymorphic reference across independent catalog tables. A
  parent table holds one FK column per variant and a discriminator column that
  selects which variant is active.

  ```python
  from typing import Union

  class Line(SQLDataclass, table=True):
      id: int | None = Field(default=None, primary_key=True)
      line_category: str                                # discriminator column
      line_type_id: int | None = Field(
          default=None, foreign_key="line_types.id",
      )
      line_asym_type_id: int | None = Field(
          default=None, foreign_key="line_asym_types.id",
      )
      line_type: LineType | LineAsymType | None = Relationship(
          discriminator="line_category",
          polymorphic_fks={
              "SYMMETRIC":  ("line_type_id",      LineType),
              "ASYMMETRIC": ("line_asym_type_id", LineAsymType),
          },
      )
  ```

  **Read path:** a single SELECT with one LEFT JOIN per variant table; the
  row's discriminator picks the active variant for hydration. Unknown or
  missing-FK discriminator values yield `variant=None` (no crash).

  **Write path:** `instance.insert()` routes the related object's PK into the
  FK column matching the discriminator and nulls every other polymorphic FK.
  Mismatched relationship type or unknown discriminator value raises
  `ValueError`.

  **Validation at class construction:**
  - `polymorphic_fks` without `discriminator` raises `TypeError`.
  - A local FK column named in `polymorphic_fks` that isn't declared on the
    model raises `TypeError`.

  This is a different shape from the existing shared-PK
  `Relationship(discriminator="...")` pattern: that one models *ownership*
  (variant.id IS parent.id, 1:1), this one models *polymorphic reference*
  (parent.fk_X = variant.id, N:1; variants have their own PKs and lifecycles).
  Both forms coexist; SQLDataclass chooses based on whether `polymorphic_fks=` is set.

### Changed

- **#4 — declarative JOIN hydration: closed as won't-fix.** The existing
  pattern (`Relationship()` + `@model_validator(mode="after")` copying the
  joined attr into a flat field) covers the use case in ~5 lines per model.
  Can be revisited if a real codebase accumulates enough copies for the
  boilerplate to hurt.

## [0.2.10] - 2026-05-29

### Added — Phase B ergonomic features

- **`__default_where__` class attribute** for soft-delete and scoped-read
  patterns. Declared on a `table=True` class, it is AND-combined with any
  caller-supplied `where=` on `load_all`, `load_one`, `update`, `delete`, and
  `select`. Pass `apply_default_where=False` to bypass per call.

  ```python
  class Post(SQLDataclass, table=True):
      __default_where__ = lambda: Post.c.deprecated.is_(False)
      id: int | None = Field(default=None, primary_key=True)
      title: str
      deprecated: bool = False

  Post.load_all()                              # implicit `WHERE NOT deprecated`
  Post.load_all(where=Post.c.title == "x")    # AND'd with the default
  Post.load_all(apply_default_where=False)     # bypass — returns everything
  ```

  Accepts a callable (recommended — lazy resolution avoids forward-reference
  issues) or a static SA expression.

- **`include=` class keyword for response models** — inverse of `exclude=`.
  Allowlists are more robust than denylists for response/patch DTOs:

  ```python
  class HeroPublic(Hero, table=False, include={"id", "name"}):
      pass  # only id and name are kept from the parent
  ```

  Composes with `exclude=` (exclude wins on conflict). Child-declared fields
  are always kept regardless of `include`. Unknown field names raise
  `TypeError` at class construction.

- **`Field(server_managed=True)`** for DB-owned columns (BEFORE INSERT/UPDATE
  triggers, computed columns, audit columns):

  ```python
  class Post(SQLDataclass, table=True):
      id: int | None = Field(default=None, primary_key=True)
      content: str
      content_hash: int = Field(
          default=0, server_managed=True, server_default="0",
      )  # populated by a DB trigger; Python must never write it
  ```

  - Excluded from INSERT regardless of the Python-side value.
  - Excluded from `insert_many` rows.
  - `Model.update({"<server_managed_col>": ...})` raises `ValueError`.
  - Read back via RETURNING on insert and via normal SELECT on load.
  - Recorded on the class as `__server_managed_columns__` for introspection.

## [0.2.9] - 2026-05-29

### Changed
- **Redesigned the B1 contextvar-bridging API.** v0.2.8 introduced a
  polymorphic `versioned: bool | ContextVar[bool]` kwarg; v0.2.9 splits the
  two concerns:
  - `versioned: bool` stays a pure flag — `True`/`False` only.
  - The contextvar override is declared in the class body as
    `__migration_contextvar__`, alongside `__tablename__`,
    `__table_args__`, etc.

  ```python
  from contextvars import ContextVar

  HOST_DO_MIGRATION: ContextVar[bool] = ContextVar("HOST_DO_MIGRATION", default=False)

  # Default — uses SQLDataclass's built-in __DO_MIGRATION__:
  class Hero(SQLDataclass, versioned=True):
      HERO_VERSION: int = Field(default=1)
      ...

  # External contextvar — declared at class-body scope:
  class Order(SQLDataclass, versioned=True):
      __migration_contextvar__ = HOST_DO_MIGRATION
      ORDER_VERSION: int = Field(default=2)
      ...
  ```

  The override is validated at class construction; passing anything other
  than a `ContextVar` raises a clear `TypeError`. Inheritance follows
  Python's normal MRO, so a base class can set the override once for a
  whole hierarchy.

  **Breaking change:** `versioned=<ContextVar>` (the v0.2.8 form) is removed
  outright. v0.2.8 was published 10 minutes before v0.2.9 and has no known
  downstream usage; the API is corrected before it spreads.

## [0.2.8] - 2026-05-29

### Fixed
- **`dump()` preserves the version field on versioned models** (B2). The field
  is no longer excluded when its `column=False`, so dump/load round-trips carry
  the schema version explicitly. `do_migration` keeps its "missing = oldest"
  semantics — legacy data without a version still triggers the full migration
  chain.
- **`ClassVar[X]` annotations no longer break table construction** (B3). The
  type-to-column mapper now skips `ClassVar`-annotated fields, matching stdlib
  dataclasses behavior.
- **`super().dump()` constraint documented** (B4). Pydantic dataclasses with
  `slots=True` are incompatible with `super()` calls per [CPython#96249](https://github.com/python/cpython/issues/96249).
  The `dump()` docstring now points overriders at the working pattern:
  `SQLDataclass.dump(self)` explicit base call.

### Added
- **`versioned=` accepts a `ContextVar[bool]`** (B1, superseded by v0.2.9).
  See v0.2.9 for the final API.

## [0.2.7] - 2026-05-29

### Fixed
- **`from_psycopg` no longer silently rolls back the caller's transaction.** SA's
  default dialect initialization calls `do_rollback()` in the `finally` of
  `dialect.initialize()`, and the pool's default `pool_reset_on_return='rollback'`
  fires again when the SAConnection is returned. Both wiped any uncommitted writes
  the caller had made through the original cursor before calling `from_psycopg`.
  The wrapper now patches `engine.dialect.do_rollback` to a no-op for the duration
  of the first `engine.connect()` (then restores it) and sets
  `pool_reset_on_return=None`. The documented contract — *the SAConnection shares
  the caller's transaction* — now actually holds.

### Added
- **psycopg2 support in `from_psycopg`.** The driver is detected from the
  object's type; psycopg (v3) and psycopg2 cursors / connections are both
  accepted. The appropriate SQLAlchemy URL (`postgresql+psycopg://` or
  `postgresql+psycopg2://`) is selected automatically. Existing psycopg (v3)
  callers are unaffected.
- **`Relationship(foreign_key="<local_col>")`** binds a many-to-one
  relationship to an existing FK column on the model whose name doesn't
  follow the default `{relationship}_id` convention:
  ```python
  class Hero(SQLDataclass, table=True):
      account_id: int = Field(foreign_key="accounts.id")
      account: Account | None = Relationship(foreign_key="account_id")
  ```
  Suppresses the auto-injected `account_id` column (which would normally come
  from naming the relationship `account`). Raises a clear `TypeError` at class
  construction if the named local column doesn't exist.

### Changed
- **`Field(column=False)` no longer requires a default at class construction.**
  Previously raised a `TypeError`; now defers to pydantic's normal required-field
  validation at instance construction (produces a clearer `ValidationError` with
  the field path). Existing code with explicit defaults is unaffected.

## [0.1.2] - 2026-03-25

### Added
- `Field(column=False)` — non-persistent fields that exist on the Python object but not in the database
  ```python
  class Hero(SQLDataclass, table=True):
      id: int | None = Field(default=None, primary_key=True)
      name: str
      display_name: str = Field(default="", column=False)  # not in DB
      is_cached: bool = Field(default=False, column=False)
  ```
- Non-column fields are validated by pydantic, present in `__init__`, but excluded from table creation, `insert()`, `to_dict()`, and `flatten_for_table()`
- When loading from DB, non-column fields use their default values

## [0.1.1] - 2026-03-25

### Added
- **Single-table inheritance** via `__discriminator__` on parent class
  ```python
  class Vehicle(SQLDataclass, table=True):
      __discriminator__ = "type"
      id: int | None = Field(default=None, primary_key=True)
      type: str = ""
      name: str = ""

  class Car(Vehicle):  # just inherit — no keywords needed
      doors: int | None = None  # auto-added to Vehicle's table

  class Truck(Vehicle):
      payload: float | None = None
  ```
- Child-specific fields auto-appended as nullable columns to parent table
- **Polymorphic loading**: `Vehicle.load_all()` returns `[Car(...), Truck(...)]`
- Subtype auto-filtering: `Car.load_all()` only returns cars
- `insert()` auto-sets discriminator value (defaults to lowercase class name)
- `update()`/`delete()` scoped to subtype
- Custom discriminator value via `__discriminator_value__`
- Works with pagination (`limit`/`offset`)

### Removed
- Old `inherit=True, discriminator_column=, discriminator_value=` syntax
  (replaced by cleaner `__discriminator__` approach)

### Fixed
- Removed "No single-table inheritance" from known limitations

## [0.1.0] - 2026-03-24

### Added
- **Nested relationship loading** — relationships on related objects are
  recursively populated (up to depth 5 to prevent infinite loops)
  ```python
  # League → teams → heroes (3 levels deep, auto-loaded)
  league = League.load_one(where=League.c.name == "Marvel")
  league.teams[0].heroes[0].name  # works!

  # Hero → team → league (many-to-one chain, auto-loaded)
  hero = Hero.load_one(where=Hero.c.name == "Iron Man")
  hero.team.league.name  # "Marvel"
  ```
- Scalar relationships on JOINed objects are auto-populated via batch queries
- Circular relationship protection with max recursion depth

### Fixed
- Removed "No nested relationship loading" from known limitations

## [0.0.9] - 2026-03-24

### Added
- Per-model engine binding: `Hero.bind(engine_a)`, `Team.bind(engine_b)`
- Per-model engines take priority over `SQLDataclass.bind()` global engine
- Enables multi-database setups (e.g., read replica + primary)

### Fixed
- Removed "`bind()` is global" from known limitations

## [0.0.8] - 2026-03-24

### Added
- `order_by` parameter on `Relationship()` for sorted collections
  ```python
  heroes: list[Hero] = Relationship(back_populates="team", order_by="name")
  ```
- Works with both one-to-many and many-to-many relationships

### Fixed
- Removed "No relationship ordering" from known limitations

## [0.0.7] - 2026-03-24

### Added
- `limit` and `offset` parameters on `Model.load_all()` for pagination
  ```python
  heroes = Hero.load_all(limit=10, offset=20, order_by=Hero.c.name)
  ```

### Fixed
- Removed "No pagination" from known limitations

## [0.0.6] - 2026-03-24

### Added
- `Model.update(values, conn=, where=)` — update matching rows, returns row count
- `Model.delete(conn=, where=)` — delete matching rows, returns row count
- Both support `bind()` (conn optional) and explicit connection

### Fixed
- Removed "No update/delete methods" from known limitations

## [0.0.5] - 2026-03-24

### Added
- **`SQLDataclass` base class** — single-class model definition combining pydantic dataclass + SQLAlchemy table
- **`Field()`** — unified field descriptor with both pydantic validation and SA column config (primary_key, index, unique, foreign_key, sa_type, ge, le, etc.)
- **`Relationship()`** — declarative relationships, not stored as columns
  - Many-to-one: `team: Team | None = Relationship()` — auto-JOIN with labeled columns
  - One-to-many: `heroes: list[Hero] = Relationship(back_populates="team")` — two-query strategy (no N+1)
  - Many-to-many: `teams: list[Team] = Relationship(link_model=HeroTeamLink)` — via explicit link table
  - Discriminated unions: `data: A | B = Relationship(discriminator="behavior")` — auto-JOIN all variant tables, hydrate correct subtype
- **`SQLDataclass.bind(engine)`** — bind engine once, `conn` becomes optional on all methods
- **`@dataclass_transform`** (PEP 681) + `TYPE_CHECKING` stubs — full mypy support
- **Forward reference resolution** via model registry for circular relationships
- **`Literal[...]`** type hints map to SA `String` columns
- **`py.typed`** marker (PEP 561) for type checker support
- Automatic type mapping: `int→Integer`, `float→Float`, `str→String`, `bool→Boolean`, `datetime→DateTime`, `date→Date`, `Decimal→Numeric`, `UUID→Uuid`, `T|None→nullable`
- Automatic `CamelCase→snake_case` table name inference
- `table=False` models as pure pydantic dataclasses (API schemas)
- Convenience methods: `load_all`, `load_one`, `insert`, `insert_many`, `upsert`, `to_dict`, `select`, `.c` column access
- `flatten_for_table` excludes relationship fields, nested objects, and lists
- **Performance comparison benchmarks** — SQLDataclass vs SQLModel vs SQLAlchemy ORM on both SQLite and PostgreSQL
- **225 tests** — unit tests, edge-case tests, integration tests (SQLite + PostgreSQL), performance benchmarks
- Pre-commit hooks with ruff + mypy
- PyPI-ready packaging: classifiers, keywords, project URLs, sdist/wheel (tests excluded from wheel)

### Performance (20 fields, 10k objects)
- **Object construction:** 14x less memory than SQLModel, 5x less than SQLAlchemy ORM
- **DB loading (SQLite):** 3.3x less memory than SQLModel, 2.9x less than SQLAlchemy ORM
- **DB loading (PostgreSQL):** 3.3x less memory than SQLModel, 2.9x less than SQLAlchemy ORM

### Known Limitations
- No lazy loading — relationships are always eager-loaded
- No `update()` or `delete()` model methods — use SQLAlchemy Core directly
- No pagination (`LIMIT`/`OFFSET`) in `load_all` — build custom queries with `.select()`
- No nested relationship loading (e.g., `hero.team.league`)
- No relationship ordering — children returned in DB insertion order
- No single-table or joined-table inheritance — use discriminated unions instead
- Composite primary keys incompatible with collection relationships
- No identity map — same row loaded twice produces two separate objects
- `bind()` is global — cannot bind different engines per model
- One-to-many/many-to-many always load all children (no selective eager loading)

## [0.0.1] - 2026-03-24

### Added
- Initial project scaffolding
- Core bridge modules: `registry.py`, `query.py`, `write.py`, `hydration.py`
- `Base` declarative base, `table()` helper, `create_all_tables`, `drop_all_tables`
- `load_all` (streaming, no intermediate dicts), `fetch_all`, `fetch_one`, `select_columns`
- `insert_row`, `insert_many`, `upsert_row` (PostgreSQL), `flatten_for_table`
- `nest_fields`, `discriminator_map`, `format_discriminated` for flat-row hydration
- Docker sandbox setup
- Research findings document
