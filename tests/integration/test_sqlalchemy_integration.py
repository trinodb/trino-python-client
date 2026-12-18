# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License
import math
import time
import uuid
from decimal import Decimal

import pytest
import sqlalchemy as sqla
from sqlalchemy.sql import and_
from sqlalchemy.sql import not_
from sqlalchemy.sql import or_
from sqlalchemy.types import ARRAY

import trino.dbapi
from tests.integration.conftest import trino_version
from tests.unit.conftest import sqlalchemy_version
from trino.sqlalchemy import URL as trino_url
from trino.sqlalchemy.datatype import JSON
from trino.sqlalchemy.datatype import MAP
from trino.sqlalchemy.datatype import ROW


@pytest.fixture
def trino_connection(run_trino, request):
    host, port = run_trino
    connect_args = {"source": "test", "max_attempts": 1}
    if trino_version() <= 417:
        connect_args["legacy_prepared_statements"] = True
    engine = sqla.create_engine(f"trino://test@{host}:{port}/{request.param}",
                                connect_args=connect_args)
    yield engine, engine.connect()


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_select_query(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nations = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    assert_column(nations, "nationkey", sqla.sql.sqltypes.BigInteger)
    assert_column(nations, "name", sqla.sql.sqltypes.String)
    assert_column(nations, "regionkey", sqla.sql.sqltypes.BigInteger)
    assert_column(nations, "comment", sqla.sql.sqltypes.String)
    query = sqla.select(nations)
    result = conn.execute(query)
    rows = result.fetchall()
    assert len(rows) == 25
    for row in rows:
        assert isinstance(row.nationkey, int)
        assert isinstance(row.name, str)
        assert isinstance(row.regionkey, int)
        assert isinstance(row.comment, str)


def assert_column(table, column_name, column_type):
    assert getattr(table.c, column_name).name == column_name
    assert isinstance(getattr(table.c, column_name).type, column_type)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['system'], indirect=True)
def test_select_specific_columns(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nodes = sqla.Table('nodes', metadata, schema='runtime', autoload_with=conn)
    assert_column(nodes, "node_id", sqla.sql.sqltypes.String)
    assert_column(nodes, "state", sqla.sql.sqltypes.String)
    query = sqla.select(nodes.c.node_id, nodes.c.state)
    result = conn.execute(query)
    rows = result.fetchall()
    assert len(rows) > 0
    for row in rows:
        assert isinstance(row.node_id, str)
        assert isinstance(row.state, str)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_define_and_create_table(trino_connection):
    engine, conn = trino_connection
    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    try:
        sqla.Table('users',
                   metadata,
                   sqla.Column('id', sqla.Integer),
                   sqla.Column('name', sqla.String),
                   sqla.Column('fullname', sqla.String),
                   schema="test")
        metadata.create_all(engine)
        assert sqla.inspect(engine).has_table('users', schema="test")
        users = sqla.Table('users', metadata, schema='test', autoload_with=conn)
        assert_column(users, "id", sqla.sql.sqltypes.Integer)
        assert_column(users, "name", sqla.sql.sqltypes.String)
        assert_column(users, "fullname", sqla.sql.sqltypes.String)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_insert(trino_connection):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    try:
        users = sqla.Table('users',
                           metadata,
                           sqla.Column('id', sqla.Integer),
                           sqla.Column('name', sqla.String),
                           sqla.Column('fullname', sqla.String),
                           schema="test")
        metadata.create_all(engine)
        ins = users.insert()
        conn.execute(ins, {"id": 2, "name": "wendy", "fullname": "Wendy Williams"})
        query = sqla.select(users)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (2, "wendy", "Wendy Williams")
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "2.0",
    reason="sqlalchemy.Uuid only exists with SQLAlchemy 2.0 and above"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_define_and_create_table_uuid(trino_connection):
    engine, conn = trino_connection
    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    try:
        sqla.Table('users',
                   metadata,
                   sqla.Column('guid', sqla.Uuid),
                   schema="test")
        metadata.create_all(engine)
        assert sqla.inspect(engine).has_table('users', schema="test")
        users = sqla.Table('users', metadata, schema='test', autoload_with=conn)
        assert_column(users, "guid", sqla.sql.sqltypes.Uuid)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "2.0",
    reason="sqlalchemy.Uuid only exists with SQLAlchemy 2.0 and above"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_insert_uuid(trino_connection):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    try:
        users = sqla.Table('users',
                           metadata,
                           sqla.Column('guid', sqla.Uuid),
                           schema="test")
        metadata.create_all(engine)
        ins = users.insert()
        guid = uuid.uuid4()
        conn.execute(ins, {"guid": guid})
        query = sqla.select(users)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (guid,)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_insert_multiple_statements(trino_connection):
    engine, conn = trino_connection
    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    users = sqla.Table('users',
                       metadata,
                       sqla.Column('id', sqla.Integer),
                       sqla.Column('name', sqla.String),
                       sqla.Column('fullname', sqla.String),
                       schema="test")
    metadata.create_all(engine)
    ins = users.insert()
    conn.execute(ins, [
        {"id": 2, "name": "wendy", "fullname": "Wendy Williams"},
        {"id": 3, "name": "john", "fullname": "John Doe"},
        {"id": 4, "name": "mary", "fullname": "Mary Hopkins"},
    ])
    query = sqla.select(users)
    result = conn.execute(query)
    rows = result.fetchall()
    assert len(rows) == 3
    assert frozenset(rows) == frozenset([
        (2, "wendy", "Wendy Williams"),
        (3, "john", "John Doe"),
        (4, "mary", "Mary Hopkins"),
    ])
    metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_insert_is_not_cancelled(trino_connection):
    """Regression test for https://github.com/trinodb/trino-python-client/issues/601

    The SQLAlchemy dialect closes the cursor after a DML statement without
    fetching its result. Previously that issued a spurious cancel and the
    server reported the already-completed INSERT as USER_CANCELED. The rows are
    inserted either way, so this asserts on the server-side query state.
    """
    engine, conn = trino_connection
    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()
    probes = sqla.Table(f"test_issue_601_{uuid.uuid4().hex[:12]}",
                        metadata,
                        sqla.Column('id', sqla.Integer),
                        sqla.Column('name', sqla.String),
                        schema="test")
    metadata.create_all(engine)

    insert_query_ids = []

    def capture_insert_query_id(conn_, cursor, statement, parameters, context, executemany):
        if "INSERT INTO" in statement.upper():
            insert_query_ids.append(cursor.query_id)

    sqla.event.listen(engine, "after_cursor_execute", capture_insert_query_id)
    try:
        conn.execute(probes.insert(), [{"id": i, "name": f"n{i}"} for i in range(100)])

        assert insert_query_ids, "did not observe an INSERT statement being executed"
        for query_id in insert_query_ids:
            state, error_code = conn.execute(sqla.text(
                "SELECT state, error_code FROM system.runtime.queries WHERE query_id = :query_id"
            ), {"query_id": query_id}).one()
            assert state == "FINISHED", f"query {query_id} ended in state {state} ({error_code})"
            assert error_code is None
    finally:
        sqla.event.remove(engine, "after_cursor_execute", capture_insert_query_id)
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_operators(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    customers = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    query = sqla.select(customers).where(customers.c.nationkey == 2)
    result = conn.execute(query)
    rows = result.fetchall()
    assert len(rows) == 1
    for row in rows:
        assert isinstance(row.nationkey, int)
        assert isinstance(row.name, str)
        assert isinstance(row.regionkey, int)
        assert isinstance(row.comment, str)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_conjunctions(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    customers = sqla.Table('customer', metadata, schema='tiny', autoload_with=conn)
    query = sqla.select(customers).where(and_(
        customers.c.name.like('%12%'),
        customers.c.nationkey == 15,
        or_(
            customers.c.mktsegment == 'AUTOMOBILE',
            customers.c.mktsegment == 'HOUSEHOLD'
        ),
        not_(customers.c.acctbal < 0)))
    result = conn.execute(query)
    rows = result.fetchall()
    assert len(rows) == 1


@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_textual_sql(trino_connection):
    _, conn = trino_connection
    s = sqla.text("SELECT * from tiny.customer where nationkey = :e1 AND acctbal < :e2")
    result = conn.execute(s, {"e1": 15, "e2": 0})
    rows = result.fetchall()
    assert len(rows) == 3
    for row in rows:
        assert isinstance(row.custkey, int)
        assert isinstance(row.name, str)
        assert isinstance(row.address, str)
        assert isinstance(row.nationkey, int)
        assert isinstance(row.phone, str)
        assert isinstance(row.acctbal, float)
        assert isinstance(row.mktsegment, str)
        assert isinstance(row.comment, str)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_alias(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nations = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    nations1 = nations.alias("o1")
    nations2 = nations.alias("o2")
    s = sqla.select(nations1) \
        .join(nations2, and_(
            nations1.c.regionkey == nations2.c.regionkey,
            nations1.c.nationkey != nations2.c.nationkey,
            nations1.c.regionkey == 1
        )) \
        .distinct()
    result = conn.execute(s)
    rows = result.fetchall()
    assert len(rows) == 5


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_subquery(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nations = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    customers = sqla.Table('customer', metadata, schema='tiny', autoload_with=conn)
    automobile_customers = sqla.select(customers.c.nationkey).where(customers.c.acctbal < -900)
    automobile_customers_subquery = automobile_customers.subquery()
    s = sqla.select(nations.c.name).where(nations.c.nationkey.in_(sqla.select(automobile_customers_subquery)))
    result = conn.execute(s)
    rows = result.fetchall()
    assert len(rows) == 15


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_joins(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nations = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    customers = sqla.Table('customer', metadata, schema='tiny', autoload_with=conn)
    s = sqla.select(nations.c.name) \
        .select_from(nations.join(customers, nations.c.nationkey == customers.c.nationkey)) \
        .where(customers.c.acctbal < -900) \
        .distinct()
    result = conn.execute(s)
    rows = result.fetchall()
    assert len(rows) == 15


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['tpch'], indirect=True)
def test_cte(trino_connection):
    _, conn = trino_connection
    metadata = sqla.MetaData()
    nations = sqla.Table('nation', metadata, schema='tiny', autoload_with=conn)
    customers = sqla.Table('customer', metadata, schema='tiny', autoload_with=conn)
    automobile_customers = sqla.select(customers.c.nationkey).where(customers.c.acctbal < -900)
    automobile_customers_cte = automobile_customers.cte()
    s = sqla.select(nations).where(nations.c.nationkey.in_(sqla.select(automobile_customers_cte)))
    result = conn.execute(s)
    rows = result.fetchall()
    assert len(rows) == 15


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize(
    'trino_connection,json_object',
    [
        ('memory', None),
        ('memory', 1),
        ('memory', 'test'),
        ('memory', [1, 'test']),
        ('memory', {'test': 1}),
    ],
    indirect=['trino_connection']
)
def test_json_column(trino_connection, json_object):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()

    try:
        table_with_json = sqla.Table(
            'table_with_json',
            metadata,
            sqla.Column('id', sqla.Integer),
            sqla.Column('json_column', JSON),
            schema="test"
        )
        metadata.create_all(engine)
        ins = table_with_json.insert()
        conn.execute(ins, {"id": 1, "json_column": json_object})
        query = sqla.select(table_with_json)
        assert isinstance(table_with_json.c.json_column.type, JSON)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (1, json_object)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_json_column_operations(trino_connection):
    engine, conn = trino_connection

    metadata = sqla.MetaData()

    json_object = {
        "a": {"c": 1},
        100: {"z": 200},
        "b": 2,
        10: 20,
        "foo-bar": {"z": 200}
    }

    try:
        table_with_json = sqla.Table(
            'table_with_json',
            metadata,
            sqla.Column('json_column', JSON),
            schema="default"
        )
        metadata.create_all(engine)
        ins = table_with_json.insert()
        conn.execute(ins, {"json_column": json_object})

        # JSONPathType
        query = sqla.select(table_with_json.c.json_column["a", "c"])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == 1

        query = sqla.select(table_with_json.c.json_column[100, "z"])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == 200

        query = sqla.select(table_with_json.c.json_column["foo-bar", "z"])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == 200

        # JSONIndexType
        query = sqla.select(table_with_json.c.json_column["b"])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == 2

        query = sqla.select(table_with_json.c.json_column[10])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == 20

        query = sqla.select(table_with_json.c.json_column["foo-bar"])
        conn.execute(query)
        result = conn.execute(query)
        assert result.fetchall()[0][0] == {'z': 200}

    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize(
    'trino_connection,map_object,sqla_type',
    [
        ('memory', None, MAP(sqla.sql.sqltypes.String, sqla.sql.sqltypes.Integer)),
        ('memory', {}, MAP(sqla.sql.sqltypes.String, sqla.sql.sqltypes.Integer)),
        ('memory', {True: False, False: True}, MAP(sqla.sql.sqltypes.Boolean, sqla.sql.sqltypes.Boolean)),
        ('memory', {1: 1, 2: None}, MAP(sqla.sql.sqltypes.Integer, sqla.sql.sqltypes.Integer)),
        ('memory', {1.4: 1.4, math.inf: math.inf}, MAP(sqla.sql.sqltypes.Float, sqla.sql.sqltypes.Float)),
        ('memory', {1.4: 1.4, math.inf: math.inf}, MAP(sqla.sql.sqltypes.REAL, sqla.sql.sqltypes.REAL)),
        ('memory',
         {Decimal("1.2"): Decimal("1.2")},
         MAP(sqla.sql.sqltypes.DECIMAL(2, 1), sqla.sql.sqltypes.DECIMAL(2, 1))),
        ('memory', {"hello": "world"}, MAP(sqla.sql.sqltypes.String, sqla.sql.sqltypes.String)),
        ('memory', {"a   ": "a", "null": "n"}, MAP(sqla.sql.sqltypes.CHAR(4), sqla.sql.sqltypes.CHAR(1))),
        ('memory', {b'': b'eh?', b'\x00': None}, MAP(sqla.sql.sqltypes.BINARY, sqla.sql.sqltypes.BINARY)),
    ],
    indirect=['trino_connection']
)
def test_map_column(trino_connection, map_object, sqla_type):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()

    try:
        table_with_map = sqla.Table(
            'table_with_map',
            metadata,
            sqla.Column('id', sqla.Integer),
            sqla.Column('map_column', sqla_type),
            schema="test"
        )
        metadata.create_all(engine)
        ins = table_with_map.insert()
        conn.execute(ins, {"id": 1, "map_column": map_object})
        query = sqla.select(table_with_map)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (1, map_object)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize(
    'trino_connection,array_object,sqla_type',
    [
        ('memory', None, ARRAY(sqla.sql.sqltypes.String)),
        ('memory', [], ARRAY(sqla.sql.sqltypes.String)),
        ('memory', [True, False, True], ARRAY(sqla.sql.sqltypes.Boolean)),
        ('memory', [1, 2, None], ARRAY(sqla.sql.sqltypes.Integer)),
        ('memory', [1.4, 2.3, math.inf], ARRAY(sqla.sql.sqltypes.Float)),
        ('memory', [Decimal("1.2"), Decimal("2.3")], ARRAY(sqla.sql.sqltypes.DECIMAL(2, 1))),
        ('memory', ["hello", "world"], ARRAY(sqla.sql.sqltypes.String)),
        ('memory', ["a   ", "null"], ARRAY(sqla.sql.sqltypes.CHAR(4))),
        ('memory', [b'eh?', None, b'\x00'], ARRAY(sqla.sql.sqltypes.BINARY)),
    ],
    indirect=['trino_connection']
)
def test_array_column(trino_connection, array_object, sqla_type):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()

    try:
        table_with_array = sqla.Table(
            'table_with_array',
            metadata,
            sqla.Column('id', sqla.Integer),
            sqla.Column('array_column', sqla_type),
            schema="test"
        )
        metadata.create_all(engine)
        ins = table_with_array.insert()
        conn.execute(ins, {"id": 1, "array_column": array_object})
        query = sqla.select(table_with_array)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (1, array_object)
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    sqlalchemy_version() < "1.4",
    reason="columns argument to select() must be a Python list or other iterable"
)
@pytest.mark.parametrize(
    'trino_connection,row_object,sqla_type',
    [
        ('memory', None, ROW([('field1', sqla.sql.sqltypes.String),
                              ('field2', sqla.sql.sqltypes.String)])),
        ('memory', ('hello', 'world'), ROW([('field1', sqla.sql.sqltypes.String),
                                            ('field2', sqla.sql.sqltypes.String)])),
        ('memory', (True, False), ROW([('field1', sqla.sql.sqltypes.Boolean),
                                       ('field2', sqla.sql.sqltypes.Boolean)])),
        ('memory', (1, 2), ROW([('field1', sqla.sql.sqltypes.Integer),
                                ('field2', sqla.sql.sqltypes.Integer)])),
        ('memory', (1.4, float('inf')), ROW([('field1', sqla.sql.sqltypes.Float),
                                             ('field2', sqla.sql.sqltypes.Float)])),
        ('memory', (Decimal("1.2"), Decimal("2.3")), ROW([('field1', sqla.sql.sqltypes.DECIMAL(2, 1)),
                                                          ('field2', sqla.sql.sqltypes.DECIMAL(3, 1))])),
        ('memory', ("hello", "world"), ROW([('field1', sqla.sql.sqltypes.String),
                                            ('field2', sqla.sql.sqltypes.String)])),
        ('memory', ("a   ", "null"), ROW([('field1', sqla.sql.sqltypes.CHAR(4)),
                                          ('field2', sqla.sql.sqltypes.CHAR(4))])),
        ('memory', (b'eh?', b'oh?'), ROW([('field1', sqla.sql.sqltypes.BINARY),
                                          ('field2', sqla.sql.sqltypes.BINARY)])),
    ],
    indirect=['trino_connection']
)
def test_row_column(trino_connection, row_object, sqla_type):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()

    try:
        table_with_row = sqla.Table(
            'table_with_row',
            metadata,
            sqla.Column('id', sqla.Integer),
            sqla.Column('row_column', sqla_type),
            schema="test"
        )
        metadata.create_all(engine)
        ins = table_with_row.insert()
        conn.execute(ins, {"id": 1, "row_column": row_object})
        query = sqla.select(table_with_row)
        result = conn.execute(query)
        rows = result.fetchall()
        assert len(rows) == 1
        assert rows[0] == (1, row_object)
    finally:
        metadata.drop_all(engine)


@pytest.mark.parametrize('trino_connection', ['system'], indirect=True)
def test_get_catalog_names(trino_connection):
    engine, conn = trino_connection

    schemas = engine.dialect.get_catalog_names(conn)
    assert len(schemas) == 5
    assert set(schemas) == {"jmx", "memory", "system", "tpcds", "tpch"}


@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_get_table_comment(trino_connection):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))
    metadata = sqla.MetaData()

    try:
        sqla.Table(
            'table_with_id',
            metadata,
            sqla.Column('id', sqla.Integer),
            schema="test",
            # comment="This is a comment" TODO: Support comment creation through sqlalchemy api
        )
        metadata.create_all(engine)
        insp = sqla.inspect(engine)
        actual = insp.get_table_comment(table_name='table_with_id', schema="test")
        assert actual['text'] is None
    finally:
        metadata.drop_all(engine)


@pytest.mark.skipif(
    trino_version() < 395,
    reason="Memory connector supports column comments since Trino 395"
)
@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_get_columns_with_comments(trino_connection):
    engine, conn = trino_connection

    if not engine.dialect.has_schema(conn, "test"):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema("test"))

    table_name = "test.table_with_column_comments"
    try:
        conn.execute(sqla.text(
            f"CREATE TABLE {table_name} ("
            "id INTEGER COMMENT 'this is the id column', "
            "name VARCHAR"
            ")"
        ))
        columns = sqla.inspect(engine).get_columns(table_name='table_with_column_comments', schema="test")
        columns_by_name = {column['name']: column for column in columns}
        assert columns_by_name['id']['comment'] == 'this is the id column'
        assert columns_by_name['name']['comment'] is None
    finally:
        conn.execute(sqla.text(f"DROP TABLE IF EXISTS {table_name}"))


@pytest.mark.parametrize('trino_connection', ['memory/test'], indirect=True)
@pytest.mark.parametrize('schema', [None, 'test'])
def test_get_table_names(trino_connection, schema):
    engine, conn = trino_connection
    schema_name = schema or engine.dialect._get_default_schema_name(conn)
    metadata = sqla.MetaData(schema=schema_name)

    if not engine.dialect.has_schema(conn, schema_name):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema(schema_name))

    try:
        sqla.Table(
            'test_get_table_names',
            metadata,
            sqla.Column('id', sqla.Integer),
        )
        metadata.create_all(engine)
        view_name = schema_name + ".test_view"
        conn.execute(sqla.text(f"CREATE VIEW {view_name} AS SELECT * FROM test_get_table_names"))
        assert sqla.inspect(engine).get_table_names(schema_name) == ['test_get_table_names']
    finally:
        conn.execute(sqla.text(f"DROP VIEW IF EXISTS {view_name}"))
        metadata.drop_all(engine)


@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_get_table_names_raises(trino_connection):
    engine, _ = trino_connection

    with pytest.raises(sqla.exc.NoSuchTableError):
        sqla.inspect(engine).get_table_names(None)


@pytest.mark.parametrize('trino_connection', ['memory/test'], indirect=True)
@pytest.mark.parametrize('schema', [None, 'test'])
def test_get_view_names(trino_connection, schema):
    engine, conn = trino_connection
    schema_name = schema or engine.dialect._get_default_schema_name(conn)
    metadata = sqla.MetaData(schema=schema_name)

    if not engine.dialect.has_schema(conn, schema_name):
        with engine.begin() as connection:
            connection.execute(sqla.schema.CreateSchema(schema_name))

    try:
        sqla.Table(
            'test_table',
            metadata,
            sqla.Column('id', sqla.Integer),
        )
        metadata.create_all(engine)
        view_name = schema_name + ".test_get_view_names"
        conn.execute(sqla.text(f"CREATE VIEW {view_name} AS SELECT * FROM test_table"))
        assert sqla.inspect(engine).get_view_names(schema_name) == ['test_get_view_names']
    finally:
        conn.execute(sqla.text(f"DROP VIEW IF EXISTS {view_name}"))
        metadata.drop_all(engine)


@pytest.mark.parametrize('trino_connection', ['memory'], indirect=True)
def test_get_view_names_raises(trino_connection):
    engine, _ = trino_connection

    with pytest.raises(sqla.exc.NoSuchTableError):
        sqla.inspect(engine).get_view_names(None)


@pytest.mark.parametrize('trino_connection', ['system'], indirect=True)
@pytest.mark.skipif(trino_version() == 351, reason="version() not supported in older Trino versions")
def test_version_is_lazy(trino_connection):
    _, conn = trino_connection
    # The suite can run against a reused, long-lived cluster. Count queries relative to
    # what the server already has in its history.
    baseline = _num_queries_containing_string(conn, "SELECT version()")
    result = conn.execute(sqla.text("SELECT 1"))
    result.fetchall()
    num_queries = _num_queries_containing_string(conn, "SELECT version()")
    assert num_queries == baseline
    version_info = conn.dialect.server_version_info
    assert isinstance(version_info, tuple)
    num_queries = _num_queries_containing_string(conn, "SELECT version()")
    assert num_queries == baseline + 1
    # Reading server_version_info again should be served from the cache and must
    # not issue another SELECT version() query.
    version_info = conn.dialect.server_version_info
    assert isinstance(version_info, tuple)
    num_queries = _num_queries_containing_string(conn, "SELECT version()")
    assert num_queries == baseline + 1


def _num_queries_containing_string(connection, query_string):
    statement = sqla.text("select query from system.runtime.queries")
    result = connection.execute(statement)
    rows = result.fetchall()
    return len(list(filter(lambda rec: query_string in rec[0], rows)))


def _assert_no_lingering_query(cur, query_substring, timeout_seconds=10):
    # Cancellation moves a query to a terminal state asynchronously, so poll.
    non_terminal_states = {"QUEUED", "PLANNING", "STARTING", "RUNNING", "FINISHING", "WAITING_FOR_RESOURCES"}
    deadline = time.time() + timeout_seconds
    last_state = None
    while time.time() < deadline:
        # The "?" is rendered as a literal into this statement's own text. The second
        # predicate excludes it, or the query would always match its own running row.
        cur.execute(
            "SELECT state FROM system.runtime.queries "
            "WHERE query LIKE ? AND query NOT LIKE '%system.runtime.queries%' "
            "ORDER BY created DESC LIMIT 1",
            (f"%{query_substring}%",),
        )
        rows = cur.fetchall()
        if rows:
            last_state = rows[0][0]
            if last_state not in non_terminal_states:
                return
        time.sleep(0.5)
    if last_state is None:
        pytest.fail(f"no query matching {query_substring!r} appeared in system.runtime.queries")
    pytest.fail(
        f"query matching {query_substring!r} did not reach a terminal state within "
        f"{timeout_seconds}s (last observed state: {last_state})"
    )


@pytest.mark.skipif(trino_version() == 351, reason="Dynamic catalogs not supported")
def test_get_indexes_returns_empty_for_iceberg_table(run_trino):
    host, port = run_trino
    catalog_name = "test_iceberg"
    schema_name = "test_schema"
    table_name = "partitioned"

    conn = trino.dbapi.connect(host=host, port=port, user="test")
    try:
        cur = conn.cursor()
        cur.execute(
            f"CREATE CATALOG {catalog_name} USING iceberg "
            f"WITH (\"iceberg.catalog.type\" = 'TESTING_FILE_METASTORE', "
            f"\"hive.metastore.catalog.dir\" = 'file:///tmp/iceberg-test', "
            f"\"fs.native-local.enabled\" = 'true')"
        )
        cur.fetchall()
        cur.execute(f"CREATE SCHEMA {catalog_name}.{schema_name}")
        cur.fetchall()
        cur.execute(
            f"CREATE TABLE {catalog_name}.{schema_name}.{table_name} "
            f"(id INTEGER, year INTEGER) "
            f"WITH (partitioning = ARRAY['year'])"
        )
        cur.fetchall()
        cur.execute(
            f"INSERT INTO {catalog_name}.{schema_name}.{table_name} VALUES (1, 2023)"
        )
        cur.fetchall()

        engine = sqla.create_engine(
            f"trino://test@{host}:{port}/{catalog_name}",
            connect_args={"source": "test", "max_attempts": 1},
        )
        indexes = sqla.inspect(engine).get_indexes(table_name, schema=schema_name)
        assert indexes == []
        _assert_no_lingering_query(cur, f'{table_name}$partitions')
    finally:
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {catalog_name}.{schema_name}.{table_name}")
        cur.fetchall()
        cur.execute(f"DROP SCHEMA IF EXISTS {catalog_name}.{schema_name}")
        cur.fetchall()
        cur.execute(f"DROP CATALOG IF EXISTS {catalog_name}")
        cur.fetchall()
        conn.close()


@pytest.mark.skipif(trino_version() == 351, reason="Dynamic catalogs not supported")
@pytest.mark.parametrize("schema_name", ["test_schema", "test-schema"])
def test_get_indexes_returns_partitions_for_hive_table(run_trino, schema_name):
    host, port = run_trino
    catalog_name = "test_hive"
    table_name = "partitioned"

    conn = trino.dbapi.connect(host=host, port=port, user="test")
    try:
        cur = conn.cursor()
        cur.execute(
            f"CREATE CATALOG {catalog_name} USING hive "
            f"WITH (\"hive.metastore\" = 'file', "
            f"\"hive.metastore.catalog.dir\" = 'file:///tmp/hive-test', "
            f"\"fs.native-local.enabled\" = 'true')"
        )
        cur.fetchall()
        cur.execute(f"CREATE SCHEMA {catalog_name}.\"{schema_name}\"")
        cur.fetchall()
        cur.execute(
            f"CREATE TABLE {catalog_name}.\"{schema_name}\".{table_name} "
            f"(id INTEGER, name VARCHAR, region VARCHAR) "
            f"WITH (partitioned_by = ARRAY['name', 'region'])"
        )
        cur.fetchall()
        cur.execute(
            f"INSERT INTO {catalog_name}.\"{schema_name}\".{table_name} VALUES (1, 'alice', 'us-east')"
        )
        cur.fetchall()

        engine = sqla.create_engine(
            f"trino://test@{host}:{port}/{catalog_name}",
            connect_args={"source": "test", "max_attempts": 1},
        )
        indexes = sqla.inspect(engine).get_indexes(table_name, schema=schema_name)
        assert len(indexes) == 1
        assert indexes[0]["name"] == "partition"
        assert indexes[0]["column_names"] == ["name", "region"]
        _assert_no_lingering_query(cur, f'{table_name}$partitions')
    finally:
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {catalog_name}.\"{schema_name}\".{table_name}")
        cur.fetchall()
        cur.execute(f"DROP SCHEMA IF EXISTS {catalog_name}.\"{schema_name}\"")
        cur.fetchall()
        cur.execute(f"DROP CATALOG IF EXISTS {catalog_name}")
        cur.fetchall()
        conn.close()


ISOLATION_LEVELS = ["AUTOCOMMIT", "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"]

INVALID_ISOLATION_LEVEL_MESSAGE = (
    "Invalid value 'BOGUS' for isolation_level. Valid isolation levels for 'trino' are "
    "AUTOCOMMIT, READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE"
)


def create_engine_with_one_connection(run_trino, url_isolation_level=None, **kwargs):
    host, port = run_trino
    url = trino_url(host=host, port=port, user="test", catalog="system", source="test",
                    isolation_level=url_isolation_level)
    return sqla.create_engine(url, connect_args={"max_attempts": 1}, pool_size=1, max_overflow=0, **kwargs)


def assert_isolation_level(conn, level):
    assert conn.get_isolation_level() == level
    assert conn.execute(sqla.text("SELECT 1")).fetchall() == [(1,)]
    transaction = conn.connection.transaction
    if level == "AUTOCOMMIT":
        assert transaction is None
        return
    rows = conn.execute(sqla.text(
        "SELECT transaction_id, auto_commit_context FROM system.runtime.transactions "
        f"WHERE transaction_id = '{transaction.id}'"
    )).fetchall()
    assert rows == [(transaction.id, False)]


@pytest.mark.parametrize("level", ISOLATION_LEVELS)
def test_create_engine_isolation_level(run_trino, level):
    engine = create_engine_with_one_connection(run_trino, isolation_level=level)
    with engine.connect() as conn:
        assert conn.default_isolation_level == level
        assert_isolation_level(conn, level)


@pytest.mark.parametrize(
    "url_isolation_level, level",
    [
        ("AUTOCOMMIT", "AUTOCOMMIT"),
        ("READ UNCOMMITTED", "READ UNCOMMITTED"),
        ("READ COMMITTED", "READ COMMITTED"),
        ("REPEATABLE READ", "REPEATABLE READ"),
        ("SERIALIZABLE", "SERIALIZABLE"),
        ("repeatable_read", "REPEATABLE READ"),
    ],
)
def test_url_isolation_level(run_trino, url_isolation_level, level):
    engine = create_engine_with_one_connection(run_trino, url_isolation_level=url_isolation_level)
    with engine.connect() as conn:
        assert conn.default_isolation_level == level
        assert_isolation_level(conn, level)


@pytest.mark.parametrize("level", ISOLATION_LEVELS)
def test_execution_options_isolation_level(run_trino, level):
    engine = create_engine_with_one_connection(run_trino)
    with engine.connect() as conn:
        assert_isolation_level(conn.execution_options(isolation_level=level), level)
    with engine.connect() as conn:
        assert_isolation_level(conn, "AUTOCOMMIT")


@pytest.mark.parametrize(
    "engine_isolation_level, level",
    [
        ("SERIALIZABLE", "SERIALIZABLE"),
        ("repeatable_read", "REPEATABLE READ"),
    ],
)
def test_execution_options_isolation_level_resets_to_engine_isolation_level(run_trino, engine_isolation_level, level):
    engine = create_engine_with_one_connection(run_trino, isolation_level=engine_isolation_level)
    with engine.connect() as conn:
        assert_isolation_level(conn.execution_options(isolation_level="AUTOCOMMIT"), "AUTOCOMMIT")
    with engine.connect() as conn:
        assert_isolation_level(conn, level)


def test_create_engine_invalid_isolation_level(run_trino):
    engine = create_engine_with_one_connection(run_trino, isolation_level="bogus")
    with pytest.raises(sqla.exc.ArgumentError) as error:
        engine.connect()
    assert str(error.value) == INVALID_ISOLATION_LEVEL_MESSAGE


def test_url_invalid_isolation_level(run_trino):
    with pytest.raises(sqla.exc.ArgumentError) as error:
        create_engine_with_one_connection(run_trino, url_isolation_level="bogus")
    assert str(error.value) == INVALID_ISOLATION_LEVEL_MESSAGE


def test_execution_options_invalid_isolation_level(run_trino):
    engine = create_engine_with_one_connection(run_trino)
    with engine.connect() as conn:
        with pytest.raises(sqla.exc.ArgumentError) as error:
            conn.execution_options(isolation_level="bogus")
        assert str(error.value) == INVALID_ISOLATION_LEVEL_MESSAGE
        assert_isolation_level(conn, "AUTOCOMMIT")
