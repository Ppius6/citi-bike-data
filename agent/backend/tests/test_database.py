from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import database
from database import MAX_ROWS_RETURNED, execute_sql_query, validate_sql


@pytest.mark.parametrize('query', [
    '', 'SELECT 1; SELECT 2', 'DROP TABLE gold.fact_trips',
    'INSERT INTO gold.fact_trips SELECT 1',
    'WITH x AS (DELETE FROM gold.fact_trips RETURNING *) SELECT * FROM x',
    'SELECT * FROM silver.silver_trips', 'SELECT * FROM agent.memory',
    'SELECT * FROM system.tables', 'SELECT * FROM fact_trips',
    "SELECT * FROM url('http://example.com')",
    "SELECT * FROM remote('example.com', 'gold', 'fact_trips')",
    "SELECT dictGet('secret', 'value', 1)",
    "SELECT * FROM gold.fact_trips INTO OUTFILE '/tmp/results'",
    'SELECT * FROM gold.fact_trips SETTINGS max_execution_time=0',
    'SELECT * FROM gold.fact_trips FORMAT CSV',
    'WITH fact_trips AS (SELECT * FROM agent.memory) SELECT * FROM fact_trips',
    'SELECT * FROM gold.fact_trips UNION ALL SELECT * FROM agent.memory',
    'WITH x AS (SELECT 1) SELECT * FROM silver.x',
])
def test_unsafe_query_never_reaches_database(query):
    with patch('database._get_client') as get_client:
        result = execute_sql_query(query)
    assert result.status == 'error'
    get_client.assert_not_called()


@pytest.mark.parametrize('query', [
    'SELECT 1;', 'select 1', "SELECT '; DROP TABLE' AS text",
    '/* comment */ SELECT inserted_at, updated_by FROM gold.fact_trips',
    'WITH x AS (SELECT * FROM gold.fact_trips) SELECT count() FROM x',
    'SELECT * FROM (SELECT * FROM marts.mart_city_flow) x',
    'SELECT count() FROM gold.fact_trips UNION ALL SELECT count() FROM marts.daily_ride_summary',
    'SELECT sum(ride_distance_sum) / nullIf(sum(ride_distance_count), 0) FROM marts.daily_ride_summary',
    "SELECT quantile(0.95)(ride_duration_minutes) FROM gold.fact_trips",
    "SELECT count() FROM gold.fact_trips WHERE toDate(started_at) BETWEEN '2024-10-05' AND '2024-10-06'",
    'SELECT toStartOfMonth(started_at), count() FROM gold.fact_trips GROUP BY 1',
    'SELECT count() FROM gold.fact_trips WHERE started_at >= now() - INTERVAL 30 DAY',
])
def test_valid_analytics_queries(query):
    validate_sql(query)


def test_cte_sources_are_resolved_not_guessed_from_names():
    _, sources = validate_sql('WITH x AS (SELECT * FROM gold.fact_trips) SELECT count() FROM x')
    assert sources == ['gold.fact_trips']


def test_result_limit_applies_on_server_and_reports_truncation():
    client = MagicMock()
    client.query.return_value = SimpleNamespace(
        result_rows=[(i,) for i in range(MAX_ROWS_RETURNED + 1)], column_names=['x'])
    with patch('database._get_client', return_value=client):
        result = execute_sql_query('SELECT ride_id FROM gold.fact_trips', timeout=4)
    assert result.status == 'ok' and result.truncated
    assert len(result.rows) == MAX_ROWS_RETURNED
    sql, = client.query.call_args.args
    settings = client.query.call_args.kwargs['settings']
    assert sql.endswith('LIMIT 51')
    assert settings['max_execution_time'] == 4
    assert settings['max_result_rows'] == 51
    assert settings['result_overflow_mode'] == 'throw'
    assert settings['max_memory_usage'] > 0
    client.close.assert_called_once()


def test_empty_and_failure_are_distinct_and_failure_hides_internal_details():
    client = MagicMock()
    client.query.return_value = SimpleNamespace(result_rows=[], column_names=['x'])
    with patch('database._get_client', return_value=client):
        assert execute_sql_query('SELECT 1 WHERE 0').status == 'empty'
        client.query.side_effect = RuntimeError('secret.internal.host credential')
        result = execute_sql_query('SELECT 1')
    assert result.status == 'error'
    assert 'secret.internal' not in result.error


def test_schema_refreshes_after_ttl_and_coverage_comes_from_facts(monkeypatch):
    monkeypatch.setattr(database, '_schema_context', None)
    monkeypatch.setattr(database, '_schema_expires_at', 0)
    clock = [0]
    monkeypatch.setattr(database, 'monotonic', lambda: clock[0])
    client = MagicMock()
    columns = [('gold', 'fact_trips', 'ride_id', 'String', 'Natural key')]
    bounds = [(date(2024, 10, 5), date(2024, 10, 6), 3)]
    client.query.side_effect = [SimpleNamespace(result_rows=rows)
                                for rows in [columns, [], [], [], [], bounds,
                                             columns + [('gold', 'fact_trips', 'new_column', 'Int32', '')],
                                             [], [], [], [], bounds]]
    with patch('database._get_client', return_value=client) as factory:
        first = database.get_schema_context()
        assert database.get_schema_context() is first
        factory.assert_called_once()
        clock[0] = 301
        second = database.get_schema_context()
    assert first.version != second.version
    assert 'new_column' in second.text
    assert '2024-10-06' in second.text
    assert any('FROM gold.fact_trips' in call.args[0] for call in client.query.call_args_list)


def test_memory_is_optional_without_credentials():
    with patch('database._get_client') as client:
        assert database.retrieve_memory('q', 'v') == []
        assert not database.save_memory('q', 'SELECT 1', 'v')
    client.assert_not_called()


def test_memory_threshold_version_and_deduplication(monkeypatch):
    monkeypatch.setenv('AI_MEMORY_PASSWORD', 'test-memory')
    memory = MagicMock()
    memory.embed_text.return_value = [0.1, 0.2]
    client = MagicMock()
    client.query.return_value = SimpleNamespace(result_rows=[('near', 'SELECT 1', 0.1),
                                                             ('far', 'SELECT 2', 0.9)])
    with patch.dict('sys.modules', memory=memory), patch('database._get_client', return_value=client) as factory:
        assert [row['question'] for row in database.retrieve_memory('q', 'schema-v2')] == ['near']
        factory.assert_called_with(memory=True)
        assert client.query.call_args.kwargs['parameters']['version'] == 'schema-v2'
        assert client.query.call_args.kwargs['parameters']['retention_months'] == 12
        assert 'created_at >=' in client.query.call_args.args[0]
        assert 'validated = 1' in client.query.call_args.args[0]
        assert 'GROUP BY question, query' in client.query.call_args.args[0]
        client.query.return_value = SimpleNamespace(result_rows=[(1,)])
        assert database.save_memory('q', 'SELECT 1', 'schema-v2')
        client.insert.assert_not_called()


def test_embedding_failure_does_not_break_chat(monkeypatch):
    monkeypatch.setenv('AI_MEMORY_PASSWORD', 'test-memory')
    memory = MagicMock()
    memory.embed_text.side_effect = RuntimeError('model unavailable')
    with patch.dict('sys.modules', memory=memory), patch('database._get_client'):
        assert database.retrieve_memory('q', 'v') == []


def _refresh_schema_sequence(monkeypatch, schemas):
    """Refresh the schema once per entry, each past the cache TTL; return versions and purges."""
    monkeypatch.setenv('AI_MEMORY_PASSWORD', 'test-memory')
    monkeypatch.setattr(database, '_schema_context', None)
    monkeypatch.setattr(database, '_schema_expires_at', 0)
    monkeypatch.setattr(database, '_confirmed_version', None)
    monkeypatch.setattr(database, '_purge_candidate', None)
    clock = [0]
    monkeypatch.setattr(database, 'monotonic', lambda: clock[0])
    bounds = [(date(2024, 10, 5), date(2024, 10, 6), 3)]
    client = MagicMock()
    client.query.side_effect = [SimpleNamespace(result_rows=rows)
                                for schema in schemas
                                for rows in [schema, [], [], [], [], bounds]]
    versions = []
    with patch('database._get_client', return_value=client):
        for _ in schemas:
            versions.append(database.get_schema_context().version)
            clock[0] += database.SCHEMA_CACHE_SECONDS + 1
    purged = [call.kwargs['parameters']['version'] for call in client.command.call_args_list]
    return versions, purged, client


COLUMNS = [('gold', 'fact_trips', 'ride_id', 'String', '')]
CHANGED = COLUMNS + [('gold', 'fact_trips', 'new_column', 'Int32', '')]


def test_outdated_memory_is_purged_once_a_new_schema_version_holds(monkeypatch):
    versions, purged, client = _refresh_schema_sequence(
        monkeypatch, [COLUMNS, COLUMNS, CHANGED, CHANGED])
    assert purged == [versions[0], versions[2]]
    assert 'ALTER TABLE agent.memory DELETE' in client.command.call_args.args[0]


def test_schema_version_seen_once_never_purges_memory(monkeypatch):
    # A version that appears for one refresh (for example mid dbt rebuild) and
    # then reverts must not delete saved examples.
    versions, purged, _ = _refresh_schema_sequence(
        monkeypatch, [COLUMNS, COLUMNS, CHANGED, COLUMNS, COLUMNS])
    assert purged == [versions[0]]


def test_schema_query_excludes_dbt_build_tables(monkeypatch):
    _, _, client = _refresh_schema_sequence(monkeypatch, [COLUMNS])
    columns_sql = client.query.call_args_list[0].args[0]
    assert "position(table, '__dbt_') = 0" in columns_sql


@pytest.mark.parametrize('where', [
    't.date_key = 1 OR t.date_key = 2',
    'xor(t.date_key = 1, t.date_key = 2)',
    'EXISTS (SELECT 1 FROM gold.dim_date)',
    'toDayOfWeek(t.started_at) = 1',
    'toInt32(t.date_key) = 1 AND toUInt8(t.weather_code) = 1',
    'toString(t.date_key) = intDiv(t.date_key, 100) OR modulo(t.date_key, 7) = 0',
    'toFloat32(t.date_key) > 0 AND toStartOfHour(t.started_at) IS NOT NULL',
])
def test_basic_read_only_sql_is_allowed(where):
    validate_sql(f'SELECT count() FROM gold.fact_trips t WHERE {where}')


def test_exists_subquery_still_restricted_to_analytics_tables():
    with pytest.raises(ValueError):
        validate_sql('SELECT 1 FROM gold.fact_trips WHERE EXISTS (SELECT 1 FROM system.users)')


@pytest.mark.parametrize('server_error, expected', [
    ("Code: 47. DB::Exception: Unknown expression identifier 's.city' in scope SELECT s.city "
     "FROM x. Maybe you meant: ['ds.city']. (UNKNOWN_IDENTIFIER) (for url http://clickhouse:8123)",
     ["Unknown column or alias 's.city'", "Did you mean: 'ds.city'"]),
    ("Code: 47. DB::Exception: Identifier 'dd.date' cannot be resolved from table with name dd. "
     "Maybe you meant: ['dd.day']. (UNKNOWN_IDENTIFIER)",
     ["Unknown column or alias 'dd.date'", "'dd.day'"]),
    ("Code: 158. DB::Exception: Limit for rows (controlled by 'max_rows_to_read' setting) "
     "exceeded, max rows: 20.00 million", ['resource limits']),
    ("Code: 62. DB::Exception: Syntax error: failed at position 12", ['syntax error']),
])
def test_database_errors_become_repair_hints_without_server_details(server_error, expected):
    client = MagicMock()
    client.query.side_effect = RuntimeError(server_error)
    with patch('database._get_client', return_value=client):
        result = execute_sql_query('SELECT count() FROM gold.fact_trips')
    assert result.status == 'error'
    for text in expected:
        assert text in result.error
    for leak in ('http://', 'clickhouse:8123', 'max_rows_to_read', 'in scope', 'position'):
        assert leak not in result.error


def test_unclassified_error_text_is_not_echoed():
    client = MagicMock()
    client.query.side_effect = RuntimeError("Code: 999. secret.internal.host identifier 'x' ")
    with patch('database._get_client', return_value=client):
        result = execute_sql_query('SELECT count() FROM gold.fact_trips')
    assert result.error == database.GENERIC_QUERY_ERROR
