{ { config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_ben_affiliation_diario' if target.name == 'dev'
        else 'ueno/common/stk_ben_affiliation_diario'
    ),
    partitioned_by = ['partition_date'],
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    on_schema_change = 'append_new_columns',
    lf_tags_config = { 'enabled': true,
    'tags_columns': { 'Classification': { 'Private': [
                    'date_time',
                    'partition_key',
                    'event_type',
                    'idempotency_key',
                    'sort_key',
                    'version',
                    'operation',
                    'entity_type',
                    'user_id',
                    'status',
                    'segment',
                    'created_at',
                    'business_units_raw',
                    'business_units_list',
                    'data',
                    'partition_date'
                ] } } },
    tags = { 'status': (
        'Non-Productive' if target.name == 'dev'
        else 'open'
    ),
    'Central Data': 'Central Data' }
) } } WITH gv_loyalty_affiliation_nrt AS (
    SELECT date_time,
        partition_key,
        event_type,
        idempotency_key,
        sort_key,
        version,
        operation,
        -- Extracción de datos del JSON
        json_extract_scalar(data, '$.entity_type') AS entity_type,
        json_extract_scalar(data, '$.user_id') AS user_id,
        json_extract_scalar(data, '$.status') AS status,
        json_extract_scalar(data, '$.segment') AS segment,
        json_extract_scalar(data, '$.created_at') AS created_at,
        -- Manejo del ARRAY 'business_units'
        json_extract(data, '$.business_units') AS business_units_raw,
        array_join(
            CAST(
                json_extract(data, '$.business_units') AS ARRAY(VARCHAR)
            ),
            ', '
        ) AS business_units_list,
        data,
        -- Creación de la columna de partición
        SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS partition_date
    FROM { { source('gv_staging', 'gv_loyalty_affiliation_nrt') } }
    WHERE 1 = 1 { % if is_incremental() % } -- Filtro incremental para capturar solo los cambios recientes
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= date_add('day', -3, current_date) { %
        else % } -- Carga histórica inicial
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= DATE '2025-04-01' { % endif % }
)
SELECT date_time,
    partition_key,
    event_type,
    idempotency_key,
    sort_key,
    version,
    operation,
    entity_type,
    user_id,
    status,
    segment,
    created_at,
    business_units_raw,
    business_units_list,
    data,
    partition_date
FROM gv_loyalty_affiliation_nrt