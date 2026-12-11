{{ config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_loyalty_level_history_diario' if target.name == 'dev'
        else 'ueno/common/stk_loyalty_level_history_diario'
    ),
    partitioned_by = ['partition_date'],
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    on_schema_change = 'append_new_columns',
    lf_tags_config = { 
        'enabled': true,
        'tags_columns': {
            'Classification': {
                'Private': [
                    'date_time',
                    'partition_key',
                    'event_type',
                    'idempotency_key',
                    'created_at',
                    'entity_type',
                    'level_type',
                    'new_level',
                    'previous_level',
                    'reason',
                    'data',
                    'sort_key',
                    'version',
                    'operation',
                    'partition_date'
                ]
            }
        }
    },
    tags = { 
        'status': ('Non-Productive' if target.name == 'dev' else 'open'),
        'Central Data': 'Central Data' 
    }
) }}

WITH level_history_nrt AS (
    SELECT 
        date_time,
        partition_key,
        event_type,
        idempotency_key,
        -- Extracción de JSON 'data'
        json_extract_scalar(data, '$.created_at') AS created_at,
        json_extract_scalar(data, '$.entity_type') AS entity_type,
        json_extract_scalar(data, '$.level_type') AS level_type,
        CAST(json_extract_scalar(data, '$.new_level') AS INTEGER) AS new_level,
        CAST(json_extract_scalar(data, '$.previous_level') AS INTEGER) AS previous_level,
        json_extract_scalar(data, '$.reason') AS reason,
        data,
        sort_key,
        version,
        operation,
        CAST(SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE) AS partition_date
    FROM {{ source('gv_staging', 'gv_loyalty_level_history_nrt') }}
    WHERE 1 = 1
    {% if is_incremental() %}
        -- Lógica incremental para capturar cambios de los últimos 3 días
        AND CAST(SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE) >= date_add('day', -3, current_date)
    {% else %}
        -- Carga histórica inicial
        AND CAST(SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE) >= DATE '2025-04-01'
    {% endif %}
)

SELECT
    date_time,
    partition_key,
    event_type,
    idempotency_key,
    created_at,
    entity_type,
    level_type,
    new_level,
    previous_level,
    reason,
    data,
    sort_key,
    version,
    operation,
    partition_date
FROM level_history_nrt