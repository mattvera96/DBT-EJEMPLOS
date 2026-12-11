{ { config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_ben_event_diario' if target.name == 'dev'
        else 'ueno/common/stk_ben_event_diario'
    ),
    partitioned_by = ['partition_date'],
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    on_schema_change = 'append_new_columns',
    lf_tags_config = { 'enabled': true,
    'tags_columns': { 'Classification': { 'Private': [
                    'date_time',
                    'idempotency_key',
                    'event_type', 
                    'member_id', 
                    'amount', 
                    'business_unit_id', 
                    'event_type_id',
                    'is_refund',
                    'reported_date', 
                    'metadata_external_id', 
                    'batch_id',
                    'partition_date'
                ] } } },
    tags = { 'status': (
        'Non-Productive' if target.name == 'dev'
        else 'open'
    ),
    'Central Data': 'Central Data' }
) } } WITH gv_loyalty_event_nrt AS (
    SELECT date_time,
        partition_key,
        event_type,
        idempotency_key,
        sort_key,
        version,
        operation,
        -- Al ser un Array [{}], usamos json_extract con [0] antes del scalar
        CAST(
            json_extract_scalar(data, '$[0].amount') AS DECIMAL(18, 2)
        ) AS amount,
        json_extract_scalar(data, '$[0].member_id') AS member_id,
        json_extract_scalar(data, '$[0].business_unit_id') AS business_unit_id,
        json_extract_scalar(data, '$[0].event_type_id') AS event_type_id,
        json_extract_scalar(data, '$[0].is_refund') AS is_refund,
        json_extract_scalar(data, '$[0].reported_date') AS reported_date,
        json_extract_scalar(data, '$[0].batch') AS batch_id,
        -- Metadatos anidados dentro del primer elemento del array
        json_extract_scalar(data, '$[0].metadata.external_id') AS metadata_external_id,
        data,
        -- Columna de partición
        SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS partition_date
    FROM { { source('gv_staging', 'gv_loyalty_event_nrt') } }
    WHERE 1 = 1 { % if is_incremental() % }
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= date_add('day', -3, current_date) { %
        else % }
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= DATE '2026-04-01' { % endif % }
)
SELECT date_time,
    partition_key,
    event_type,
    idempotency_key,
    sort_key,
    version,
    operation,
    amount,
    member_id,
    business_unit_id,
    event_type_id,
    is_refund,
    reported_date,
    batch_id,
    metadata_external_id,
    data,
    partition_date
FROM gv_loyalty_event_nrt