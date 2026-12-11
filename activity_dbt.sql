{ { config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_ben_activity_diario' if target.name == 'dev'
        else 'ueno/common/stk_ben_activity_diario'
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
                        'tx_type',
                        'status',
                        'movement_type',
                        'amount',
                        'business_unit_id',
                        'rule_id',
                        'source',
                        'created_at',
                        'expiration_date',
                        'event_id',
                        'expiration_tx_id',
                        'parent_tx_id',
                        'metadata_batch',
                        'metadata_external_id',
                        'data',
                        'partition_date'
                    ],
    'Confidential Sensitive IIP': [
                        
                    ],
    },
    },
    'tags': { 'status': (
        'Non-Productive' if target.name == 'dev'
        else 'open'
    ),
    'Central Data': 'Central Data' },
    }
) } } WITH gv_loyalty_activity_nrt AS (
    SELECT date_time,
        partition_key,
        event_type,
        idempotency_key,
        sort_key,
        version,
        operation,
        -- Extracción de datos del JSON
        json_extract_scalar(data, '$.entity_type') AS entity_type,
        json_extract_scalar(data, '$.tx_type') AS tx_type,
        json_extract_scalar(data, '$.status') AS status,
        json_extract_scalar(data, '$.movement_type') AS movement_type,
        CAST(
            json_extract_scalar(data, '$.amount') AS DECIMAL(18, 2)
        ) AS amount,
        json_extract_scalar(data, '$.business_unit_id') AS business_unit_id,
        json_extract_scalar(data, '$.rule_id') AS rule_id,
        json_extract_scalar(data, '$.source') AS source,
        -- Campos de tiempo y referencias
        json_extract_scalar(data, '$.created_at') AS created_at,
        json_extract_scalar(data, '$.expiration_date') AS expiration_date,
        json_extract_scalar(data, '$.event_id') AS event_id,
        json_extract_scalar(data, '$.expiration_tx_id') AS expiration_tx_id,
        json_extract_scalar(data, '$.parent_tx_id') AS parent_tx_id,
        -- Extracción de metadatos
        json_extract_scalar(data, '$.metadata.batch') AS metadata_batch,
        json_extract_scalar(data, '$.metadata.external_id') AS metadata_external_id,
        data,
        -- Creación de la columna de partición
        SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS partition_date
    FROM { { source('gv_staging', 'gv_loyalty_activity_nrt') } }
    WHERE 1 = 1 --partition_key = 'MEMBER#loy-32pbSmuY4guB9pthqoJmTQltIb1'
        { % if is_incremental() % } -- Filtro incremental: solo trae datos nuevos para no procesar toda la historia siempre
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= date_add('day', -3, current_date) { %
        else % } -- Filtro inicial si quieres limitar la carga histórica la primera vez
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
    entity_type,
    tx_type,
    status,
    movement_type,
    amount,
    business_unit_id,
    rule_id source,
    created_at,
    expiration_date,
    event_id,
    expiration_tx_id,
    parent_tx_id,
    metadata_batch,
    metadata_external_id,
    data,
    partition_date
FROM gv_loyalty_activity_nrt