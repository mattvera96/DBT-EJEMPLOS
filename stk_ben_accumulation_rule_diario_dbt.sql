{ { config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_ben_affiliation_diario' if target.name == 'dev'
        else 'ueno/common/stk_ben_configuration_accumulation_rule'
    ),
    partitioned_by = ['partition_date'],
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    on_schema_change = 'append_new_columns',
    lf_tags_config = { 'enabled': true,
   'tags_columns': {
    'Classification': {
        'Private': [
            '_id',
            'applicable_event_types',
            'description',
            'expiration_window',
            'max_limit',
            'name',
            'points',
            'rule_type',
            'status',
            'partition_date',
            'points_type',
            'points_value',
            'points_field',
            'expiration_type',
            'expiration_days'
                ] } } },
    tags = { 'status': (
        'Non-Productive' if target.name == 'dev'
        else 'open'
    ),
    'Central Data': 'Central Data' }
) } }

WITH gv_loyalty_configuration_accumulation_rule AS (
    SELECT 
        -- campos normales
        _id,
        applicable_event_types,
        description,
        expiration_window,
        max_limit,
        name,
        points,
        rule_type,
        status,
        partition_date,
        
        -- Extracción de JSON: points
        json_extract_scalar(points, '$.type') AS points_type,
        json_extract_scalar(points, '$.value') AS points_value,
        json_extract_scalar(points, '$.field') AS points_field,
        -- Extracción de JSON: expiration_window
        json_extract_scalar(expiration_window, '$.type') AS expiration_type,
        json_extract_scalar(expiration_window, '$.value') AS expiration_days
    FROM { { source('gv_staging', 'gv_loyalty_configuration_accumulation_rule') } }
    WHERE 1 = 1 { % if is_incremental() % } -- Filtro incremental para capturar solo los cambios recientes
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= date_add('day', -3, current_date) { %
        else % } -- Carga histórica inicial
        AND CAST(
            SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE
        ) >= DATE '2025-04-01' { % endif % }
)
SELECT
        _id,
        applicable_event_types,
        description,
        expiration_window,
        max_limit,
        name,
        points,
        rule_type,
        status,
        partition_date,
        points_type,
        points_value,
        points_field,
        expiration_type,
        expiration_days
FROM gv_loyalty_configuration_accumulation_rule