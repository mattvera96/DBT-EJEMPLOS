{{ config(
    external_location = 's3://dp-prod-lake/' ~ (
        'dev/stk_loyalty_tier_diario' if target.name == 'dev'
        else 'ueno/common/stk_loyalty_configuration_tier_diario'
    ),
    partition_by = ['partition_date'],
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    on_schema_change = 'append_new_columns',
    lf_tags_config = { 
        'enabled': true,
        'tags_columns': {
            'Classification': {
                'Private': [
                    'business_units',
                    'description',
                    'id',
                    'level',
                    'level_type',
                    'lower_bound',
                    'status',
                    'upper_bound',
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

WITH gv_loyalty_configuration_tier AS (
    SELECT 
        business_units,
        description,
        id,
        level,
        level_type,
        lower_bound,
        status,
        upper_bound,
        partition_date,
        date_time 
    FROM {{ source('gv_staging', 'gv_loyalty_configuration_tier') }}
    WHERE 1 = 1
    {% if is_incremental() %}
        AND CAST(SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE) >= date_add('day', -3, current_date)
    {% else %}
        AND CAST(SUBSTR(CAST(date_time AS VARCHAR), 1, 10) AS DATE) >= DATE '2025-04-01'
    {% endif %}
)

SELECT
    business_units,
    description,
    id,
    level,
    level_type,
    lower_bound,
    status,
    upper_bound,
    partition_date
FROM gv_loyalty_configuration_tier