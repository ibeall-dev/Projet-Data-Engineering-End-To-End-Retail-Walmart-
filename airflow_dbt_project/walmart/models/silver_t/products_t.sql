-- La config de matérialisation pour le chargement incrémentiel des données de la table "orders" depuis la source "walmart_databricks" vers le schéma "silver_t".

{{ config(
    materialized='incremental',
    unique_key='product_id',
) }}

SELECT
    *,
    current_timestamp() AS processed_at
FROM
    {{ source('walmart_databricks', 'products') }}


{% if is_incremental() %}
    WHERE updated_timestamp > (
        SELECT COALESCE(MAX(updated_timestamp), TIMESTAMP '1900-01-01')
        FROM {{ this }}
    )
{% endif %}
