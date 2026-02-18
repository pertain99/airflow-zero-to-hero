-- models/staging/stg_orders.sql
SELECT
    id AS order_id,
    user_id AS customer_id,
    order_date,
    status,
    amount AS order_amount,
    CURRENT_TIMESTAMP AS _loaded_at
FROM {{ source('raw', 'orders') }}
WHERE order_date IS NOT NULL
