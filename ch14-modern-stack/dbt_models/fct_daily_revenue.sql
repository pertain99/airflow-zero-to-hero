-- models/marts/fct_daily_revenue.sql
SELECT
    DATE_TRUNC('day', order_date) AS revenue_date,
    COUNT(DISTINCT order_id) AS total_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    SUM(order_amount) AS gross_revenue,
    AVG(order_amount) AS avg_order_value
FROM {{ ref('stg_orders') }}
WHERE status != 'cancelled'
GROUP BY 1
