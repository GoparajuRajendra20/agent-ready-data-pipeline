SELECT COUNT(*) AS total_records, COUNT(DISTINCT customer_id) AS unique_customers,
       ROUND(MIN(total_amount), 2) AS min_order,
       ROUND(MAX(total_amount), 2) AS max_order,
       ROUND(AVG(total_amount), 2) AS avg_order,
       MIN(order_date) AS earliest_order, MAX(order_date) AS latest_order
FROM workshop_db.orders;
