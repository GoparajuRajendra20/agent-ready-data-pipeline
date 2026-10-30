SELECT COUNT(*) AS total_records, ROUND(SUM(total_amount), 2) AS revenue,
       COUNT(CASE WHEN total_amount <= 0 OR total_amount IS NULL THEN 1 END) AS invalid_amounts,
       COUNT(CASE WHEN customer_id IS NULL OR trim(customer_id) = '' THEN 1 END) AS null_customers
FROM workshop_db.orders;
