-- Database: exam_nitin

-- Query 1: top 3 customers by delivered amount.
SELECT customer_id, SUM(amount) AS delivered_amount
FROM curated_orders
WHERE status = 'DELIVERED'
GROUP BY customer_id
ORDER BY delivered_amount DESC
LIMIT 3;
-- Answer: C01 = 650.00, C05 = 220.00, C02 = 210.50

-- Query 2: total delivered amount for 1 to 3 Nov 2026.
SELECT SUM(amount) AS total_delivered_amount
FROM curated_orders
WHERE status = 'DELIVERED'
  AND order_date BETWEEN '2026-11-01' AND '2026-11-03';
-- Answer: 1155.50
