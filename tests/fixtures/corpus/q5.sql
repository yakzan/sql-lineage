-- q5.sql: different domain (products/categories/inventory). Appears once -> noise.
SELECT
    p.id AS product_id,
    p.name AS product_name,
    c.name AS category_name,
    i.warehouse_id,
    i.quantity_on_hand,
    i.quantity_reserved,
    (i.quantity_on_hand - i.quantity_reserved) AS available
FROM products p
JOIN categories c ON p.category_id = c.id
LEFT JOIN inventory i ON p.id = i.product_id
WHERE p.is_active = true
  AND i.warehouse_id IS NOT NULL
