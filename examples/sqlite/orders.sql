.headers on
.mode column
SELECT orders.id, user_id, users.name AS customer, status, printf('$%.2f', total) AS total
FROM orders JOIN users ON users.id = orders.user_id
ORDER BY orders.id
LIMIT 5;
