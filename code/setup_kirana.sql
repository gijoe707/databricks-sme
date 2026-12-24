-- KiranaKart sample data. Fictional. Safe to run on Databricks Free Edition or any Spark 4 session.
-- Creates temporary views. To persist: CREATE TABLE kirana_dev.practice.orders AS SELECT * FROM orders;

CREATE OR REPLACE TEMPORARY VIEW customers AS
SELECT CAST(customer_id AS INT) AS customer_id, CAST(name AS STRING) AS name, CAST(email AS STRING) AS email, CAST(city AS STRING) AS city, CAST(signup_date AS DATE) AS signup_date, CAST(referred_by AS INT) AS referred_by
FROM VALUES
  (1, 'Asha Rao', 'asha@example.com', 'Bengaluru', '2026-06-03', NULL),
  (2, 'Vikram Shah', 'vikram@example.com', 'Mumbai', '2026-06-10', 1),
  (3, 'Meera Nair', 'meera@example.com', 'Bengaluru', '2026-07-01', 1),
  (4, 'Imran Khan', 'imran@example.com', 'Hyderabad', '2026-07-15', 2),
  (5, 'Divya Menon', NULL, 'Bengaluru', '2026-08-02', 3),
  (6, 'Karan Gill', 'karan@example.com', 'Delhi', '2026-08-20', NULL),
  (7, 'Neha Joshi', 'neha@example.com', 'Mumbai', '2026-09-05', 2),
  (8, 'Rahul Das', 'rahul@example.com', 'Delhi', '2026-09-18', 6),
  (9, 'Sana Ali', 'sana@example.com', 'Hyderabad', '2026-10-01', 4),
  (10, 'Tara Bose', 'tara@example.com', 'Mumbai', '2026-10-12', NULL),
  (11, 'Uday Pillai', 'asha@example.com', 'Bengaluru', '2026-10-20', NULL),
  (12, 'Zoya Mirza', 'zoya@example.com', 'Delhi', '2026-11-02', 8)
AS t(customer_id, name, email, city, signup_date, referred_by);

CREATE OR REPLACE TEMPORARY VIEW products AS
SELECT CAST(product_id AS INT) AS product_id, CAST(name AS STRING) AS name, CAST(category AS STRING) AS category, CAST(brand AS STRING) AS brand, CAST(unit_price AS DECIMAL(10,2)) AS unit_price
FROM VALUES
  (101, 'Milk 1L', 'Dairy', 'NandiFresh', 62),
  (102, 'Curd 500g', 'Dairy', 'NandiFresh', 48),
  (103, 'Paneer 200g', 'Dairy', 'GopalFarm', 95),
  (104, 'Brown Bread', 'Bakery', 'OvenDay', 55),
  (105, 'Eggs 12', 'Bakery', 'OvenDay', 96),
  (106, 'Bananas 1kg', 'Fruit', 'LocalFarm', 58),
  (107, 'Apples 1kg', 'Fruit', 'LocalFarm', 185),
  (108, 'Rice 5kg', 'Staples', 'AnnaGrain', 420),
  (109, 'Atta 5kg', 'Staples', 'AnnaGrain', 265),
  (110, 'Olive Oil 1L', 'Staples', 'Verdana', 890),
  (111, 'Cola 2L', 'Beverages', 'FizzUp', 95),
  (112, 'Saffron 1g', 'Staples', 'Verdana', 650)
AS t(product_id, name, category, brand, unit_price);

CREATE OR REPLACE TEMPORARY VIEW stores AS
SELECT CAST(store_id AS INT) AS store_id, CAST(city AS STRING) AS city, CAST(zone AS STRING) AS zone, CAST(opened_on AS DATE) AS opened_on
FROM VALUES
  (1, 'Bengaluru', 'South', '2026-01-10'),
  (2, 'Mumbai', 'West', '2026-02-01'),
  (3, 'Delhi', 'North', '2026-03-15'),
  (4, 'Hyderabad', 'South', '2026-05-20')
AS t(store_id, city, zone, opened_on);

CREATE OR REPLACE TEMPORARY VIEW riders AS
SELECT CAST(rider_id AS INT) AS rider_id, CAST(name AS STRING) AS name, CAST(store_id AS INT) AS store_id, CAST(manager_id AS INT) AS manager_id, CAST(joined_on AS DATE) AS joined_on
FROM VALUES
  (1, 'Manoj', 1, NULL, '2026-01-05'),
  (2, 'Sunil', 1, 1, '2026-02-11'),
  (3, 'Farhan', 2, 1, '2026-02-15'),
  (4, 'Gopal', 2, 3, '2026-04-01'),
  (5, 'Harish', 3, 1, '2026-04-12'),
  (6, 'Jatin', 3, 5, '2026-06-20'),
  (7, 'Lakshmi', 4, 2, '2026-07-01'),
  (8, 'Omkar', 4, 7, '2026-09-09')
AS t(rider_id, name, store_id, manager_id, joined_on);

CREATE OR REPLACE TEMPORARY VIEW orders AS
SELECT CAST(order_id AS INT) AS order_id, CAST(customer_id AS INT) AS customer_id, CAST(store_id AS INT) AS store_id, CAST(rider_id AS INT) AS rider_id, CAST(order_ts AS TIMESTAMP) AS order_ts, CAST(delivered_ts AS TIMESTAMP) AS delivered_ts, CAST(status AS STRING) AS status, CAST(total_amount AS DECIMAL(10,2)) AS total_amount
FROM VALUES
  (1001, 1, 1, 2, '2026-09-02 08:15:00', '2026-09-02 08:29:00', 'DELIVERED', 179),
  (1002, 2, 2, 3, '2026-09-02 19:40:00', '2026-09-02 20:02:00', 'DELIVERED', 685),
  (1003, 1, 1, 2, '2026-09-03 08:05:00', '2026-09-03 08:16:00', 'DELIVERED', 124),
  (1004, 3, 1, 1, '2026-09-05 10:30:00', '2026-09-05 11:01:00', 'DELIVERED', 301),
  (1005, 4, 4, 7, '2026-09-07 21:10:00', '2026-09-07 21:28:00', 'DELIVERED', 286),
  (1006, 1, 1, 2, '2026-09-04 08:20:00', '2026-09-04 08:33:00', 'DELIVERED', 172),
  (1007, 5, 1, 1, '2026-09-12 13:00:00', NULL, 'CANCELLED', 890),
  (1008, 6, 3, 5, '2026-09-15 18:45:00', '2026-09-15 19:12:00', 'DELIVERED', 935),
  (1009, 2, 2, 4, '2026-09-20 09:00:00', '2026-09-20 09:16:00', 'DELIVERED', 213),
  (1010, 7, 2, 3, '2026-09-25 20:15:00', '2026-09-25 20:39:00', 'DELIVERED', 1260),
  (1011, 1, 1, 2, '2026-10-01 08:10:00', '2026-10-01 08:22:00', 'DELIVERED', 186),
  (1012, 3, 1, 1, '2026-10-02 11:20:00', '2026-10-02 11:39:00', 'DELIVERED', 245),
  (1013, 8, 3, 6, '2026-10-03 22:05:00', '2026-10-03 22:40:00', 'DELIVERED', 285),
  (1014, 4, 4, 7, '2026-10-05 07:50:00', '2026-10-05 08:05:00', 'DELIVERED', 120),
  (1015, 6, 3, 5, '2026-10-07 18:30:00', '2026-10-07 18:51:00', 'DELIVERED', 685),
  (1016, 2, 2, 3, '2026-10-10 19:55:00', NULL, 'CANCELLED', 185),
  (1017, 9, 4, 8, '2026-10-11 12:40:00', '2026-10-11 13:09:00', 'DELIVERED', 191),
  (1018, 1, 1, 2, '2026-10-15 08:00:00', '2026-10-15 08:10:00', 'DELIVERED', 220),
  (1019, 7, 2, 4, '2026-10-18 21:30:00', '2026-10-18 21:56:00', 'DELIVERED', 535),
  (1020, 10, 2, 4, '2026-10-19 10:10:00', '2026-10-19 10:27:00', 'DELIVERED', 116),
  (1021, 5, 1, 1, '2026-10-22 13:15:00', '2026-10-22 13:35:00', 'DELIVERED', 985),
  (1022, 8, 3, 5, '2026-10-28 20:00:00', '2026-10-28 20:23:00', 'DELIVERED', 234),
  (1023, 1, 1, 2, '2026-11-01 08:25:00', '2026-11-01 08:37:00', 'DELIVERED', 220),
  (1024, 2, 2, 3, '2026-11-02 19:35:00', '2026-11-02 19:55:00', 'DELIVERED', 516),
  (1025, 3, 1, 1, '2026-11-03 10:45:00', '2026-11-03 11:03:00', 'DELIVERED', 370),
  (1026, 9, 4, 8, '2026-11-05 14:05:00', '2026-11-05 14:38:00', 'DELIVERED', 530),
  (1027, 6, 3, 6, '2026-11-06 18:50:00', '2026-11-06 19:15:00', 'DELIVERED', 890),
  (1028, 12, 3, 6, '2026-11-07 09:30:00', NULL, 'CANCELLED', 62),
  (1029, 4, 4, 7, '2026-11-09 21:20:00', '2026-11-09 21:36:00', 'DELIVERED', 208),
  (1030, 1, 1, 2, '2026-11-10 08:12:00', NULL, 'PLACED', 124)
AS t(order_id, customer_id, store_id, rider_id, order_ts, delivered_ts, status, total_amount);

CREATE OR REPLACE TEMPORARY VIEW order_items AS
SELECT CAST(order_id AS INT) AS order_id, CAST(product_id AS INT) AS product_id, CAST(quantity AS INT) AS quantity, CAST(unit_price AS DECIMAL(10,2)) AS unit_price
FROM VALUES
  (1001, 101, 2, 62),
  (1001, 104, 1, 55),
  (1002, 108, 1, 420),
  (1002, 109, 1, 265),
  (1003, 101, 2, 62),
  (1004, 107, 1, 185),
  (1004, 106, 2, 58),
  (1005, 111, 2, 95),
  (1005, 105, 1, 96),
  (1006, 101, 2, 62),
  (1006, 102, 1, 48),
  (1007, 110, 1, 890),
  (1008, 108, 2, 420),
  (1008, 103, 1, 95),
  (1009, 101, 1, 62),
  (1009, 104, 1, 55),
  (1009, 105, 1, 96),
  (1010, 110, 1, 890),
  (1010, 107, 2, 185),
  (1011, 101, 3, 62),
  (1012, 103, 2, 95),
  (1012, 104, 1, 55),
  (1013, 111, 3, 95),
  (1014, 101, 1, 62),
  (1014, 106, 1, 58),
  (1015, 109, 1, 265),
  (1015, 108, 1, 420),
  (1016, 107, 1, 185),
  (1017, 102, 2, 48),
  (1017, 103, 1, 95),
  (1018, 101, 2, 62),
  (1018, 105, 1, 96),
  (1019, 108, 1, 420),
  (1019, 111, 1, 95),
  (1020, 106, 2, 58),
  (1021, 110, 1, 890),
  (1021, 103, 1, 95),
  (1022, 104, 2, 55),
  (1022, 101, 2, 62),
  (1023, 101, 2, 62),
  (1023, 102, 2, 48),
  (1024, 108, 1, 420),
  (1024, 105, 1, 96),
  (1025, 107, 2, 185),
  (1026, 109, 2, 265),
  (1027, 110, 1, 890),
  (1028, 101, 1, 62),
  (1029, 111, 1, 95),
  (1029, 106, 1, 58),
  (1029, 104, 1, 55),
  (1030, 101, 2, 62)
AS t(order_id, product_id, quantity, unit_price);

CREATE OR REPLACE TEMPORARY VIEW payments AS
SELECT CAST(payment_id AS INT) AS payment_id, CAST(order_id AS INT) AS order_id, CAST(method AS STRING) AS method, CAST(status AS STRING) AS status, CAST(amount AS DECIMAL(10,2)) AS amount, CAST(paid_ts AS TIMESTAMP) AS paid_ts
FROM VALUES
  (5001, 1001, 'UPI', 'SUCCESS', 179, '2026-09-02 08:16:00'),
  (5002, 1002, 'COD', 'SUCCESS', 685, '2026-09-02 19:41:00'),
  (5003, 1003, 'COD', 'SUCCESS', 124, '2026-09-03 08:06:00'),
  (5004, 1004, 'COD', 'SUCCESS', 301, '2026-09-05 10:31:00'),
  (5005, 1005, 'CARD', 'FAILED', 286, '2026-09-07 21:10:00'),
  (5006, 1005, 'CARD', 'SUCCESS', 286, '2026-09-07 21:11:00'),
  (5007, 1006, 'COD', 'SUCCESS', 172, '2026-09-04 08:21:00'),
  (5008, 1007, 'CARD', 'REFUNDED', 890, '2026-09-12 13:01:00'),
  (5009, 1008, 'UPI', 'SUCCESS', 935, '2026-09-15 18:46:00'),
  (5010, 1009, 'UPI', 'SUCCESS', 213, '2026-09-20 09:01:00'),
  (5011, 1010, 'UPI', 'SUCCESS', 1260, '2026-09-25 20:16:00'),
  (5012, 1011, 'CARD', 'SUCCESS', 186, '2026-10-01 08:11:00'),
  (5013, 1012, 'CARD', 'SUCCESS', 245, '2026-10-02 11:21:00'),
  (5014, 1013, 'CARD', 'SUCCESS', 285, '2026-10-03 22:06:00'),
  (5015, 1014, 'CARD', 'SUCCESS', 120, '2026-10-05 07:51:00'),
  (5016, 1015, 'CARD', 'SUCCESS', 685, '2026-10-07 18:31:00'),
  (5017, 1016, 'CARD', 'REFUNDED', 185, '2026-10-10 19:56:00'),
  (5018, 1017, 'UPI', 'FAILED', 191, '2026-10-11 12:40:00'),
  (5019, 1017, 'UPI', 'SUCCESS', 191, '2026-10-11 12:41:00'),
  (5020, 1018, 'COD', 'SUCCESS', 220, '2026-10-15 08:01:00'),
  (5021, 1019, 'UPI', 'SUCCESS', 535, '2026-10-18 21:31:00'),
  (5022, 1020, 'CARD', 'SUCCESS', 116, '2026-10-19 10:11:00'),
  (5023, 1021, 'UPI', 'SUCCESS', 985, '2026-10-22 13:16:00'),
  (5024, 1022, 'CARD', 'SUCCESS', 234, '2026-10-28 20:01:00'),
  (5025, 1023, 'CARD', 'SUCCESS', 220, '2026-11-01 08:26:00'),
  (5026, 1024, 'UPI', 'SUCCESS', 516, '2026-11-02 19:36:00'),
  (5027, 1025, 'COD', 'SUCCESS', 370, '2026-11-03 10:46:00'),
  (5028, 1026, 'UPI', 'SUCCESS', 530, '2026-11-05 14:06:00'),
  (5029, 1027, 'CARD', 'SUCCESS', 890, '2026-11-06 18:51:00'),
  (5030, 1028, 'COD', 'REFUNDED', 62, '2026-11-07 09:31:00'),
  (5031, 1029, 'CARD', 'SUCCESS', 208, '2026-11-09 21:21:00'),
  (5032, 1012, 'UPI', 'SUCCESS', 245, '2026-10-02 11:22:00')
AS t(payment_id, order_id, method, status, amount, paid_ts);

CREATE OR REPLACE TEMPORARY VIEW inventory AS
SELECT CAST(store_id AS INT) AS store_id, CAST(product_id AS INT) AS product_id, CAST(snapshot_date AS DATE) AS snapshot_date, CAST(qty_on_hand AS INT) AS qty_on_hand
FROM VALUES
  (1, 101, '2026-11-01', 40),
  (1, 107, '2026-11-01', 6),
  (2, 101, '2026-11-01', 30),
  (2, 108, '2026-11-01', 12),
  (3, 110, '2026-11-01', 3),
  (4, 109, '2026-11-01', 9),
  (1, 101, '2026-11-02', 27),
  (1, 107, '2026-11-02', 4),
  (2, 101, '2026-11-02', 20),
  (2, 108, '2026-11-02', 8),
  (3, 110, '2026-11-02', 2),
  (4, 109, '2026-11-02', 6),
  (1, 101, '2026-11-03', 14),
  (1, 107, '2026-11-03', 2),
  (2, 108, '2026-11-03', 4),
  (3, 110, '2026-11-03', 1),
  (4, 109, '2026-11-03', 3),
  (1, 101, '2026-11-04', 1),
  (1, 107, '2026-11-04', 0),
  (2, 101, '2026-11-04', 0),
  (2, 108, '2026-11-04', 0),
  (3, 110, '2026-11-04', 0),
  (4, 109, '2026-11-04', 0)
AS t(store_id, product_id, snapshot_date, qty_on_hand);

CREATE OR REPLACE TEMPORARY VIEW app_events AS
SELECT CAST(event_id AS INT) AS event_id, CAST(customer_id AS INT) AS customer_id, CAST(event_ts AS TIMESTAMP) AS event_ts, CAST(event_type AS STRING) AS event_type, CAST(payload AS STRING) AS payload
FROM VALUES
  (1, 1, '2026-11-10 08:00:00', 'app_open', '{"device":{"os":"android","ver":"14"},"screen":"home"}'),
  (2, 1, '2026-11-10 08:02:00', 'search', '{"device":{"os":"android","ver":"14"},"query":"milk","results":8}'),
  (3, 1, '2026-11-10 08:05:00', 'add_to_cart', '{"device":{"os":"android","ver":"14"},"items":[{"product_id":101,"qty":2}]}'),
  (4, 1, '2026-11-10 08:12:00', 'purchase', '{"device":{"os":"android","ver":"14"},"order_id":1030}'),
  (5, 1, '2026-11-10 19:00:00', 'app_open', '{"device":{"os":"android","ver":"14"},"screen":"home"}'),
  (6, 1, '2026-11-10 19:20:00', 'search', '{"device":{"os":"android","ver":"14"},"query":"eggs","results":3}'),
  (7, 2, '2026-11-10 09:00:00', 'app_open', '{"device":{"os":"ios","ver":"18"},"screen":"home"}'),
  (8, 2, '2026-11-10 09:01:00', 'search', '{"device":{"os":"ios","ver":"18"},"query":"rice","results":5}'),
  (9, 2, '2026-11-10 09:45:00', 'app_open', '{"device":{"os":"ios","ver":"18"},"screen":"offers"}'),
  (10, 3, '2026-11-10 10:00:00', 'app_open', '{"device":{"os":"ios","ver":"17"},"screen":"home"}'),
  (11, 3, '2026-11-10 10:03:00', 'add_to_cart', '{"device":{"os":"ios","ver":"17"},"items":[{"product_id":107,"qty":1},{"product_id":103,"qty":2}]}'),
  (12, 3, '2026-11-10 10:03:00', 'add_to_cart', '{"device":{"os":"ios","ver":"17"},"items":[{"product_id":107,"qty":1},{"product_id":103,"qty":2}]}'),
  (13, 4, '2026-11-10 21:00:00', 'app_open', '{"device":{"os":"android","ver":"13"},"screen":"home"}'),
  (14, 4, '2026-11-10 21:04:00', 'search', '{"device":{"os":"android","ver":"13"},"query":"cola"}'),
  (15, 4, '2026-11-10 21:06:00', 'add_to_cart', '{"device":{"os":"android","ver":"13"},"items":[{"product_id":111,"qty":3}]}'),
  (16, 4, '2026-11-10 21:09:00', 'purchase', '{"device":{"os":"android","ver":"13"},"order_id":null}'),
  (17, 6, '2026-11-10 23:50:00', 'app_open', '{"device":{"os":"web"},"screen":"home"}'),
  (18, 6, '2026-11-11 00:05:00', 'search', '{"device":{"os":"web"},"query":"oil","results":2}')
AS t(event_id, customer_id, event_ts, event_type, payload);

CREATE OR REPLACE TEMPORARY VIEW customer_changes AS
SELECT CAST(customer_id AS INT) AS customer_id, CAST(city AS STRING) AS city, CAST(op AS STRING) AS op, CAST(change_ts AS TIMESTAMP) AS change_ts, CAST(seq AS INT) AS seq
FROM VALUES
  (1, 'Bengaluru', 'INSERT', '2026-06-03 09:00:00', 1),
  (2, 'Mumbai', 'INSERT', '2026-06-10 09:00:00', 2),
  (3, 'Bengaluru', 'INSERT', '2026-07-01 09:00:00', 3),
  (2, 'Pune', 'UPDATE', '2026-08-01 10:00:00', 4),
  (1, 'Mysuru', 'UPDATE', '2026-08-15 10:00:00', 5),
  (2, 'Pune', 'UPDATE', '2026-08-20 10:00:00', 6),
  (3, NULL, 'DELETE', '2026-09-01 10:00:00', 7),
  (1, 'Bengaluru', 'UPDATE', '2026-10-05 10:00:00', 9),
  (1, 'Chennai', 'UPDATE', '2026-09-20 10:00:00', 8)
AS t(customer_id, city, op, change_ts, seq);
