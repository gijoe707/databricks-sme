CREATE OR REPLACE VIEW kirana_dev.gold.sales_metrics WITH METRICS LANGUAGE YAML AS
$$
  version: 1.1
  comment: "Delivered sales. Single definition for dashboards and Genie"
  source: kirana_dev.gold.fct_orders
  filter: source.status = 'DELIVERED'
  fields:
    - name: Order Date
      expr: source.order_date
    - name: Store
      expr: source.store_id
    - name: Customer City
      expr: source.customer_city
  measures:
    - name: Revenue
      expr: SUM(source.amount)
    - name: Orders
      expr: COUNT(1)
    - name: Average Order Value
      expr: SUM(source.amount) / COUNT(1)
    - name: Average Delivery Minutes
      expr: AVG(source.delivery_minutes)
$$;

-- Acceptance: must return no row
SELECT m.d, m.s, m.revenue AS metric_view, g.revenue AS gold
FROM (SELECT `Order Date` AS d, `Store` AS s, MEASURE(`Revenue`) AS revenue FROM kirana_dev.gold.sales_metrics GROUP BY ALL) m
FULL OUTER JOIN kirana_dev.gold.daily_store_revenue g ON m.d = g.order_date AND m.s = g.store_id
WHERE m.revenue IS DISTINCT FROM g.revenue;
