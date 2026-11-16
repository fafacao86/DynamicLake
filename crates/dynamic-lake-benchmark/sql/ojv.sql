SELECT paimon.analytics.a.customer_key AS id,
       paimon.analytics.b.order_customer_key AS b_id,
       paimon.analytics.c.order_key AS c_id
FROM paimon.analytics.a
LEFT JOIN paimon.analytics.b
  ON paimon.analytics.a.customer_key = paimon.analytics.b.order_customer_key
LEFT JOIN paimon.analytics.c
  ON paimon.analytics.b.__ivm_row_id = paimon.analytics.c.order_key
