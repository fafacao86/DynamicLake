SELECT paimon.analytics.mv.id AS id,
       paimon.analytics.mv.b_id AS b_id,
       paimon.analytics.mv.c_id AS c_id,
       paimon.analytics.d.customer_key AS d_id
FROM paimon.analytics.mv
LEFT JOIN paimon.analytics.d
  ON paimon.analytics.mv.id = paimon.analytics.d.customer_key
