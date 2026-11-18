-- Free Join logical plan lowered to SQL; fixed covers, no COLT.
SET disabled_optimizers='join_order,build_side_probe_side';

SELECT count(*) FROM (
WITH
  "fj_input_0" AS MATERIALIZED (
    SELECT DISTINCT "col0" AS c0, "col1" AS c1 FROM "R"
  ),
  "fj_prefix_0" AS MATERIALIZED (
    SELECT DISTINCT c0 FROM "fj_input_0"
  ),
  "fj_prefix_1" AS NOT MATERIALIZED (
    SELECT DISTINCT c1 FROM "fj_input_0"
  ),
  "fj_node_0" AS NOT MATERIALIZED (
    SELECT n0_0.c0 AS "a", n0_0.c1 AS "b" FROM (((("fj_input_0" AS n0_0 SEMI JOIN "fj_prefix_0" AS n0_1 ON n0_1.c0 = n0_0.c1) SEMI JOIN "fj_prefix_1" AS n0_2 ON n0_2.c1 = n0_0.c0) SEMI JOIN "fj_prefix_0" AS n0_3 ON n0_3.c0 = n0_0.c0) SEMI JOIN "fj_prefix_0" AS n0_4 ON n0_4.c0 = n0_0.c1)
  ),
  "fj_node_1" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", n1_0.c1 AS "c" FROM ((("fj_node_0" AS p JOIN "fj_input_0" AS n1_0 ON n1_0.c0 = p."b") SEMI JOIN "fj_prefix_0" AS n1_1 ON n1_1.c0 = n1_0.c1) SEMI JOIN "fj_prefix_0" AS n1_2 ON n1_2.c0 = n1_0.c1)
  ),
  "fj_node_2" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", p."c" AS "c", n2_0.c1 AS "d" FROM ((("fj_node_1" AS p JOIN "fj_input_0" AS n2_0 ON n2_0.c0 = p."c") SEMI JOIN "fj_prefix_0" AS n2_1 ON n2_1.c0 = n2_0.c1) SEMI JOIN "fj_prefix_0" AS n2_2 ON n2_2.c0 = n2_0.c1)
  ),
  "fj_node_3" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", p."c" AS "c", p."d" AS "d", n3_0.c1 AS "e" FROM ((("fj_node_2" AS p JOIN "fj_input_0" AS n3_0 ON n3_0.c0 = p."d") SEMI JOIN "fj_input_0" AS n3_1 ON n3_1.c0 = n3_0.c1 AND n3_1.c1 = p."a") SEMI JOIN "fj_prefix_0" AS n3_2 ON n3_2.c0 = n3_0.c1)
  ),
  "fj_node_4" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", p."c" AS "c", p."d" AS "d", p."e" AS "e", n4_0.c1 AS "f" FROM ((((("fj_node_3" AS p JOIN "fj_input_0" AS n4_0 ON n4_0.c0 = p."a") SEMI JOIN "fj_input_0" AS n4_1 ON n4_1.c0 = p."b" AND n4_1.c1 = n4_0.c1) SEMI JOIN "fj_input_0" AS n4_2 ON n4_2.c0 = p."c" AND n4_2.c1 = n4_0.c1) SEMI JOIN "fj_input_0" AS n4_3 ON n4_3.c0 = p."d" AND n4_3.c1 = n4_0.c1) SEMI JOIN "fj_input_0" AS n4_4 ON n4_4.c0 = p."e" AND n4_4.c1 = n4_0.c1)
  )
SELECT "a", "b", "c", "d", "e", "f" FROM "fj_node_4"
) AS answers;

SET disabled_optimizers='';
