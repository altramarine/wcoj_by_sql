-- Free Join logical plan lowered to SQL; fixed covers, no COLT.
SET disabled_optimizers='join_order,build_side_probe_side';

SELECT count(*) FROM (
WITH
  "fj_graph_edges" AS MATERIALIZED (
    SELECT DISTINCT col0 AS x,col1 AS y FROM R
  ),
  "fj_triangle" AS NOT MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      (("fj_graph_edges" p JOIN "fj_graph_edges" q ON q.x=p.y)
       SEMI JOIN "fj_graph_edges" r ON r.x=p.x AND r.y=q.y)
  ),
  "fj_path" AS NOT MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      ("fj_graph_edges" p JOIN "fj_graph_edges" q ON q.x=p.y)
  ),
  "fj_input_0" AS MATERIALIZED (
    SELECT "x" AS c0, "y" AS c1, "z" AS c2 FROM "fj_triangle"
  ),
  "fj_input_1" AS MATERIALIZED (
    SELECT "x" AS c0, "y" AS c1, "z" AS c2 FROM "fj_path"
  ),
  "fj_prefix_0" AS NOT MATERIALIZED (
    SELECT DISTINCT c0, c1 FROM "fj_input_0"
  ),
  "fj_prefix_1" AS NOT MATERIALIZED (
    SELECT DISTINCT c2 FROM "fj_input_1"
  ),
  "fj_prefix_2" AS NOT MATERIALIZED (
    SELECT DISTINCT c0, c2 FROM "fj_input_1"
  ),
  "fj_node_0" AS NOT MATERIALIZED (
    SELECT n0_0.c0 AS "a", n0_0.c1 AS "b", n0_0.c2 AS "c" FROM (("fj_input_0" AS n0_0 SEMI JOIN "fj_prefix_0" AS n0_1 ON n0_1.c0 = n0_0.c1 AND n0_1.c1 = n0_0.c2) SEMI JOIN "fj_prefix_1" AS n0_2 ON n0_2.c2 = n0_0.c0)
  ),
  "fj_node_1" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", p."c" AS "c", n1_0.c2 AS "d" FROM (("fj_node_0" AS p JOIN "fj_input_0" AS n1_0 ON n1_0.c0 = p."b" AND n1_0.c1 = p."c") SEMI JOIN "fj_prefix_2" AS n1_1 ON n1_1.c0 = n1_0.c2 AND n1_1.c2 = p."a")
  ),
  "fj_node_2" AS NOT MATERIALIZED (
    SELECT p."a" AS "a", p."b" AS "b", p."c" AS "c", p."d" AS "d", n2_0.c1 AS "e" FROM ("fj_node_1" AS p JOIN "fj_input_1" AS n2_0 ON n2_0.c0 = p."d" AND n2_0.c2 = p."a")
  )
SELECT "a", "b", "c", "d", "e" FROM "fj_node_2"
) AS answers;

SET disabled_optimizers='';
