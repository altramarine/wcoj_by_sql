-- Binary control: same shared complete triangle and two-edge path.
SET disabled_optimizers='join_order,build_side_probe_side';
SELECT count(*) FROM (
WITH
  edges AS MATERIALIZED (SELECT DISTINCT col0 AS x,col1 AS y FROM R),
  tri AS MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      ((edges p JOIN edges q ON q.x=p.y)
       SEMI JOIN edges r ON r.x=p.x AND r.y=q.y)
  ),
  path AS MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM (edges p JOIN edges q ON q.x=p.y)
  )
SELECT l.x AS a,l.y AS b,l.z AS c,r.z AS d,p.y AS e FROM
  ((tri l JOIN tri r ON r.x=l.y AND r.y=l.z)
   JOIN path p ON p.x=r.z AND p.z=l.x)
) AS answers;
SET disabled_optimizers='';
