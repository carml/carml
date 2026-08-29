WITH carml_view_0 AS (SELECT * FROM v)
select count(*) FILTER (WHERE "id" IS NOT NULL AND NOT regexp_matches(cast("id" as varchar), '^[A-Za-z0-9._~-]*$')) "guard_0" from carml_view_0
