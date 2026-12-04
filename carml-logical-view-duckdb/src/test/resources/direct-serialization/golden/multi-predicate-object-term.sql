WITH carml_view_0 AS (SELECT * FROM v)
select 'http://example.org/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/p1' "predicate", cast("name" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL AND "name" IS NOT NULL)
UNION ALL
select 'http://example.org/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/p1' "predicate", cast("nick" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL AND "nick" IS NOT NULL)
UNION ALL
select 'http://example.org/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/p2' "predicate", cast("name" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL AND "name" IS NOT NULL)
UNION ALL
select 'http://example.org/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/p2' "predicate", cast("nick" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL AND "nick" IS NOT NULL)
