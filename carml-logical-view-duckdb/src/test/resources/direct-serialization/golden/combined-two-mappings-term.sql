WITH carml_view_0 AS (SELECT * FROM v),
carml_view_1 AS (SELECT * FROM w)
select 'http://example.org/person/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type' "predicate", 'http://example.org/Person' "object", 'IRI' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL)
UNION ALL
select 'http://example.org/person/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/name' "predicate", cast("name" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("id" IS NOT NULL AND "name" IS NOT NULL)
UNION ALL
select 'http://example.org/person/' || cast("id" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/age' "predicate", cast("age" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", 'http://www.w3.org/2001/XMLSchema#integer' "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0 where ("age" IS NOT NULL AND "id" IS NOT NULL)
UNION ALL
select 'http://example.org/order/' || cast("oid" as varchar) "subject", 'IRI' "subject_type", 'http://example.org/total' "predicate", cast("total" as varchar) "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_1 where ("oid" IS NOT NULL AND "total" IS NOT NULL)
