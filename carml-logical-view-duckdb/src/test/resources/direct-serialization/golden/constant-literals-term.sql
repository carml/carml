WITH carml_view_0 AS (SELECT * FROM v)
select 'http://example.org/s' "subject", 'IRI' "subject_type", 'http://example.org/typed' "predicate", 'plain' "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", 'http://www.w3.org/2001/XMLSchema#string' "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0
UNION ALL
select 'http://example.org/s' "subject", 'IRI' "subject_type", 'http://example.org/tagged' "predicate", 'hello' "object", 'LITERAL' "object_type", 'en' "object_lang", cast(null as varchar) "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0
