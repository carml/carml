WITH carml_view_0 AS (SELECT * FROM v)
select 'http://example.org/s' "subject", 'IRI' "subject_type", 'http://example.org/p' "predicate", 'it''s "quoted"' "object", 'LITERAL' "object_type", cast(null as varchar) "object_lang", 'http://example.org/myType' "object_datatype", cast(null as varchar) "graph", 'IRI' "graph_type" from carml_view_0
