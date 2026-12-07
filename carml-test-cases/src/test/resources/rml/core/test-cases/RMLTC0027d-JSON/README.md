## RMLTC0027d-JSON

**Title**: "Generation of an IRI with reserved characters using the default term type"

**Description**: "Tests that the IRI-safe version of a value in an IRI template percent-encodes reserved characters, with the default term type IRI"

**Default Base IRI**: http://example.com/

**Error expected?** No

**Input**
```
{
  "students": [
    {"Name": "Line:42/A"}
  ]
}

```

**Mapping**
```
@prefix foaf: <http://xmlns.com/foaf/0.1/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rml: <http://w3id.org/rml/> .

<http://example.com/base/TriplesMap1> a rml:TriplesMap;
  rml:logicalSource [ a rml:LogicalSource;
      rml:iterator "$.students[*]";
      rml:referenceFormulation rml:JSONPath;
      rml:source [ a rml:RelativePathSource;
          rml:root rml:MappingDirectory;
          rml:path "student.json"
        ]
    ];
  rml:predicateObjectMap [
      rml:object foaf:Person;
      rml:predicate rdf:type
    ];
  rml:subjectMap [
      rml:template "http://example.com/Person/{$.Name}"
    ] .

```

**Output**
```
<http://example.com/Person/Line%3A42%2FA> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://xmlns.com/foaf/0.1/Person> .


```

