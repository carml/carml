# Functions

RML functions ([FNML](https://w3id.org/rml/fnml/spec)) compute term values with custom logic — string manipulation,
conditionals, lookups, and more. A function execution is described declaratively in the mapping (see
[FNML mapping syntax](#fnml-mapping-syntax)) and bound to an implementation at runtime.

CARML offers several ways to provide that implementation, listed below from **most** to **least** preferred.

## 1. Use an existing function library (recommended)

The idiomatic approach — and the one CARML's conformance suite uses — is to add an existing function library as a
dependency and register its **FnO descriptions**. Libraries such as GREL and IDLab ship both the Java implementations
and the FnO RDF that binds each function IRI to a Java method, so there's no glue code to write.

Add the dependency:

```xml
<dependency>
  <groupId>com.github.fnoio</groupId>
  <artifactId>grel-functions-java</artifactId>
  <version>v0.10.1</version>
</dependency>
```

Register the library's bundled FnO descriptions (they're classpath resources inside the JAR):

```java
RdfRmlMapper mapper = RdfRmlMapper.builder()
    .mapping(mapping)
    .addFunctionDescriptions(
        MyApp.class.getResourceAsStream("/grel_java_mapping.ttl"), RDFFormat.TURTLE)
    .build();
```

`addFunctionDescriptions(...)` accepts a parsed `Model`, or an `InputStream` + `RDFFormat`; call it once per library.
The descriptions use standard FnO vocabulary (`fno:Mapping`, `fnoi:class-name`, `fnom:method-name`), so any
FnO-described Java library works unchanged — no CARML-specific annotations.

## 2. Built-in condition functions

CARML always registers a small set of condition functions used by `rml:condition` — no setup required:
`idlab-fn:isNull`, `idlab-fn:isNotNull`, `idlab-fn:equal`, `idlab-fn:notEqual`, and `grel:controls_if`.

```turtle
rml:subjectMap [
  rml:template "http://example.com/{Name}" ;
  rml:condition [
    rml:functionExecution [
      rml:function idlab-fn:equal ;
      rml:input [ rml:parameter grel:valueParam ;  rml:inputValueMap [ rml:reference "Class" ] ] ,
                [ rml:parameter grel:valueParam2 ; rml:inputValue "A" ] ] ;
    rml:return idlab-fn:_boolOut ] ] .
```

## 3. Package a reusable library (ServiceLoader SPI)

To make a function library register automatically whenever it's on the classpath — exactly how CARML discovers
resolvers and evaluators — implement `FunctionProvider` and annotate it with `@AutoService`:

```java
@AutoService(FunctionProvider.class)
public class MyFunctionProvider implements FunctionProvider {
  @Override
  public Collection<FunctionDescriptor> getFunctions() {
    return List.of(/* descriptors */);
  }
}
```

No builder call is needed; the provider is discovered via `ServiceLoader`. For a programmatic equivalent, build a
`FunctionRegistry`, `registerAll(provider)`, and pass it with `.functionRegistry(registry)` — useful when you need to
add or remove functions at runtime.

## 4. Inline one-off functions

For a single quick function, the fluent builder needs no annotations or RDF:

```java
import static org.eclipse.rdf4j.model.util.Values.iri;

RdfRmlMapper.builder()
    .mapping(mapping)
    .function("http://example.org/fn#toUpperCase")
        .param("http://example.org/fn#value", String.class)
        .returns("http://example.org/fn#out", String.class)   // output IRI must match rml:return in the mapping
        .execute(args -> ((String) args.get(iri("http://example.org/fn#value"))).toUpperCase(Locale.ROOT))
    .build();
```

Use `returns(outputIri, type)` (rather than `returns(type)`) when a mapping selects the result via `rml:return` — the
output IRI must match.

## 5. Annotated Java classes

When you own the function code, annotate methods with `@RmlFunction` / `@RmlParam` and register instances:

```java
public class MyFunctions {
  @RmlFunction("http://example.org/fn#toUpperCase")
  public String toUpperCase(@RmlParam("http://example.org/fn#value") String value) {
    return value.toUpperCase(Locale.ROOT);
  }
}
```

```java
RdfRmlMapper.builder().mapping(mapping).addFunctions(new MyFunctions()).build();
```

`addFunctionClasses("com.example.MyFunctions", ...)` does the same by class name. This path only works for classes you
can annotate — for unmodified third-party libraries, prefer FnO descriptions (option 1).

## FNML mapping syntax

However a function is implemented, mappings call it the same way. A function execution attaches to a term map
(subject / predicate / object / graph) or an `rml:ExpressionField` via `rml:functionExecution`:

```turtle
@prefix rml:  <http://w3id.org/rml/> .
@prefix grel: <http://users.ugent.be/~bjdmeest/function/grel.ttl#> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

<TriplesMap1>
  rml:logicalSource [ rml:source [ a rml:RelativePathSource ; rml:path "student.csv" ] ;
      rml:referenceFormulation rml:CSV ] ;
  rml:subjectMap [ rml:template "http://example.com/{Name}" ] ;
  rml:predicateObjectMap [
      rml:predicate foaf:name ;
      rml:objectMap [
          rml:functionExecution <#Execution> ;
          rml:return grel:stringOut ] ] .          # which output to bind

<#Execution>
  rml:function grel:toUpperCase ;
  rml:input [
      rml:parameter grel:valueParam ;
      rml:inputValueMap [ rml:reference "Name" ] ] .
```

Each shortcut expands to a full term-map form:

| Shortcut | Full form |
|----------|-----------|
| `rml:function <iri>` | `rml:functionMap [ rml:constant <iri> ]` |
| `rml:parameter <iri>` | `rml:parameterMap [ rml:constant <iri> ]` |
| `rml:inputValue <v>` | `rml:inputValueMap [ rml:constant <v> ]` |
| `rml:return <iri>` | `rml:returnMap [ rml:constant <iri> ]` |

`rml:return` names the function's declared output IRI — `grel:stringOut` for GREL; `idlab-fn:_stringOut` /
`idlab-fn:_boolOut` for IDLab.

!!! note "Legacy & deprecated"
    The `@FnoFunction` / `@FnoParam` annotations are deprecated aliases of `@RmlFunction` / `@RmlParam` and still work.
    The pre-spec `fnml:functionValue` form is recognized but **no longer executed** in the LogicalView pipeline (it
    logs a warning) — migrate to `rml:functionExecution`.
