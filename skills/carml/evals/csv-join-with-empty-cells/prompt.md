---
tags: [skill-creator]
max_turns: 40
timeout_seconds: 1200
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

I have employees.csv and departments.csv in this folder. Write an RML mapping (mapping.ttl) and run it with CARML to produce out.nt in N-Triples.

What I need (schema: is http://schema.org/):
- every employee is <http://data.example.com/employee/{emp_id}>, a schema:Person
- schema:name from full_name, as an English language-tagged literal
- schema:baseSalary from salary, as xsd:integer
- schema:email from email, as a plain literal
- an empty cell must not produce a triple
- schema:worksFor points to the department, <http://data.example.com/department/{code}>, but only when that code exists in departments.csv
- every department is a schema:Organization with schema:name from label, as a plain literal

Input files: employees.csv, departments.csv
