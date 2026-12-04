---
tags: [skill-creator]
max_turns: 40
timeout_seconds: 1200
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

Set up a small Maven project in this folder that uses the CARML library (version 1.0.0-SNAPSHOT, it is installed in my local Maven repository) to turn cities.csv into N-Triples in out.nt.

Per city (gx: is http://geo.example/ns#):
- the subject is <http://geo.example/city/{slug}>, where slug is the name lower-cased with spaces replaced by hyphens, so New York becomes new-york
- gx:name is the name as a plain literal
- gx:population is the population as xsd:integer

The slug has to be computed by an RML function that the mapping calls, <http://geo.example/fn#slug>, implemented in Java. Don't collect the result into an in-memory Model, stream it to the file. Add a run.sh that builds and runs the whole thing.

Input files: cities.csv
