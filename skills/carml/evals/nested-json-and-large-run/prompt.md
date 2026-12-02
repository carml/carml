---
tags: [skill-creator]
max_turns: 80
timeout_seconds: 2700
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

orders.json in this folder is a small sample of our order export. Write mapping.ttl and run it with CARML to produce out.nt (N-Triples). ex: is http://shop.example/ns#.

- every order is <http://shop.example/order/{id}>, an ex:Order, with ex:customer and one ex:tag per tag
- every order line is <http://shop.example/order/{id}/line/{sku}>, an ex:OrderLine, with ex:partOf pointing to its order, ex:sku, and ex:quantity as xsd:integer
- out.nt must not contain the same line twice

Then the real job: the full export has the same structure but is about 60 GB with roughly 400 million order lines, and it has to run on a machine with 16 GB of memory. The output is bulk-loaded into a triple store, which ignores duplicate triples. Put the exact command I should run for that in RUN.md, with a line or two on why each option is there.

This machine cannot run the full-size job, so the large-run command is a recommendation and not something to benchmark. Do not generate test data larger than about 10 MB.

Input files: orders.json
