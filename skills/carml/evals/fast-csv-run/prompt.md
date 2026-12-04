---
tags: [skill-creator]
max_turns: 40
timeout_seconds: 1200
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

products.csv and categories.csv in this folder are a 5-row sample of our nightly export. The real products file has about 200 million rows. Write mapping.ttl (ex: is http://shop.example/ns#):

- every product is <http://shop.example/product/{id}>, an ex:Product, with ex:name as a plain literal, ex:priceCents as xsd:integer, and ex:category linking each product to its category
- every category is <http://shop.example/category/{code}>, an ex:Category, with ex:label as a plain literal

The nightly run has to be as fast as possible, and its output is one N-Triples file. Put the exact command for the nightly run in RUN.md, and run that same command on the sample to produce out.nt.

Input files: products.csv, categories.csv
