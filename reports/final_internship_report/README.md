# Final Internship Report Deliverables

- `final_internship_report.docx` is the primary formatted report.
- `final_internship_report.md` is its editable source.
- `generate_docx.py` builds the DOCX from Markdown using only Python's standard library and OpenXML packaging.

The report uses actual CSVs from `results/final_baseline/`, `results/broker_resource_accounting/`, and `results/1pN_broadcast_final/`. It validates baseline summary averages/P99 against raw latency samples and reports the broadcast latency as end-to-all-consumer acknowledgement time. No benchmark results were rerun to write the report.

The repository did not contain an original written project specification, report template, student name, supervisor name, or internship dates. The report does not invent those details. It also states that broker CPU/RSS was not collected for broadcast and records the baseline/broadcast platform metadata difference.

External technical references are listed in the report's References section. The report's numeric tables are derived from the project result CSVs; no performance ranking or universal framework claim is made.
