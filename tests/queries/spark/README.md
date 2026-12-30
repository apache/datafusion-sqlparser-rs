Statements from the golden files of Spark's `SQLQueryTestSuite`
(https://github.com/apache/spark/tree/v4.1.3/sql/core/src/test/resources/sql-tests/results,
Apache-2.0), reduced to each `-- !query` block and what Spark's parser made of it.

Each `-- !outcome` line is derived from the recorded output of the query:

- `ACCEPTED`: no `ParseException` (the query may still have failed analysis or execution)
- `PARSE_SYNTAX_ERROR`: `ParseException` with error class `PARSE_SYNTAX_ERROR`
- `OTHER_PARSE_ERROR`: any other `ParseException`, such as a semantic check made while building the plan

`BASELINE.txt` lists `<file> <wrongly rejected> <wrongly accepted>` for the Spark dialect.
