# README — `2-Advanced-Readops` (Module 2: Advanced Spark DataFrame Read Operations)

**Course:** Inceptez DEAI-2026 — Spark DataFrame Read/Write Operations, Notebook 2
**Prerequisite:** Notebook 1 (`1-Basic-Readops-Important`) — the fundamentals (spark.read basics, header/sep/inferSchema, multi-path reads, custom schemas).
**Goal of this notebook:** Go beyond the basics — handling messy/malformed data (quotes, escapes, comments, corrupt records, read modes), advanced JSON reading, schema evolution on serialized formats (ORC/Parquet/Delta `mergeSchema`), reading every output format, and reading managed Delta tables.

---

## 1. Whole-file summary (what you learn, in order)

Five progressive blocks:

1. **CSV advanced options (cells 1–10)** — Every "very important" CSV option on deliberately messy demo files: `quote` (delimiter inside data), `escape` (quote inside data), `comment`, whitespace trimming, `nullValue`/`nanValue`, custom `dateFormat`, `maxColumns`/`maxCharsPerColumn`, `multiLine`, `modifiedAfter`, and the three read `mode`s (permissive / dropMalformed / failFast) with `columnNameOfCorruptRecord` for root-cause analysis.
2. **DataFrame schema introspection (cell 5)** — `df.schema` vs `df.columns` vs `df.dtypes`, and a dynamic loop to split string vs non-string columns — the pattern used to build custom schemas programmatically.
3. **JSON advanced options (cells 11–14)** — `primitivesAsString`, `samplingRatio`, `prefersDecimal`, `allowComments`, `allowSingleQuotes`, `allowUnquotedFieldNames`, `lineSep='~'`, `multiLine`, `dropFieldIfAllNull`, `useUnsafeRow`, plus glob-filtered recursive folder reads.
4. **Schema evolution on serialized formats (cells 15–21)** — THE interview topic: when a source adds/changes attributes without telling data engineering, appending ORC/Parquet files and reading back with `mergeSchema=True` yields the evolved DataFrame with all columns across all versions.
5. **Reading all formats & tables (cells 22–33)** — Read the outputs the write-ops lesson produces: csv, json, xml (`rowTag`), orc, parquet, delta — and managed tables via `spark.read.table()` + `saveAsTable` + SQL.

---

## 2. Inputs → Outputs at a glance (the whole program on one table)

| # | Block | Input | Operation | Output |
| --- | --- | --- | --- | --- |
| 1 | CSV messy-read | `data/malformeddata1.txt` (8 rows: quoted commas, escaped quotes, comments, multi-line record, `na`, `yyyy-dd-MM` dates) | schema'd read with `quote`, `escape`, `comment`, `nullValue`, `nanValue`, `dateFormat`, `multiLine` | `df1`: 8 clean rows — dates converted to `2025-12-18/19/20`, `na`→NULL, `-1`→NaN, multi-line joined |
| 2 | Schema introspection | `data/healthcare_data/patients.csv` (2,499 rows × 11 cols) | custom `StructType` + `.schema`/`.columns`/`.dtypes` + typing loop | printed schema; 8 string vs 3 non-string columns |
| 3 | Corrupt records | `data/malformeddata2.txt` (8 rows, 1 bad date) | `columnNameOfCorruptRecord='corruptcol'` + permissive mode | bad row's full text captured in `corruptcol`, `dt`=NULL |
| 4 | Read modes | `data/malformeddata.txt` (6 rows, some corrupt) | `permissive` / `dropMalformed` / `failFast` | corrupt rows kept-for-RCA / dropped / exception on action |
| 5 | JSON options | `data/simple_json*.txt` (2 records each) | `primitivesAsString`, `prefersDecimal`, custom schema, `pathGlobFilter`, `lineSep='~'`, `allowComments` | typed `dfjson1` (double vs decimal), corrupt JSON captured |
| 6 | Multi-line JSON | `data/simple_json_multiline3.txt` | `multiLine=True` + schema | records spanning lines parsed as single rows |
| 7 | Schema evolution | `data/schemaevolution/day1–day4` (5 rows each, DIFFERENT schemas) | write to `outputdata/schemaevolutionorc|parquet/` (overwrite + appends); read back with `mergeSchema=True` | evolved DF = union of all columns across all days |
| 8 | Format reads | `outputdata/{csvout,jsonout,xmlout,orcout,parquetout,deltaout}` (9,999 rows each) | `spark.read.csv/json/xml/orc/parquet`, `format("delta").load` | 2-row previews per format; schema carried inside json/orc/parquet/delta |
| 9 | Tables | managed table `custtbl` (9,999 rows) | `spark.read.table()` → `saveAsTable("custtbltarget")` → SQL | new managed table `custtbltarget` + query results |

---

## 3. Data this notebook uses

All under `/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/`:

| Path | Rows / shape | What it demonstrates |
| --- | --- | --- |
| `dir1_dropme/data/malformeddata1.txt` | 8 data rows | quote/escape/comment/whitespace/null/nan/dateFormat/multiLine |
| `dir1_dropme/data/malformeddata2.txt` | 8 data rows (1 bad date) | corrupt-record capture (one row has a wrong date format) |
| `dir1_dropme/data/malformeddata.txt` | 6 data rows | the 3 read modes (permissive/dropMalformed/failFast) |
| `dir1_dropme/data/healthcare_data/patients.csv` | 2,499 rows × 11 cols | custom StructType schema + dtypes introspection |
| `dir1_dropme/data/simple_json.txt`, `simple_json2.txt`, `simple_json3.txt` | 2 records each | JSON options (primitivesAsString, prefersDecimal, custom schema, glob filter) |
| `dir1_dropme/data/simple_json_multiline3.txt` | 2 multi-line records | multi-line JSON reading (`multiLine=True`) |
| `dir1_dropme/data/schemaevolution/day1–day4` | 5 rows each, 4 different schemas | schema-evolution case study (columns change across days — details at cell 17) |
| `dir1_dropme/outputdata/{csvout,jsonout,xmlout,orcout,parquetout,deltaout}` | 9,999 rows each | format reads (regenerated 2026-12-05 from `custs_header`) |
| table `catalog1_dropme.schema1_dropme.custtbl` | 9,999 rows | managed-table read / `saveAsTable` |

Sample of the malformed demo file (shows why each option exists):

```text
1,    'irfan,mohamed',20.3,2025-18-12   ← comma inside quotes (quote="'"), leading spaces
5,'vini|'s',50.22,2025-19-12            ← quote inside data (escape="~")
7,'pradeep 
is our 
aspirant',200,2025-19-12  ← multi-line record
8,'na',-1,2025-20-12                    ← nullValue='na', nanValue=-1
```

---

## 4. Cell-by-cell guide — what it does, input, output (33 cells)

Cells 1, 3, 6, 9, 15, 16, 22, 23, 25, 27, 29, 31 are documentation (`md`) cells that frame each lesson; the tables below cover every executable cell plus the key reference docs.

### Part A — CSV advanced options (cells 1–10)

| Cell | What it does | Input | Output |
| --- | --- | --- | --- |
| 1–3 | md: intro + the full `spark.read.csv` option signature categorized (very important / important / good-to-know-once); concept — **quote** = data contains the delimiter, **escape** = data contains the quote char. | sample rows in doc | option reference + quote/escape mental model |
| 4 | Full messy-read demo. | `malformeddata1.txt` (8 data rows: quoted commas, `~`-escaped quotes, `#` comments, a multi-line record, `na`, `-1`, `yyyy-dd-MM` dates) + DDL schema `custid int,name string,age double,dt date` + `quote="'"`, `escape="~"`, `comment='#'`, whitespace trim, `nullValue='na'`, `nanValue=-1`, `dateFormat='yyyy-dd-MM'`, `maxColumns`, `maxCharsPerColumn`, `multiLine=True` | `df1.show(10,False)`: 8 clean rows — `irfan,mohamed` stays one name, `sarubala's` un-escaped, multi-line record joined, dates → `2025-12-18/19/20`, row 8 → NULL/NaN, comments skipped |
| 5 | Schema introspection + dynamic column typing. | `healthcare_data/patients.csv` (2,499 rows × 11 cols) + custom `StructType` | prints `df1.schema` (StructFields), `df1.columns` (11 names), `df1.dtypes` ((name,type) tuples); loop splits **8 string** vs **3 non-string** (`SeniorCitizen`, `drugid`, `DrugCharges`) columns — the recipe for building custom schemas programmatically |
| 7 | Permissive mode + time-filtered read. | `malformeddata1.txt` + `mode='permissive'`, `multiLine=True`, `modifiedAfter='2026-11-19'`, `maxCharsPerColumn='100'` | `display(df1)` — the same 8 rows (file mtime passes the filter); shows incremental-style consumption |
| 8 | Corrupt-record capture. | `malformeddata2.txt` (8 rows; row 4's date `2025-12-18` violates `dateFormat='yyyy-dd-MM'`) + schema with trailing `corruptcol` + `columnNameOfCorruptRecord='corruptcol'` | 8 rows — row 4's `dt`=NULL and its entire raw text stored in `corruptcol`; the 7 clean rows unaffected (permissive mode) |
| 10 | The 3 read modes. | `malformeddata.txt` (6 data rows, some corrupt) + same options each read | **permissive**: bad rows visible in `corrupt_record` (RCA-friendly); **dropMalformed**: corrupt rows dropped; **failFast**: would throw — its `show()` is deliberately commented out because errors surface only on action |

### Part B — JSON advanced options (cells 11–14)

| Cell | Type | What it does / **In** / **Out** |
| --- | --- |
| 11 | md | JSON option reference: **very important** (path, schema, columnNameOfCorruptRecord, dateFormat, timestampFormat, multiLine, pathGlobFilter, recursiveFileLookup); JSON has **no header, no sep, no inferSchema** — instead `primitivesAsString`, `prefersDecimal`, `allowComments`, `allowSingleQuotes`, `allowUnquotedFieldNames`, `lineSep`, `samplingRatio`, `dropFieldIfAllNull`, … (doc-only) |
| 12 | py | JSON typing basics. **In:** `simple_json.txt` (2 records like `{"id":1,"name":"irfan","amt":20.3}`) + `primitivesAsString=False` ≈ inferSchema — types auto-detected. **Also in:** `samplingRatio=.01`, then `prefersDecimal=True`. **Out:** `printSchema()` ×2 — schema inferred (`amt` double, `dop`/`id`/`name` string); prefersDecimal variant → `amt` as `decimal`. |
| 13 | py | Custom JSON schema + folder glob read. **In:** `data/` folder + `pathGlobFilter='simple_json3*.txt'`, `recursiveFileLookup=True`, `lineSep='~'`, `allowComments`, `allowSingleQuotes`, `allowUnquotedFieldNames`, `useUnsafeRow`, `dropFieldIfAllNull`, `modifiedAfter='2026-10-22'` + custom `StructType` (DecimalType/DateType) + `columnNameOfCorruptRecord`. **Out:** `dfjson1` with the declared schema + `corruptrecord` column (schema print + `show(10,False)`); second read without a custom schema shows inference instead. |
| 14 | py | Multi-line JSON. **In:** `simple_json_multiline3.txt` (records spanning several lines) + DDL schema `id int,name string,amt float,dop date,corruptrecord string` + `multiLine=True`, `allowComments=True`, `dateFormat='yyyy-dd-MM'`. **Out:** each multi-line record parsed as ONE row — `printSchema()` + `show(10,False)`. |

### Part C — Serialized formats & schema evolution (cells 15–21) — the source files (5 rows each) evolve per day: day1 `custid,fname,lname`; day2 adds `age,profession`; day3 drops `lname` and reorders; day4 renames `age`→`custage`

| Cell | Type | What it does / **In** / **Out** |
| --- | --- |
| 15 | md | ORC/Parquet/Delta advanced features: **mergeSchema** (interview point — SCHEMA EVOLUTION), pathGlobFilter, recursiveFileLookup, modifiedBefore/After; problem statement: source sends data on a schedule. |
| 16 | md | Case study: the source adds more/less attributes at the consumer's request without data-engineering's knowledge — the schema-evolution strategy answers this. |
| 17 | py | **Without** schema evolution — the failure mode. **In:** `schemaevolution/day*` (all four day-files, different schemas) read as one DataFrame. **Out:** misaligned DF — only overlapping columns survive (`custid, fname, lname, age, profession`), nulls/shifted values where the files disagree. |
| 18 | py | **With** schema evolution (ORC) — build the evolving target. **In:** day1–day3 CSVs. **Out:** `outputdata/schemaevolutionorc/` — day1 `mode='overwrite'`, day2 & day3 `mode='append'`. |
| 19 | py | Read the ORC target back with evolution. **In:** `schemaevolutionorc/` + `mergeSchema=True`. **Out:** `df3` — the evolved DataFrame: union of every column from every appended version, correctly typed, nulls where absent. |
| 20 | py | Same pipeline in **Parquet**. **In:** day1–day4 CSVs. **Out:** `outputdata/schemaevolutionparquet/` — day1 `overwrite`, day2–day4 `append`. |
| 21 | py | Read the evolved Parquet target. **In:** `schemaevolutionparquet/` + `mergeSchema=True`. **Out:** `df_evolved` — all columns from all days, including the renamed `custage`, correctly typed. |

### Part D — Reading every format & tables (cells 22–33)

| Cell | Type | What it does / **In** / **Out** |
| --- | --- |
| 22 | md | Section intro: reading data from other formats. |
| 23 / 24 | md / py | **CSV** read of a write-output. **In:** `outputdata/csvout` (9,999 rows, written WITHOUT header). **Out:** 2-row `show()` — columns come back `_c0…_c4` (ties back to notebook 1's default-columns lesson). |
| 25 / 26 | md / py | **JSON** read. **In:** `outputdata/jsonout`. **Out:** 2-row `show()` — schema carried inside the JSON; columns alphabetical (`age, custid, fname, lname, profession`). |
| 27 / 28 | md / py | **XML** read. **In:** `outputdata/xmlout` + `rowTag="cust"`. **Out:** 2-row `show()` — `rowTag` tells Spark where each `<cust>` record starts/ends. |
| 29 / 30 | md / py | **Serialized** reads. **In:** `outputdata/orcout`, `parquetout`, `deltaout`. **Out:** three 2-row `show()`s — orc/parquet/delta carry the schema inside the files, no options needed. |
| 31 | md | Heading: reading delta files & delta table data (the LAKEHOUSE side — heavy focus later in the course). |
| 32 | py | Managed-table read + copy. **In:** table `catalog1_dropme.schema1_dropme.custtbl` (9,999 rows). **Out:** reads via `spark.read.table()`; writes a copy to new managed table **`custtbltarget`** (`saveAsTable`, `mode='overwrite'`); queries via `spark.sql` — DataFrame API and SQL are interchangeable. |
| 33 | sql | Pure SQL query. **In:** table `custtbl`. **Out:** the same data through a SQL cell. |

---

## 5. Cheat sheet — what to remember

**Read modes (`mode=`)** — `permissive` (default: bad rows survive, captured in a corrupt-record column) · `dropMalformed` (bad rows dropped) · `failFast` (job fails on action). Add `columnNameOfCorruptRecord="mycol"` plus a trailing string column in your schema to control where bad rows land — the standard pattern for root-cause analysis / quarantine.

**quote vs escape** — `quote` protects delimiters inside a field; `escape` protects quote characters inside quoted data. Both default `"`.

**Nulls & values** — `nullValue='na'` (string nulls), `nanValue=-1` (numeric NaN), `dateFormat='yyyy-dd-MM'` when the source deviates from Spark's native `yyyy-MM-dd`.

**JSON has no header/sep/inferSchema** — use `primitivesAsString` (types off), `prefersDecimal` (decimal over double), `allowComments`/`allowSingleQuotes`/`allowUnquotedFieldNames`, `lineSep`, `multiLine`, `dropFieldIfAllNull`.

**Schema evolution** — when files with different schemas accumulate in one folder: read with `mergeSchema=True` (orc/parquet/delta) → all columns from all versions, nulls where absent. Without it, columns misalign/come back null.

**Incremental reads** — `modifiedAfter` / `modifiedBefore` + `pathGlobFilter` + `recursiveFileLookup` for landing-zone consumption patterns.

**Format readers** — `spark.read.csv/json/xml/orc/parquet`, `spark.read.format("delta").load(path)`, `spark.read.table("catalog.schema.table")`; XML needs `rowTag`.

---

## 6. Summary (the whole notebook in one paragraph)

This notebook teaches you to read REAL-world messy data: quoted, escaped, commented, multi-line, null-ridden CSVs (options: quote/escape/comment/whitespace/nullValue/nanValue/dateFormat/maxColumns/multiLine); JSON with unusual quoting, comments, custom line separators and multi-line records; and incrementally-evolving serialized sources — handled safely with the three read modes (permissive + corrupt-record capture for RCA, dropMalformed, failFast) and `mergeSchema=True` to combine ORC/Parquet schemas as the source evolves (day1→day4 columns added/dropped/renamed). It closes the read-ops module by reading every output format the write-ops notebook produces (csv/json/xml/orc/parquet/delta) plus managed Delta tables (`spark.read.table` / `saveAsTable` / SQL), proving the DataFrame API and SQL are interchangeable.

---

## 7. Known issues & history in this workspace

* The catalog was dropped/recreated on 2026-12-05, wiping all `dir1_dropme/data/` files this notebook reads. Every input file was restored from the instructor's Google Drive source and verified byte-for-byte (32 files, including `malformeddata1/2.txt`, `patients.csv`, `simple_json*`, `schemaevolution/day1-4`, `healthcare_data/`, `logistics_project_data/`).
* **Cells 24, 26, 28, 30 originally read instructor-legacy paths** (`/Volumes/workspace/wd36schema/ingestion_volume/target/...`) that don't exist in this workspace — repointed 2026-12-05 to `dir1_dropme/outputdata/{csvout,jsonout,xmlout,orcout,parquetout,deltaout}`, and the six outputs were regenerated from `custs_header` (9,999 rows; XML written with `rowTag="cust"`). The write-ops notebook will overwrite them when you run it.
* Cell 10's `failFast` read deliberately has its `show()` commented out (uncomment it to see the exception) — failFast errors surface only when an action runs.
* `outputdata/schemaevolutionorc/` & `schemaevolutionparquet/` are (re)created by cells 18–20 themselves — run those in order.
* Cells may show "executed out of order" warnings after re-runs — harmless; re-run from the schema-evolution section (cell 17) if `df1` state looks wrong.
* See `README-1-Basic-Readops-Important.md` (same folder) for the module-wide warnings: never "Run All" notebook 1 (its drop-catalog cell wipes the volume), gdown/put quirks on serverless.
