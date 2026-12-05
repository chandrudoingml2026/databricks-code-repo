# README — `1-Basic-Readops-Important` (Module 2: Spark DataFrame Read Operations)

**Course:** Inceptez DEAI-2026 — Spark DataFrame Read/Write Operations, Notebook 1
**Goal of this notebook:** Learn every fundamental way to READ data from a filesystem (Unity Catalog Volumes) into Spark DataFrames — catalogs/volumes, SparkSession, CSV options (header, sep, inferSchema, schema), multi-file/multi-path reads, and all built-in formats (csv, json, xml, orc, parquet, delta, tables).

---

## 1. Whole-file summary (what you learn, in order)

The notebook is a progressive lesson with 7 conceptual blocks:

1. **Data-lake setup (cells 1–20)** — Install `gdown`, create a full Unity Catalog stack (`catalog1_dropme` → `schema1_dropme` → `volume1_dropme` → folders/files), load the instructor's course data from Google Drive into the volume, and verify it. This mirrors what a real ingestion developer does: stand up storage, then load raw files.
2. **SparkSession basics (cells 21–29)** — What the `spark` object is, how `SparkSession.builder.getOrCreate()` reuses the session Databricks already created, and how a typical Spark application is structured (E→L→T→A).
3. **First DataFrame reads & defaults (cells 30–34)** — Read a CSV with `spark.read.csv`, and see what happens with NO options: columns named `_c0…_cn`, everything typed as `string`.
4. **CSV read options, one at a time (cells 35–43)** — `header=True` vs `.toDF(...)`, `printSchema()`, `inferSchema=True` (+ cost warning), `samplingRatio`, `sep='~'` for other delimiters, and the 5 equivalent coding styles (inline options, `.option()` chain, `.options()`, `.format("csv").load()`, unified source-agnostic syntax).
5. **Multiple files & multiple paths (cells 44–51)** — Wildcard globs (`custs_header*`), lists of paths (`path=[...]`), `pathGlobFilter`, and `recursiveFileLookup` for multi-region landing zones (NY/TX).
6. **Custom schemas (cells 52–54)** — Three alternatives to `inferSchema`: `.toDF()` names, a DDL-style string schema (`"id integer,fname string,…"`), and the industry-standard `StructType([StructField(...)])` programmatic schema.
7. **Other formats & lakehouse tables (cells 55–65)** — Write the CSV out as JSON/XML/ORC/Parquet/Delta + a managed table, then read every format back with its dedicated reader (`spark.read.json/xml/orc/parquet`, `format("delta").load()`, `spark.read.table()`).

---

## 2. How to run this notebook (IMPORTANT — read first)

Run in this order, top to bottom, BUT only after understanding the warning below:

1. Cell 2: `%pip install gdown` → then restart the Python session (the install cell and restart are separate steps).
2. Cells 11–14: recreate `catalog1_dropme`, `schema1_dropme`, `volume1_dropme`, and the demo table.
3. Cell 19: one-time data setup (downloads course files from Google Drive into the volume).
4. Cell 5: verify the volume layout is complete.
5. Then run the teaching cells in order.

> ⚠️ **DO NOT casually "Run All"** — cells 10–11 execute `drop catalog if exists catalog1_dropme cascade`, which **wipes the catalog, the volume, and ALL course data**. Every full re-run destroys the data the later cells need, and it must be reloaded with cell 19 (this already happened twice: 2026-11-28 and 2026-12-05). If a cell fails with `[PATH_NOT_FOUND]`, the volume data is missing — re-run the setup, don't "fix" the code.

> ⚠️ **gdown quirks** — occasional `Cannot retrieve the public link` errors are Google rate limits: just re-run. On serverless compute, `dbutils.fs.cp` from driver-local `file:/tmp/...` is blocked (`LocalFilesystemAccessDeniedException`) — write volume files with `dbutils.fs.put(content, overwrite=True)` instead (that is why cell 19 uses `put`).

---

## 3. Data layout inside the volume

Everything lives under `/Volumes/catalog1_dropme/schema1_dropme/volume1_dropme/`:

| Path | Contents | Used by |
| --- | --- | --- |
| `dir1_dropme/custs` | 9,999-row customer CSV, NO header | default-behavior, toDF, schema demos |
| `dir1_dropme/custs_header` | same 9,999 rows WITH header row | first header=True read |
| `dir1_dropme/data/custs_header_oth_del` | tiny CSV, header, `~` delimiter | sep/delimiter demo |
| `sourcedir/NY/custs_header_NY` | 12 rows, NY region | multi-source read |
| `sourcedir/TX/custs_header_TX` | 5 rows, TX region | multi-source read |
| `sourcedir/custs_head/custs_header_main` | full 9,999-row file | multi-source recursive read |
| `data/cust_json`, `cust_xml`, `custorc`, `custparquet`, `custdelta` | files written by cell 56, re-read in cells 58–62 | format demos |
| `course_data/` | verbatim staging copy of the whole Drive folder | backup |

Sample row: `4000001,Kristina,Chung,55,Pilot` (custid, fname, lname, age, profession).

---

## 4. Cell-by-cell guide

Cell numbers = position in the notebook (1–65). `md` = markdown (documentation), `py`/`sql` = executable.

### Part A — Setup & the Data Lake (cells 1–20)

| Cell | Type | What it does / teaches |
| --- | --- | --- |
| 1 | md | Course goal statement: becoming a data ingestion developer/engineer. |
| 2 | py | `%pip install gdown` — installs the Google Drive download library used by the setup cells. |
| 3 | md | (empty spacer) |
| 4 | py | Original instructor download cell: `gdown.download_folder` → `/tmp/course_data`, then `dbutils.fs.cp` into the volume. Cancelled — fails on serverless (local `file:/tmp` copy is blocked). Superseded by cell 19. |
| 5 | py | Setup verification: checks the 6 expected volume paths (`dir1_dropme/custs`, `custs_header`, `data/custs_header_oth_del`, `sourcedir/NY`, `TX`, `custs_head`) and lists the volume. Run this after setup to confirm data is loaded. |
| 6–8 | md | (empty spacers) |
| 9 | md | Core concept: Unity Catalog hierarchy — Catalog → Schema → **Volume = DATALAKE** (files) vs Catalog → Schema → **Tables = LAKEHOUSE** (tables on top of the datalake), with ASCII trees. |
| 10 | py | `spark.sql("drop catalog if exists catalog1_dropme cascade")` — clean slate, run via Python. ⚠️ destructive; wipes everything below. |
| 11 | sql | Drops the catalog (cascade) then `create catalog catalog1_dropme` — SQL way of the same setup. |
| 12 | sql | `create database schema1_dropme` — the schema level between catalog and objects. |
| 13 | sql | `create volume volume1_dropme` — the "data lake" that will hold the course files. |
| 14 | sql | Creates demo table `sample_table_dropme(id, name)` and inserts 3 rows — lakehouse/table side of the comparison. |
| 15 | sql | Inserts 2 more rows into `sample_table_dropme` — practice with `insert into`. |
| 16 | py | `dbutils.fs.put(...)` writes a small text file into `dir1_dropme` — how to load a file programmatically without the UI. |
| 17 | py | (empty scratch cell) |
| 18 | md | Instructor note: "PLS GO AND ADD DATA INTO THE ABOVE VOLUME" — manual-upload instruction; cell 19 automates it. |
| 19 | py | One-time data setup (added by assistant): downloads the whole Drive course folder with gdown, stages a verbatim copy in `course_data/`, and writes the exact layout the notebook's read cells expect (including `sourcedir/NY/TX/custs_head`). Re-run only if the volume was wiped. |
| 20 | md | Recap: we now understand VOLUMES (datalake) vs TABLES (lakehouse) in Unity Catalog. |

### Part B — SparkSession (cells 21–29)

| Cell | Type | What it does / teaches |
| --- | --- |
| 21 | md | Framing: Spark SQL/DSL = Extract + Load first (this notebook), Transform + Analyze later (bread & butter). |
| 22 | py | `print(spark)` — shows the SparkSession object Databricks pre-creates in every notebook; you never build it from scratch here. |
| 23 | py | "ALL ABOUT SPARK SESSION": `SparkSession.builder.getOrCreate()` returns the SAME existing object (compare the printed addresses); `spark.stop()` is commented out on purpose. |
| 24 | md | Section intro: create DataFrames from the filesystem; links the instructor's Drive folder. |
| 25 | md | Anatomy of a Spark application: Core APIs (obsolete), SQL/DataFrame (important), Streaming (mid-level). |
| 26 | py | `dbutils.fs.mkdirs(dir1_dropme)` — creates the working folder inside the volume. |
| 27 | py | Imports SparkSession and calls `getOrCreate()` again — reinforces the reuse concept. |
| 28 | md | Filesystem URIs beyond DBFS: `file:///`, `hdfs:///`, `dbfs:///`, `gs:///`, `s3:///`, `adls:///`, `blob:///` — where a volume sits among them. |
| 29 | md | Overview of read/extract: different sources (fs & databases) × different built-in formats (csv/json/orc/parquet/delta/tables). |

### Part C — First reads & default behavior (cells 30–34)

| Cell | Type | What it does / teaches |
| --- | --- |
| 30 | py | First real read: `spark.read.csv(custs_header, header=True, inferSchema=True)` → `printSchema()` + `display(df.limit(5))`. Types come out as int/string correctly. |
| 31 | py | Default behavior with NO options: columns named `_c0.._c4`, every column `string`. Also contrasts `.show(10)` (plain text) vs `display()` (interactive table). |
| 32 | md | Reference: the full `spark.read.csv()` signature — every option that exists (sep, quote, escape, header, inferSchema, nullValue, dateFormat, mode, multiLine, samplingRatio, pathGlobFilter, recursiveFileLookup, modifiedBefore/After, …). Use it as a cheat sheet. |
| 33 | md | Sample data preview: `custs` (headerless) vs `custs_header` (with header row) so you know which file suits which option. |
| 34 | py | `format("csv").option('header',True).load(custs)` — mistake demo: applying `header=True` to a HEADERLESS file steals the first data row as column names (`4000001`, `Kristina`, …). Lesson: match options to the file. |

### Part D — CSV options one by one (cells 35–43)

| Cell | Type | What it does / teaches |
| --- | --- |
| 35 | py | **#1 Header concepts**: `header=True` promotes the first row to column names; alternatively read headerless + `.toDF("id","fname",…)` to name columns yourself. |
| 36 | py | **#2 `printSchema()`** — the DataFrame equivalent of `DESCRIBE table`; prints names, types, nullability. |
| 37 | py | **#3 `inferSchema=True`** — Spark scans data to detect real types (age → integer). Warning: extra full scan = cost; also brittle (a row with age `THIRTY SIX` breaks inference for that column). |
| 38 | md | Performance note: limit how much data inferSchema scans with `samplingRatio`. |
| 39 | py | `inferSchema=True, samplingRatio=.10` — infers from a 10% sample; plus `.where("id in (…)")` filtering and `.toDF()` renaming. |
| 40 | py | **#4 `sep='~'`** — reading a `~`-delimited file (`custs_header_oth_del`); `sep` = `delimiter` (same thing). |
| 41 | py | **#5 Five equivalent coding styles**, all producing the same DataFrame: (a) inline `spark.read.csv(path, opts…)`, (b) chained `.option()` calls, (c) `.option()` + `.format("csv").load()`, (d) one `.options(dict)` call, (e) `format("csv").options(...).load()` — the preferred, source-agnostic form (swap "csv" for parquet/delta/bigquery without changing style). |
| 42 | md | Section intro: the preferred read pattern for built-in sources with the fundamental options. |
| 43 | py | The compact preferred form in one line: `spark.read.csv(path, inferSchema=True, header=True, sep='~')` → `show(2)`. |

### Part E — Multiple files, multiple paths, multiple regions (cells 44–51)

| Cell | Type | What it does / teaches |
| --- | --- |
| 44 | md | Extended options for EXTERNAL sources (bigquery/redshift/athena/synapse) — external connectors need `.format("<connector>")` to route to the right package. |
| 45 | py | `spark.read.options(header, inferSchema, sep).format("csv").load(...)` — the unified syntax applied to the `~` file. |
| 46 | md | Section intro: reading multiple files & multiple paths. |
| 47 | py | Wildcard read: `custs_header*` glob loads every matching file into ONE DataFrame (9,999 rows). |
| 48 | py | `path=[p1, p2]` — a list of paths (direct + wildcard mixed) reads from multiple locations in one DataFrame (19,998 rows = 9,999 × 2 copies). |
| 49 | md | Business framing: source systems of different regions (NY, TX, CA) landing in different folders — how to consume them together. |
| 50 | py | Multi-source read with `pathGlobFilter="custs_header_*"` (NY+TX → 15 rows), then adding `recursiveFileLookup=True` + the `custs_head` root (→ 10,014 rows): consolidation, deep folder traversal, and filename-pattern filtering in one call. |
| 51 | py | Schema alternatives to `inferSchema`, all on the same file: `.toDF()` renames; `inferSchema` auto-typing; simple DDL string `"id integer,fname string,…"`; and the standard `StructType([StructField("id",LongType(),False),…])` — explicit types, nullability, complex-schema support, better performance. |

### Part F — Custom schemas deep-dive (cells 52–54)

| Cell | Type | What it does / teaches |
| --- | --- |
| 52 | md | Concept recap: 2 basic options (inferSchema / toDF) + 2 more (DDL string schema / StructType), with datatype doc links. |
| 53 | py | Practice run of all four approaches side by side (toDF → string schema → StructType), each printing `printSchema()` — see the type difference (string vs integer vs Short/LongType) between them. |
| 54 | md | Teaser for later: what if one file has an extra column? Answer: `unionByName` (schema evolution), covered in the write-ops notebook. |

### Part G — Other formats & the lakehouse read (cells 55–65)

| Cell | Type | What it does / teaches |
| --- | --- |
| 55 | md | Section intro: reading other formats (do after the write-ops notebook). |
| 56 | py | The one WRITE cell (setup for the reads below): writes the in-memory CSV DataFrame out as **json, xml (rowTag="cust"), orc, parquet, delta**, and `saveAsTable(custtbl)` — creating the files the next cells read. |
| 57 | md | Heading: reading JSON. |
| 58 | py | `spark.read.json(cust_json)` — JSON is self-describing: schema & column order come from the data itself (`age, fname, id, lname, prof` — alphabetical). |
| 59 | md | Heading: reading XML. |
| 60 | py | `spark.read.xml(cust_xml, rowTag="cust")` — XML needs the row tag to know where a record starts. |
| 61 | md | Heading: reading serialized binary formats (orc/parquet/delta). |
| 62 | py | `spark.read.orc(...)` / `spark.read.parquet(...)` / `format("delta").load(...)` — columnar, compressed, schema-carrying formats; no parsing options needed. |
| 63 | md | Heading: reading a Delta/managed table (the LAKEHOUSE side). |
| 64 | py | `spark.read.table("catalog1_dropme.schema1_dropme.custtbl")` + `spark.sql("select … where prof='Pilot'")` — reading a managed table directly and mixing SQL with DataFrame API. |
| 65 | md | Final recap of the 9 skills learned: catalog/volume management, SparkSession, data upload, `spark.read.csv` styles & options (header, sep, inferSchema, toDF), custom schemas (string & StructType), samplingRatio/recursiveFileLookup/pathGlobFilter, multi-format reads, and the overall set of `spark.read.*` functions. |

---

## 5. Cheat sheet — what to remember

**Five ways to write the same read (cells 41–45):**

* `spark.read.csv(path, header=True, inferSchema=True, sep='~')` — quick inline
* `spark.read.option("header",True).option("sep","~").csv(path)` — chained single options
* `spark.read.options(header="True", sep="~", inferSchema="true").format("csv").load(path)` — multiple options, preferred & source-agnostic

**Column names** — 4 sources, in increasing explicitness: default `_c0.._n` → `header=True` (take from file) → `.toDF(names)` (rename after) → `.schema(...)` (define before reading).

**Types** — default `string` → `inferSchema=True` (scans data; use `samplingRatio` to limit cost; breaks on dirty values) → DDL string schema → `StructType([StructField(name, Type(), nullable)])` (best: explicit, complex-capable, fastest).

**Multi-file reads** — wildcard `path*` in one path; `path=[p1,p2,…]` list for several locations; `pathGlobFilter="pattern"` to keep only matching filenames; `recursiveFileLookup=True` to descend subfolders.

**Format readers** — `spark.read.csv / json / xml / orc / parquet`, `spark.read.format("delta").load(path)`, `spark.read.table("catalog.schema.table")`. XML needs `rowTag`; JSON/parquet/orc/delta carry their own schema.

**Show vs display** — `.show(n)` plain text; `display(df)` rich interactive table (Databricks-specific).

---

## 6. Known issues & history in this workspace

* Cells 10–11 drop the catalog with CASCADE — every full "Run All" wipes the volume data (happened 2026-11-28 and 2026-12-05). Reload with cell 19, verify with cell 5.
* Cells 4 and 19 show cancelled/error states on serverless — cell 4 uses the blocked local-`file:/tmp` copy; cell 19 is the working replacement (gdown + `dbutils.fs.put`).
* Cells 56 writes the format demo files (`data/cust_json`, `cust_xml`, `custorc`, `custparquet`, `custdelta`, table `custtbl`) — after a catalog wipe, re-run cell 56 before cells 58–64 or they fail with `PATH_NOT_FOUND` / table-not-found.
* `sourcedir/` (NY/TX/custs_head) is NOT in the instructor's Drive folder — it is a custom layout built by the setup cell. If lost, it must be rebuilt (NY/TX from the Drive `custsmodified_NY/TX` files renamed `custs_header_NY/TX`, custs_head from a copy of `custs_header`).

*Related notebooks in this module:* `3-Basic-WriteOps` (write operations), `2-…` read-ops continuation — the `outputdata/` files seen in the volume come from the write-ops lessons.
