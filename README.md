# Big Data Analytics (23AID302) - Assignment 2
## Sales Data Processing and Business Intelligence Using Spark DataFrames

**Name:** K. Jai Sarath Chandra
**Roll Number:** DL.AI.U4AID24019

## Project structure
- `src/main/scala/SalesAnalysis.scala` - Scala + Spark DataFrame program (all tasks)
- `data/sales_data.csv` - dataset (200 sales transactions, created by me; includes a few missing/invalid values on purpose)
- `build.sbt` - build file (Scala 2.12.18, Spark 3.5.1)

Dataset columns: TransactionID, ProductName, Category, StoreLocation, QuantitySold, UnitPrice, TransactionDate

## How to run
1. Install JDK (11, 17 or 21) and sbt
2. In the project folder run: `sbt run`
3. Open http://localhost:4040 to view the Spark UI and DAG

## Output screenshots
<add console output screenshots here>

## Spark UI and DAG screenshots
<add Spark UI Jobs / DAG / SQL plan screenshots here>

## RDD vs DataFrame comparison

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Distributed collection of objects with no schema | Distributed table of rows with named, typed columns (schema) |
| Optimization | None. Spark runs the functions exactly as written | Catalyst optimizer rewrites the query; Tungsten engine runs it efficiently |
| Execution plan | Lineage DAG built exactly as coded | Logical plan, optimized logical plan, physical plan, then converted to RDD DAG |
| Memory / serialization | Java objects, higher serialization and garbage collection cost | Compact binary format, less memory and GC overhead |
| Code style | Functional (`map`, `reduceByKey`), manual key handling | Declarative (`groupBy`, `agg`, `filter`), SQL-like |
| Best for | Unstructured data and low-level control | Structured data and analytics |

In this project the same job (revenue per category) was done both ways. The RDD version needed manual `map` and `reduceByKey`; the DataFrame version was one `groupBy().agg()` line and was optimized automatically.

## Lazy evaluation and how Spark optimizes DataFrame queries
Transformations such as `filter`, `select`, `withColumn` and `groupBy` do not run anything. They only build a logical plan. Work starts only when an action such as `show`, `count` or `collect` is called. Because Spark sees the whole query before running it, the Catalyst optimizer can improve it: it pushes filters down to the file scan (predicate pushdown), reads only the columns needed (column pruning), combines adjacent filters, and picks efficient physical operators (for example partial aggregation before a shuffle). This is visible in the `explain(true)` output and the SQL tab of the Spark UI.
