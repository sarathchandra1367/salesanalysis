Big Data Analytics (23AID302) - Assignment 2
Sales Data Processing and Business Intelligence Using Spark DataFrames

Name: K. Jai Sarath Chandra
Roll Number: DL.AI.U4AID24019

Project structure
src/main/scala/SalesAnalysis.scala - Scala + Spark DataFrame program (all tasks)
data/sales_data.csv - dataset (200 sales transactions, created by me; includes a few missing/invalid values on purpose)
build.sbt and project/build.properties - build files (Scala 2.12.18, Spark 3.5.1, sbt 1.10.7)
program_output.txt - full console output of all analytical operations
screenshots/ - console output and Spark UI screenshots

Dataset columns: TransactionID, ProductName, Category, StoreLocation, QuantitySold, UnitPrice, TransactionDate

How to run
Install JDK (11, 17 or 21) and sbt
In the project folder run: sbt run
Open http://localhost:4040 to view the Spark UI and DAG
Key results
200 records loaded; 7 removed during cleaning (4 with missing values, 3 with invalid quantity or price), leaving 193
Highest revenue category: Electronics (3,583,000)
Highest revenue location: Kolkata (1,150,700)
Best-selling product by units: Cooking Oil (112 units)
Transactions with total sales above 10,000: 95
Output screenshots

Schema and missing values Totals and category revenue Top products and locations Grouping and aggregation RDD vs DataFrame and plan

Spark UI and DAG screenshots

Jobs tab (35 completed jobs):

Spark UI jobs

DAG of the final show() query (one stage: Scan csv, WholeStageCodegen, mapPartitionsInternal). The filters, select and calculated column were merged by Spark into a single code-generated step, and no shuffle was needed:

DAG

DAG of the RDD reduceByKey job (two stages, separated by a shuffle):

DAG with shuffle

Stages and SQL plan:

Stages SQL plan

RDD vs DataFrame comparison
Aspect	RDD	DataFrame
Data representation	Distributed collection of objects with no schema	Distributed table of rows with named, typed columns (schema)
Optimization	None. Spark runs the functions exactly as written	Catalyst optimizer rewrites the query; Tungsten engine runs it efficiently
Execution plan	Lineage DAG built exactly as coded	Logical plan, optimized logical plan, physical plan, then converted to RDD DAG
Memory / serialization	Java objects, higher serialization and garbage collection cost	Compact binary format, less memory and GC overhead
Code style	Functional (map, reduceByKey), manual key handling	Declarative (groupBy, agg, filter), SQL-like
Best for	Unstructured data and low-level control	Structured data and analytics

In this project the same job (revenue per category) was done both ways and gave identical results. The RDD version needed manual map and reduceByKey; the DataFrame version was one groupBy().agg() line and was optimized automatically. On this tiny dataset the timings (RDD 338 ms, DataFrame 215.6 ms) are only indicative.

Lazy evaluation and how Spark optimizes DataFrame queries

Transformations such as filter, select, withColumn and groupBy do not run anything. They only build a logical plan. Work starts only when an action such as show, count or collect is called. In the program, the lazy-evaluation section defines four transformations and prints a message that no job has run yet. The job only starts at show().

Because Spark sees the whole query before running it, the Catalyst optimizer can improve it. In the explain(true) output the separate filters from the parsed plan were combined into one filter in the optimized plan, and the physical plan scans the CSV with the filters pushed down to the file scan (PushedFilters). Spark also merges the filter, select and calculated column into one whole-stage code-generated step, as shown in the DAG above.
