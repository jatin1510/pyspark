# PySpark Complete Guide

A comprehensive reference for PySpark DataFrame operations, covering basic to advanced concepts for quick revision.

## Table of Contents
1. [Data Reading](#data-reading)
2. [Schema Definition](#schema-definition)
3. [Basic Operations](#basic-operations)
4. [Column Operations](#column-operations)
5. [Filtering and Sorting](#filtering-and-sorting)
6. [String Functions](#string-functions)
7. [Date Functions](#date-functions)
8. [Null Handling](#null-handling)
9. [Array Operations](#array-operations)
10. [Aggregations and Grouping](#aggregations-and-grouping)
11. [Advanced Aggregations](#advanced-aggregations)
12. [Joins](#joins)
13. [Window Functions](#window-functions)
14. [User Defined Functions (UDF)](#user-defined-functions-udf)
15. [Data Writing](#data-writing)

---

## Data Reading

### Standard Imports
```python
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
```

### Reading CSV Files
```python
# With inferSchema
df = spark.read.format('csv')\
    .option('inferSchema', True)\
    .option('header', True)\
    .load('/path/to/file.csv')

# List files in volume
dbutils.fs.ls('/Volumes/workspace/default/spark-guide/')
```

### Reading JSON Files
```python
df = spark.read.format('json')\
    .option('inferSchema', True)\
    .option('header', True)\
    .option('multiLine', False)\
    .load('/path/to/file.json')

df.printSchema()  # View schema
```

---

## Schema Definition

### DDL String Schema
```python
my_ddl_schema = '''
    Item_Identifier STRING,
    Item_Weight STRING,
    Item_Fat_Content STRING,
    Item_Visibility DOUBLE,
    Item_Type STRING,
    Item_MRP DOUBLE,
    Outlet_Identifier STRING,
    Outlet_Establishment_Year INT,
    Outlet_Size STRING,
    Outlet_Location_Type STRING,
    Outlet_Type STRING,
    Item_Outlet_Sales DOUBLE
'''

df = spark.read.format('csv')\
    .schema(my_ddl_schema)\
    .option('header', True)\
    .load('/path/to/file.csv')
```

### StructType Schema
```python
my_struct_schema = StructType([
    StructField('Item_Identifier', StringType(), True),
    StructField('Item_Weight', StringType(), True),
    StructField('Item_Fat_Content', StringType(), True),
    StructField('Item_Visibility', DoubleType(), True),
    StructField('Item_Type', StringType(), True),
    StructField('Item_MRP', DoubleType(), True),
    StructField('Outlet_Identifier', StringType(), True),
    StructField('Outlet_Establishment_Year', IntegerType(), True),
    StructField('Outlet_Size', StringType(), True),
    StructField('Outlet_Location_Type', StringType(), True),
    StructField('Outlet_Type', StringType(), True),
    StructField('Item_Outlet_Sales', DoubleType(), True)
])

df = spark.read.format('csv')\
    .schema(my_struct_schema)\
    .option('header', True)\
    .load('/path/to/file.csv')
```

**Benefits**: Better performance (no schema inference), data type control, nullable constraints

---

## Basic Operations

### Select
```python
# Select specific columns
df.select('Item_Identifier', 'Item_Weight', 'Item_Fat_Content')

# Limit rows
df.limit(10)
```

### Alias (Column Renaming)
```python
# Single column
df.select(col('Item_Identifier').alias('Item_Id'))
```

### withColumnRenamed
```python
# Rename existing column
df.withColumnRenamed("Item_Identifier", "Item_Id")
```

### Drop Columns
```python
# Drop single column
df.drop('Item_Visibility')

# Drop multiple columns
df.drop('Item_Fat_Content', 'Item_MRP')
```

### Drop Duplicates
```python
# Count all rows vs unique rows
df.count()
df.drop_duplicates().count()

# Drop duplicates based on specific column(s)
df.drop_duplicates(['Item_Type'])

# Alternative: distinct()
df.distinct()
```

---

## Column Operations

### withColumn - Add or Modify Columns
```python
# Add literal column
df.withColumn("flag", lit("new"))

# Add computed column
df.withColumn('multiply', col("Item_Weight") * col("Item_MRP"))

# Modify existing column
df.withColumn("Item_Fat_Content", 
    regexp_replace(col("Item_Fat_Content"), "Regular", "reg"))

# Chain multiple withColumn operations
df.withColumn("Item_Fat_Content", regexp_replace(col("Item_Fat_Content"), "Regular", "reg"))\
  .withColumn("Item_Fat_Content", regexp_replace(col("Item_Fat_Content"), "Low Fat", "low"))
```

### Type Casting
```python
# Cast column to different data type
df.withColumn('Item_Weight', col("Item_Weight").cast(StringType()))
df.withColumn('Item_Weight', col("Item_Weight").cast(DoubleType()))
```

---

## Filtering and Sorting

### Filter/Where
```python
# Single condition
df.filter(col('Item_Fat_Content') == 'Regular')

# Multiple conditions with AND
df.filter((col("Item_Type") == 'Soft Drinks') & (col("Item_Weight") < 10))

# Using isin() and isNull()
df.filter(
    col("Outlet_Location_Type").isin("Tier 1", "Tier 2")
    &
    col("Outlet_Size").isNull()
)
```

### Sorting
```python
# Ascending order
df.sort(col("Item_Weight").asc())

# Descending order
df.sort(col("Item_Weight").desc())

# Multiple columns - both descending
df.sort(['Item_Weight', 'Item_Visibility'], ascending=[0, 0])

# Multiple columns - mixed order
df.sort(['Item_Weight', 'Item_Visibility'], ascending=[0, 1])
```

---

## String Functions

### Case Conversion
```python
# Initial caps (Title case)
df.select(initcap("Item_Type"))

# Lowercase
df.select(lower("Item_Type"))

# Uppercase
df.select(upper("Item_Type"))
```

### Split and Indexing
```python
# Split string into array
df.withColumn('Outlet_Type', split('Outlet_Type', ' '))

# Index into array (get specific element)
df.withColumn('Outlet_Type', split('Outlet_Type', ' ')[1])
```

---

## Date Functions

### Current Date
```python
df.withColumn('curr_date', current_date())
```

### Date Addition
```python
# Add 7 days
df.withColumn('curr_date', current_date())\
  .withColumn('week_after', date_add('curr_date', 7))

# Subtract 7 days (negative add)
df.withColumn('week_before', date_add('curr_date', -7))
```

### Date Subtraction
```python
# Add 7 days (negative subtract)
df.withColumn('week_after', date_sub('curr_date', -7))

# Subtract 7 days
df.withColumn('week_before', date_sub('curr_date', 7))
```

### Date Difference
```python
new_df = df.withColumn('curr_date', current_date())\
           .withColumn('week_after', date_add('curr_date', 7))

# Calculate difference in days
new_df.withColumn('datediff', datediff('week_after', 'curr_date'))
```

### Date Formatting
```python
# Format date as string
df.withColumn('week_before', date_format('week_before', 'dd-MM-yyyy'))
```

---

## Null Handling

### Dropping Nulls
```python
# Drop rows with ANY null values (default)
df.dropna()
df.dropna('any')

# Drop rows only if ALL values are null
df.dropna('all')

# Drop rows with null in specific columns
df.dropna(subset=['Outlet_Size'])
```

### Filling Nulls
```python
# Fill all null values
df.fillna('Not Available')

# Fill nulls in specific columns only
df.fillna('Not Available', subset=['Outlet_Size'])
```

---

## Array Operations

### Explode
```python
# Split string into array, then explode into separate rows
df_exp = df.withColumn('Outlet_Type', split('Outlet_Type', ' '))
df_exp.withColumn('Outlet_Type', explode('Outlet_Type'))
```

### Array Contains
```python
# Check if array contains specific value
df_exp.withColumn('Type1_Flag', array_contains('Outlet_Type', 'Type1'))
```

---

## Aggregations and Grouping

### Basic Group By
```python
# Sum
df.groupBy('Item_Type').sum('Item_MRP')
df.groupBy('Item_Type').agg(sum('Item_MRP'))

# Average
df.groupBy('Item_Type').avg('Item_MRP')

# Multiple grouping columns
df.groupBy('Item_Type', 'Outlet_Size').sum('Item_MRP')

# Multiple aggregation functions
df.groupBy('Item_Type', 'Outlet_Size').agg(
    sum('Item_MRP'), 
    avg('Item_MRP')
)
```

**Common aggregation functions**: `sum()`, `avg()`, `min()`, `max()`, `count()`, `countDistinct()`, `first()`, `last()`

---

## Advanced Aggregations

### Collect List
```python
# Collect all values into an array
data = [('user1','book1'), ('user1','book2'), ('user2','book2')]
schema = 'user string, book string'
df_book = spark.createDataFrame(data, schema)

df_book.groupBy('user').agg(collect_list('book'))
# Result: user1 → [book1, book2]
```

### Pivot Tables
```python
# Pivot one column to create multiple columns
df.groupBy('Item_Type').pivot('Outlet_Size').agg(avg('Item_MRP'))

# Result: Rows = Item_Type, Columns = each unique Outlet_Size value
```

**Use case**: Transform rows into columns for cross-tabulation analysis

---

## Conditional Logic

### When-Otherwise
```python
# Simple condition
df.withColumn('veg_flag', 
    when(col('Item_Type') == 'Meat', 'Non-Veg')
    .otherwise('Veg')
)

# Multiple conditions (if-elif-else pattern)
df.withColumn('veg_flag',  
    when((col('Item_Type') != 'Meat') & (col('Item_MRP') < 100), 'Veg Inexpensive')
    .when((col('Item_Type') != 'Meat') & (col('Item_MRP') >= 100), 'Veg Expensive')
    .otherwise('Non-Veg')
)
```

---

## Joins

### Setup Example Data
```python
# Employee DataFrame
dataj1 = [('1','gaur','d01'), ('2','kit','d02'), ('3','sam','d03')]
schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING'
df1 = spark.createDataFrame(dataj1, schemaj1)

# Department DataFrame
dataj2 = [('d01','HR'), ('d02','Marketing'), ('d03','Accounts')]
schemaj2 = 'dept_id STRING, department STRING'
df2 = spark.createDataFrame(dataj2, schemaj2)
```

### Inner Join
```python
# Method 1: Explicit condition
df1.join(df2, df1["dept_id"] == df2["dept_id"], "inner")

# Method 2: Default is inner
df1.join(df2, df1["dept_id"] == df2["dept_id"])

# Method 3: String column name (when names match)
df1.join(df2, "dept_id")
```

### Left Join
```python
df1.join(df2, "dept_id", "left")
```
**Result**: All rows from df1, matching rows from df2, nulls where no match

### Right Join
```python
df1.join(df2, "dept_id", "right")
```
**Result**: All rows from df2, matching rows from df1, nulls where no match

### Anti Join (Left Anti)
```python
# Both are equivalent
df1.join(df2, "dept_id", "anti")
df1.join(df2, "dept_id", "left_anti")
```
**Result**: Rows from df1 that have NO match in df2

### Union and UnionByName
```python
# Union (positional - order matters)
df1.union(df2)

# UnionByName (matches by column names)
df1.unionByName(df2)
```
**Key difference**: `union()` matches by position, `unionByName()` matches by column name

---

## Window Functions

### Setup
```python
from pyspark.sql.window import Window
```

### Row Number
```python
# Sequential numbering
df.withColumn('rowCol', row_number().over(Window.orderBy('Item_Identifier')))
```

### Rank
```python
# Rank with gaps (1, 2, 2, 4)
df.withColumn('rank', rank().over(Window.orderBy('Item_Identifier')))

# Descending order
df.withColumn('rank', rank().over(Window.orderBy(col('Item_Identifier').desc())))
```

### Dense Rank
```python
# Rank without gaps (1, 2, 2, 3)
df.withColumn('dense_rank', 
    dense_rank().over(Window.orderBy('Item_Identifier'))
)
```

**Difference**: `rank()` creates gaps after ties, `dense_rank()` does not

### Cumulative Sum
```python
# Running total
df.withColumn('cum_sum', 
    sum("Item_MRP").over(Window.orderBy("Item_Type"))
)

# Explicit window frame: start to current row
df.withColumn('cum_sum', 
    sum("Item_MRP").over(
        Window.orderBy("Item_Type")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
)

# Reverse cumulative: current row to end
df.withColumn('cum_sum', 
    sum("Item_MRP").over(
        Window.orderBy("Item_Type")
        .rowsBetween(Window.currentRow, Window.unboundedFollowing)
    )
)
```

**Window Frames**:
- `Window.unboundedPreceding`: Start of partition
- `Window.currentRow`: Current row
- `Window.unboundedFollowing`: End of partition
- Can also use integers (e.g., `-2` for 2 rows before)

---

## User Defined Functions (UDF)

### Creating and Using UDFs
```python
# Define Python function
def my_func(x):
    return x * x

# Register as UDF
my_udf = udf(my_func)

# Use in DataFrame
df.withColumn('my_mrp', my_udf('Item_MRP'))
```

### UDF with Explicit Return Type
```python
my_udf = udf(my_func, DoubleType())
```

**Note**: UDFs are slower than built-in PySpark functions because they don't benefit from Catalyst optimizer. Use built-in functions when possible.

---

## Data Writing

### Writing Modes

#### Error Mode (Default)
```python
# Throws error if path already exists
df.write\
    .format('csv')\
    .option('header', True)\
    .save('/path/to/save/')
```

#### Append Mode
```python
# Adds data to existing files
df.write\
    .format('csv')\
    .mode('append')\
    .option('header', True)\
    .option('path', '/path/to/save/')\
    .save()
```

#### Overwrite Mode
```python
# Replaces existing data
df.write\
    .format('csv')\
    .mode('overwrite')\
    .option('header', True)\
    .save('/path/to/save/')
```

#### Ignore Mode
```python
# Does nothing if path exists
df.write\
    .format('csv')\
    .mode('ignore')\
    .option('header', True)\
    .save('/path/to/save/')
```

### File Formats

#### CSV Format
```python
df.write\
    .format('csv')\
    .mode('overwrite')\
    .option('header', True)\
    .save('/path/')
```

#### Parquet Format
```python
df.write\
    .format('parquet')\
    .mode('overwrite')\
    .save('/path/')
```
**Benefits**: Columnar storage, better compression, faster reads

#### Delta Format
```python
df.write\
    .format('delta')\
    .mode('overwrite')\
    .save('/path/')
```
**Benefits**: ACID transactions, time travel, schema evolution, better performance

### Managed Tables (Unity Catalog)

```python
# Create managed table in Unity Catalog
df.write\
    .format('delta')\
    .mode('overwrite')\
    .saveAsTable('my_table')  # Creates workspace.default.my_table
```

**Managed vs External Tables**:
- **Managed**: Databricks manages both metadata AND data. `DROP TABLE` deletes everything.
- **External**: You specify `.option('path', '/your/path/')`. `DROP TABLE` only removes metadata.

**Benefits of Managed Tables**:
- Automatic storage management in Unity Catalog
- Built-in optimizations (Predictive Optimization, Auto Compaction)
- Better governance and lifecycle management
- Three-level namespace: `catalog.schema.table`

### Reading Written Data
```python
df_read = spark.read.format('csv')\
    .option('inferSchema', True)\
    .option('header', True)\
    .load('/path/')

df_read.count()  # Verify
```

---

## Spark SQL

### Temporary Views
```python
# Create temporary view
df.createTempView('my_view')

# Query using SQL
spark.sql("SELECT * FROM my_view WHERE Item_Fat_Content = 'Low Fat'")
```

### SQL in Notebook Cells
```sql
%sql
SELECT * FROM my_view WHERE Item_Fat_Content = 'Low Fat'
```

### Capturing SQL Results
```python
df_sql = spark.sql("SELECT * FROM my_view WHERE Item_Fat_Content = 'Low Fat'")
display(df_sql)
```

---

## Key Concepts Summary

### Transformations vs Actions
- **Transformations** (lazy): `select()`, `filter()`, `withColumn()`, `groupBy()`, `join()`
- **Actions** (trigger execution): `show()`, `display()`, `count()`, `collect()`, `write()`

### DataFrame Immutability
DataFrames are immutable. Every transformation creates a NEW DataFrame:
```python
df2 = df.withColumn('new_col', lit(1))  # df is unchanged, df2 is new
```

### Column References
```python
col('column_name')      # Recommended
df['column_name']       # Works but less flexible
df.column_name          # Works but limited
'column_name'           # String (context-dependent)
```

### Performance Tips
1. **Use built-in functions** over UDFs
2. **Filter early** to reduce data processed
3. **Avoid collect()** on large datasets
4. **Use cache()** for DataFrames used multiple times
5. **Prefer Delta format** for better performance
6. **Use managed tables** for automatic optimizations
7. **Partition large tables** by frequently filtered columns

### Common Patterns

#### Method Chaining
```python
result = df.filter(col('value') > 100)\
           .select('id', 'value')\
           .withColumn('doubled', col('value') * 2)\
           .orderBy('value')\
           .limit(10)
```

#### Creating Test DataFrames
```python
data = [('1', 'Alice'), ('2', 'Bob')]
schema = 'id STRING, name STRING'
df = spark.createDataFrame(data, schema)
```

---

## Quick Reference

### Most Used Functions
- **Reading**: `spark.read.format().option().load()`
- **Selecting**: `select()`, `drop()`
- **Filtering**: `filter()`, `where()`
- **Adding columns**: `withColumn()`
- **Renaming**: `withColumnRenamed()`, `alias()`
- **Aggregating**: `groupBy().agg()`
- **Joining**: `join()`
- **Sorting**: `sort()`, `orderBy()`
- **Writing**: `write.format().mode().save()`

### Essential Imports
```python
from pyspark.sql.functions import *  # All functions
from pyspark.sql.types import *      # Data types
from pyspark.sql.window import Window  # Window functions
```

---

## File Organization

Your learning journey is organized into 6 notebooks:

1. **Beginner**: Data reading, schema, select, filter, basic transformations
2. **Intermediate**: Drops, unions, string/date functions, nulls, grouping
3. **Advanced**: Collect list, pivot, conditional logic, joins
4. **Window Functions**: Ranking, cumulative aggregations
5. **User Defined Functions**: Custom transformations
6. **Data Writing**: Output formats, modes, managed tables, SQL

---

## Additional Resources

- **Databricks Documentation**: Comprehensive guides and API reference
- **Spark SQL Guide**: Official Apache Spark SQL documentation
- **Unity Catalog**: For data governance and managed tables
- **Delta Lake**: For ACID transactions and advanced features

---

**Last Updated**: Based on your 6 PySpark notebooks covering essential concepts from beginner to advanced level.
