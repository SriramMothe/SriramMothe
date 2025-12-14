# Databricks notebook source
# MAGIC %md
# MAGIC ## Read sales data

# COMMAND ----------

dbutils.fs.ls('FileStore/tables/')

# COMMAND ----------


df_sales = spark.read.format('csv').option('inferSchema',True).option('Header',True).load('/FileStore/tables/BigMart_Sales.csv')

df_sales.display()



# COMMAND ----------

df_orders = spark.read.format('csv').option('inferSchema',True).option('Header',True).load('/FileStore/tables/orders.csv')

df_orders.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Json format data

# COMMAND ----------

df_json = spark.read.format("json")\
            .option("inferSchema", True)\
                .option("header", True)\
                    .load("/FileStore/tables/drivers.json")

df_json.display()

# COMMAND ----------

# MAGIC %md

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Schema
# MAGIC ### DDL - Data Defination Language

# COMMAND ----------



# COMMAND ----------

df_sales.printSchema()


# COMMAND ----------

 df_schema = '''
                Item_Identifier string,
                Item_Weight string,
                Item_Fat_Content string,
                Item_Visibility string,
                Item_Type string,
                Item_MRP string,
                Outlet_Identifier string,
                Outlet_Establishment_Year string,
                Outlet_Size string,
                Outlet_Location_Type string,
                Item_Outlet_Sales string '''


df_ddl_schema = spark.read.format('csv')\
    .schema(df_schema)\
        .option('Header',True)\
            .load('/FileStore/tables/BigMart_Sales.csv')

df_ddl_schema.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Struct Type

# COMMAND ----------

from pyspark.sql.types import*

struct_schmea = StructType([
    StructField("Item_Identifier",StringType(), True),
    StructField("Item_Weight",StringType(), True),
    StructField("Item_Fat_Content",StringType(), True),
    StructField("Item_Visibility",StringType(), True),
    StructField("Item_Type",StringType(), True),
    StructField("Item_MRP",StringType(), True),
    StructField("Outlet_Identifier",StringType(), True),
    StructField("Outlet_Establishment_Year",StringType(), True),
    StructField("Outlet_Size",StringType(), True),
    StructField("Outlet_Location_Type",StringType(), True),
    StructField("Outlet_Type",StringType(), True),
     StructField("Item_Outlet_Sales",StringType(), True)
])

df_structtype_schema = spark.read.format("csv")\
    .schema(struct_schmea)\
        .option("header", True)\
        .load("/FileStore/tables/BigMart_Sales.csv") 

df_structtype_schema.display()



# COMMAND ----------

#df_structtype_schema.printSchema()
#df_sales.printSchema()
from pyspark.sql.functions import*

#df_structtype_schema.select('Item_Identifier','Item_Weight').display()

df_structtype_schema.select(col('Item_Identifier'),col('Item_Weight')).display()
df_structtype_schema.select(col('Item_Identifier'),col('Item_Weight'),col('Outlet_Type')).display()

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ### Alias, Filter, isin, isNull, AddColumn, Literal , Cast Column conditions
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
## df_sales.select(col('Item_Identifier').alias('Item_Id')).display()
##df_sales.display()

## Filter
## df_sales.filter(col('Item_Fat_Content')=='Regular').display()

## Filter with AND
##df_sales.filter((col('Item_Fat_Content')=='Regular') & (col('Item_Weight') < 10)).display()

## Filter with isNull()
##df_sales.filter(col('Outlet_Location_Type').isin ('Tier 1','Tier 2')& col('Outlet_Size').isNull()).display()

##df_sales.withColumnRenamed('Outlet_Establishment_Year','Outlet_Est_Year').display()

##df_sales.withColumn('Country_Code', lit(12)).display()

## df_sales.withColumn('Country', lit('USA')).display()


## df_sales.select(col("Item_Weight").cast(StringType())).display()

## df_sales.printSchema()

df_sales.withColumn("Item_Fat_Content", regexp_replace("Item_Fat_Content","Low Fat","LF"))\
    .withColumn("Item_Fat_Content", regexp_replace("Item_Fat_Content","Regular","Reg")).display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Sort, order by, Union conditions

# COMMAND ----------

df_sales.printSchema()
new_df.printSchema()

# COMMAND ----------


from pyspark.sql.types import *
from pyspark.sql.functions import *


## df_sales.sort(col('Item_Weight').asc()).display()

## df_sales.dropDuplicates().display()

new_row = [("FDB57", 20.25,'Regular',0.018801549,'Fruits and Vegetables',222.1772,'OUT035',2004,'Small','Tier 2','Supermarket Type1',5559.43)]

new_df = spark.createDataFrame(new_row,["Item_Identifier","Item_Weight","Item_Fat_Content","Item_Visibility","Item_Type","Item_MRP","Outlet_Identifier","Outlet_Establishment_Year","Outlet_Size","Outlet_Location_Type","Outlet_Type","Item_Outlet_Sales"])


new_df = new_df.withColumn("Outlet_Establishment_Year", col("Outlet_Establishment_Year").cast(IntegerType()))

##new_df.display()
df_sales_append = df_sales.union(new_df)

## all_columns = df_sales.columns

##duplicates = (
   ## df_sales
    ##.groupBy(all_columns)
    ##.count()
    ##.filter(col("count") > 1)
##)

##.display()

##df_sales.count()
##df_sales.count() 


# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

all_columns = df_sales_append.columns

duplicates_append = (
    df_sales_append
    .groupBy(all_columns)
    .count()
    .filter(col("count") > 1)
)

duplicates_append.display()

duplicates_append.dropDuplicates()

duplicates_append.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Drop duplicates example

# COMMAND ----------

from pyspark.sql import SparkSession

##spark = SparkSession.builder.getOrCreate()

data = [
    (1, "Alice", 23),
    (2, "Bob", 25),
    (3, "Alice", 23),   # duplicate of first row
    (4, "David", 23),
    (5, "Bob", 25)      # duplicate of second row
]
columns = ["id", "name", "age"]
df = spark.createDataFrame(data, columns)

'''print("Original DataFrame:")
df.display()

df_no_dup = df.dropDuplicates()

print("After dropping duplicates from  DataFrame:")
df_no_dup.display()

df_dup = df.dropDuplicates(["name","age"])
print("After dropping duplicates based on DataFrame column names:")
df_dup.display()
'''

print("Before dropping duplicates")
df.display()

print("After dropping duplicates")
df.dropDuplicates().display()

print("After dropping duplicates on subset")
df.dropDuplicates(subset=["name","age"]).display()

print("Dropping duplicates on age column")
df.dropDuplicates(subset=["age"]).display()







# COMMAND ----------

## union example
from pyspark.sql.functions import *

data1 = [
    (1, "Alice", 23),
    (2, "Bob", 25),
]
columns1 = ["id", "name", "age"]
df1 = spark.createDataFrame(data1, columns1)

data2 = [
    (3, "Mohan", 26),
    (4, "Baber", 28),
]
columns2 = ["id", "name", "age"]
df2 = spark.createDataFrame(data2, columns2)

df1.display()
df2.display()

df1.union(df2).display()

data3 = [
    ("Rajaji", 28,5,"HYD"),
    ("Kabir", 29,6,"HYD"),
]
columns3 = [ "name", "age","id","city"]
df3 = spark.createDataFrame(data3, columns3)

df1.unionByName(df3,allowMissingColumns=True).display()

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Date Funcations

# COMMAND ----------

from pyspark.sql.functions import *

'''cols_to_drop = ["Outlet_Size", "Outlet_Type", "Outlet_Establishment_Year","Item_Weight","Item_Visibility"]
df_sales = df_sales.drop(*cols_to_drop)'''
## df_sales.display()

df_sales.withColumn('LoadDate',current_date())\
.withColumn('FutureDate',date_add('LoadDate',7))\
.withColumn('LoadDate-7',date_sub('LoadDate',7))\
.withColumn('Date_Diff',datediff('FutureDate','LoadDate'))\
.withColumn('FormattedLoadDate',date_format('LoadDate','dd-MM-yyyy')).display()





# COMMAND ----------

df_sales = spark.read.format('csv').option('inferSchema',True).option('Header',True).load('/FileStore/tables/BigMart_Sales.csv')

df_sales.display()

# COMMAND ----------

## df_sales.dropna(subset = ['Item_Weight']).display()

# Drop rows where atleast one value is null
#df_sales.dropna().display()

# drop rows where all values are null
#df_sales.dropna(how='all').display()

df_sales.fillna({'Item_Weight':-1.0, 'Outlet_Size':'Not Avaialable'}).display()