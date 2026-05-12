# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9df66148-a2ec-40c3-a43e-a8f6b135d283",
# META       "default_lakehouse_name": "Bronze_Layer",
# META       "default_lakehouse_workspace_id": "e86ee210-25e1-4958-a923-444c15ba95ad",
# META       "known_lakehouses": [
# META         {
# META           "id": "9df66148-a2ec-40c3-a43e-a8f6b135d283"
# META         },
# META         {
# META           "id": "ca6da44a-a71c-46e0-9a86-74632a05b3e6"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Hi This is for Read data

# MARKDOWN ********************

# ##This is my First Notebook

# CELL ********************

# MAGIC %%sql
# MAGIC Show tables;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs ls abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

Df=spark.sql("select citykey,City from dimension_city where citykey=102139")
display (Df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/images/Emp.xls",header=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

List=mssparkutils.fs.ls("Tables/")
for i in List:
    print(i.path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/sample_datasets/city_safety_seattle.csv")
# df now is a Spark DataFrame containing CSV data from "Files/sample_datasets/city_safety_seattle.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("CSV").saveastable ("Population_CSV")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.cp("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/sample_datasets",
"abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/Test",True
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.put("Files/Test/Sales.Txt","Hi This is my python notebook Overwright",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.head("Files/Test/Sales.Txt")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.append("Files/Test/Sales.Txt","\n Hi This is my python notebook")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("csv").saveAsTable("sales_csv")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("csv").saveAsTable("Test")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/Test/city_safety_seattle.csv")
# df now is a Spark DataFrame containing CSV data from "Files/Test/city_safety_seattle.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC Create table Test_External location "Files/Test/Sales"
# MAGIC abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/Test/Sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.mkdirs("Files/Opeartions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.mkdirs("Files/Opeartions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.head("Files/sample_datasets/city_safety_seattle.csv")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.cp("abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/sample_datasets/city_safety_seattle.csv",
"abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/sample_datasets/city_safety_seattle_Test.csv",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.put("Files/Test/Sales.Txt","Hi This is my python notebook Overwright",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.head("Files/Test/Sales.Txt")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.text("Files/Test/Sales.Txt")
# df now is a Spark DataFrame containing text data from "Files/Test/Sales.Txt".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.append("Files/Test/Sales.Txt","Hi this text append data")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("csv").saveAsTable("Operations_csv")
df.write.format("Text").saveAsTable("Operations_Text")
df.write.format("Delta").saveAsTable("Operations_json")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC Create table Sales_External location "Files/Test/Sales"
# MAGIC abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/Test/Sales
# MAGIC abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Tables/seattle

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.notebook.help()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run Job 1

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.notebook.run("Job 1",timeout_seconds=600,arguments={"v_path":"Files/sample_datasets/us_population_county_area.csv","v_name":"Popu"})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv("Files/April 2016.csv",header=True,inferSchema=True)
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.schema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
