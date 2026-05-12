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

# PARAMETERS CELL ********************

v_path="abfss://Dev_Fabric@onelake.dfs.fabric.microsoft.com/Bronze_Layer.Lakehouse/Files/sample_datasets/city_safety_seattle.csv"
v_name="City_Safty"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.csv(v_path,header=True,inferSchema=True)
display(df)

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

df = spark.sql("select * from dimension_employee")
# df now is a Spark DataFrame containing parquet data from "Files/sample_datasets/nyc_taxi_green_2020_11.parquet".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("delta").mode("overwrite").saveAsTable(v_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.columns()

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

mssparkutils.notebook.run("Job 1",timeout_seconds=600,arguments={"v_path":"Files/sample_datasets/us_population_county_area.csv","v_name":"Publichoiday_new2026"})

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

mssparkutils.notebook.exit()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.notebook.runMultiple(["job 1","Bronze_Layer"])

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

# MAGIC %%sql
# MAGIC select * from green_tripdata_2017
# MAGIC 


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_Csv=spark.read.csv("Files/sample_datasets/us_population_county_area.csv",header=True)
display(df_Csv)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_Csv.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
