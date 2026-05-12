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

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/April 2016.csv")
# df now is a Spark DataFrame containing CSV data from "Files/April 2016.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.mode("overwrite").saveAsTable("Emp_delta")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("delta").mode("overwrite").save("Files/Output/emp_delta/")
df.write.format("json").mode("overwrite").save("Files/Output/emp_json/")
df.write.format("txt").mode("overwrite").save("Files/Output/emp_txt/")
df.write.format("parquet").mode("overwrite").save("Files/Output/emp_parquet/")
df.write.format("orc").mode("overwrite").save("Files/Output/emp_orc/")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.parquet("Files/Output/emp_delta/part-00000-ea764025-ec64-408f-bb7a-cd513e8df5e7-c000.snappy.parquet")
# df now is a Spark DataFrame containing parquet data from "Files/Output/emp_delta/part-00000-ea764025-ec64-408f-bb7a-cd513e8df5e7-c000.snappy.parquet".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

df.write.format("delta").mode("overwrite").saveAsTable("Emp_part")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("delta").partition("Deptno").mode("overwrite").saveAsTable("Emp_part")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #pyspark with json and datatype
# 
# 1) How to read and write json file format
# 
# 2)what is complex json_tuple
# 3)what are the complex data type 

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/Json/json.json")
# df now is a Spark DataFrame containing JSON data from "Files/Json/json.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json")
# df now is a Spark DataFrame containing JSON data from "Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************




%fs head("lakehouse/default/Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fs.head("lakehouse/default/Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
