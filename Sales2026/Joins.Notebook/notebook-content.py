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


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Joins --- we used to join two table horizontally. To join the two table we need common column 
# 
# * Inner join -- Matching records from both table
# * left join - All the records from left table and only matching records fron right table
# * Right join - All the records from Right table and only matching records fron left table
# * Full outer join -- Matching data and nonmatching data from both table
# * left anti - only non matching records from left table
# * right anti --  only non matching records from right table
# * left semi -- only matching records from left table
# * right semi -- only matching records from right table

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_emp = spark.sql("SELECT * FROM Bronze_Layer.emp_salary LIMIT 1000")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_emp)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv").option("header","true").load("Files/Dep_csv.csv")
# df now is a Spark DataFrame containing CSV data from "Files/Dep_csv.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.mode("overwrite").saveAsTable("Dep")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


df_emp = spark.sql("SELECT * FROM Bronze_Layer.emp_salary LIMIT 1000")
df_Dep = spark.sql("SELECT * FROM Bronze_Layer.dep LIMIT 1000")

#display(df_emp)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

#join_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"inner")
#leftjoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"left")
#fulljoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"full")
#leftantijoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"left_anti")
rightantijoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"anti")
#leftsemijoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"left_semi")
#rightsemijoin_df=df_emp.join(df_Dep,df_emp["Deptno"]==df_Dep["depno"],"right_semi")


display(rightantijoin_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from emp_salary right join dep on emp_salary.DEPTNO=dep.depno

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Select Expression


df=df_emp.selectExpr("Empno","ename as Employee_Name","sal","deptno","current_date as createdate","sal+NVL(comm,0) as Totalsalary","to_date("HIREDATE",'yyyy-mm-dd')")

display(df)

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

df.write.format("json").mode("overwrite").save("Files/Output/emp_json/")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/Output/emp_json/part-00000-ddad28a0-b2b6-4487-b197-3efb7a7874d5-c000.json")
# df now is a Spark DataFrame containing JSON data from "Files/Output/emp_json/part-00000-ddad28a0-b2b6-4487-b197-3efb7a7874d5-c000.json".
display(df)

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

df = spark.read.format("csv").option("header","true").load("Files/April 2016.csv")
# df now is a Spark DataFrame containing CSV data from "Files/April 2016.csv".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



%fs head "Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.json("Files/Output/emp_json")

display(df)

df.write.mode("overwrite").saveAsTable("Employee_json")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.put("Files/Json_File/json_File.json","""{
  "company": {
    "name": "TechNova Solutions",
    "founded_year": 2015,
    "is_active": true,
    "head_office": {
      "address": "123 Innovation Street",
      "city": "Chennai",
      "state": "Tamil Nadu",
      "country": "India",
      "pincode": 600001
    },
    "departments": [
      {
        "dept_id": 101,
        "dept_name": "Engineering",
        "manager": "Arun Kumar",
        "employees": [
          {
            "emp_id": "E001",
            "name": "Ravi Shankar",
            "role": "Data Engineer",
            "skills": ["Python", "SQL", "Spark"],
            "salary": 85000,
            "remote": false
          },
          {
            "emp_id": "E002",
            "name": "Priya Nair",
            "role": "Backend Developer",
            "skills": ["Java", "Spring Boot", "MongoDB"],
            "salary": 78000,
            "remote": true
          }
        ]
      },
      {
        "dept_id": 102,
        "dept_name": "Sales",
        "manager": "Meena Krishnan",
        "employees": [
          {
            "emp_id": "E010",
            "name": "Karthik Raj",
            "role": "Sales Executive",
            "region": "South India",
            "targets": {
              "2024": 1200000,
              "2025": 1500000
            }
          }
        ]
      }
    ],
    "products": [
      {
        "product_id": "P100",
        "product_name": "Insight BI",
        "price": 49.99,
        "currency": "USD",
        "features": ["Dashboards", "ETL", "AI Insights"]
      },
      {
        "product_id": "P200",
        "product_name": "DataLake Pro",
        "price": 99.99,
        "currency": "USD",
        "features": ["Scalable Storage", "Real-time Processing"],
        "beta": null
      }
    ],
    "clients": [
      "ABC Corp",
      "Global FinTech",
      "Smart Retail"
    ]
  }
}""",True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/Json_File/json_File.json")
# df now is a Spark DataFrame containing JSON data from "Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# for array datatype we can use explode/explode_outer
# struct datatype use main column name.child column.grandchild column(col1,col2,col3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.select("Company","company.client")


display(df)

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

df = spark.read.option("multiline", "true").json("Files/Json/json.json")
# df now is a Spark DataFrame containing JSON data from "Files/Json/json.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.help()

#df.select("name")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *

df_j=(df.select("company",col("company.name"),
explode("company.clients").alias("Client"),
explode_outer("company.Departments").alias("dep"),
explode_outer("company.Departments.dept_id").alias("depid"),
explode("company.Departments.employees").alias("employeename"),
col("company.founded_year")

))

display(df_j)




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df1=(df_j.select(col("company.name").alias("Companyname"),
col("company.is_active").alias("Active"),
col("company.founded_year").alias("Foundyear"),
col("company.head_office").alias("Headoffice"),
col("dep.dept_id").alias("depid"),
col("dep.dept_name").alias("depname"),

explode_outer("employeename.name").alias("Empname")

)
)

display(df1)


df2=df1.select("*",col("Headoffice.city"),col("Headoffice.state"))
display(df2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Merge and Clone 


# Incremental load 

# Clone used for Backup



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select * from dep

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Bronze_Layer.dep LIMIT 1000")
#display(df)


df.write.mode("overwrite").saveAsTable("dep_clone")


df.createOrReplaceTempView("Dep_v")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from dep_clone
# MAGIC 
# MAGIC --update dep_clone set location='Salem' where Depno=10
# MAGIC 
# MAGIC --insert into dep_clone VALUES(70,'Mobile','chennai')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC MERGE INTO  dep 
# MAGIC USING dep_clone 
# MAGIC on dep.depno = dep_clone.depno
# MAGIC WHEN MATCHED THEN 
# MAGIC UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

output=spark.sql("""
MERGE INTO  dep 
USING dep_clone 
on dep.depno = dep_clone.depno
WHEN MATCHED THEN 
UPDATE SET *
WHEN NOT MATCHED THEN
INSERT * """)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select * from dep

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

MERGE INTO dep t
USING dep_clone s
ON t.depno = s.depno

WHEN MATCHED THEN
UPDATE SET
  t.depname = s.depname,
  t.location = s.location,
  t.manager  = s.manager

WHEN NOT MATCHED THEN
INSERT (depno, depname, location, manager)
VALUES (s.depno, s.depname, s.location, s.manager);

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

df.write.format("delta").mode("overwrite").save("Files/File/emp_delta/")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("json").mode("overwrite").save("Files/File/emp_delta/")
df.write.format("orc").mode("overwrite").save("Files/File/emp_orc/")
df.write.format("parquet").mode("overwrite").save("Files/File/emp_parquet/")
df.write.format("csv").mode("overwrite").save("Files/File/emp_csv/")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC select * from emp_sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("emp_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Bronze_Layer.emp_test LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#pyspark with json and Datatype

#How to read and write json file format?

#what is complex json?

#what is multirow options?

#what are complex datatype?

# single line --- start and end in single line 

# Multi line -- start in single line and end in differnt line

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs head "Files/Json_File/json.json"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs head "Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df=spark.read.json("Files/Output/emp_json/part-00000-e68e88af-6edc-45ce-9816-87dc66e03d2a-c000.json")

display(df)

df.write.mode("overwrite").saveAsTable("new_table")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



#Merge & Clone
# Mearge is used to incremental refresh

# Clone used to create Backup tables






# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql 
# MAGIC 
# MAGIC select * from dep

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql 
# MAGIC 
# MAGIC select * from dep_clone
# MAGIC   --update dep_clone set Depname='WashingMechine' where depno=70
# MAGIC 
# MAGIC --insert into dep_clone values(90,'Laptop','Bengaluru')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC MERGE INTO Dep ----Target table
# MAGIC USING dep_clone ---source table
# MAGIC on dep.depno=dep_clone.depno
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET *
# MAGIC 
# MAGIC WHEN NOT MATCHED THEN
# MAGIC 
# MAGIC INSERT *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Clone is  backup table 

# Two type

1)Deep clone 
2) Shallow clone

Deep clone --- copy data from the source

shallow clone --- do not copy the data --- snapshot



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC create or replace table dep_Shallow SHALLOW CLONE dep

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from dep_shallow
# MAGIC 
# MAGIC 
# MAGIC #if we do any delete on main table those snapshot will be available for after 30 days

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs ls Tables/dep_shallow

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC create table dep_deep as select * from dep

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%fs ls Tables/dep_deep

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
