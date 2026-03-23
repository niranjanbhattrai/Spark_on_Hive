from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from pyspark.sql.functions import col, lit, array_contains, avg, max, count




if __name__ == "__main__":
    spark:SparkSession = SparkSession.builder.master('local[1]').appName("bootcamp.com").enableHiveSupport().getOrCreate()
    sc = spark.sparkContext

    # Problem 1
    dept_schema = StructType([
        StructField("dept_name", StringType(), True),
        StructField("dept_id", IntegerType(), True),
        StructField("salary", LongType(), True)
    ])
    department = spark.read.options(header= "false", delimiter = ',').schema(dept_schema).csv("/data/sparkonhive/Department.txt")
    department_double = department.withColumn("doubleSalary", col("salary") *2)
    department_double.write.format("parquet").mode("overwrite").parquet('/data/sparkonhive/department.parquet')
    
    
    # Problem 2
    student = spark.read.json("/data/sparkonhive/student.json")
    student.filter((array_contains(col("languages"), "Java")) & (~col("state").isin("OH"))).select(col("name.firstname").alias("firstname"), "gender").show()
    

    # Problem 3
    employee = spark.read.json("/data/sparkonhive/employee.json")
    distinct_employee = employee.dropDuplicates()
    distinct_employee.write.format("orc").mode("overwrite").partitionBy("department").save("/data/sparkonhive/employee_orc")
    distinct_employee.groupby("department").agg(avg("salary").alias("average_salary")).orderBy(col("average_salary").desc()).show()
    
    
    # Problem 4
    employee = spark.read.json("/data/sparkonhive/employees.json")
    departments = spark.read.json("/data/sparkonhive/department.json")
    dept_name = employee.join(departments, employee.emp_dept_id == departments.dept_id, "inner").groupby("dept_name").agg(
        max("salary").alias("maxSalary"),
        count("dept_name").alias("employeesCount")
    )
    dept_name.write.format("parquet").mode("overwrite").partitionBy("dept_name").saveAsTable("assignment.part_department")

    # Problem 5
    simpleZip= spark.read.options(delimiter = ',', header = "true").csv("/data/sparkonhive/simple_zipcodes.csv")
    simpleZip_half = simpleZip.sample(fraction=0.5)
    simpleZip_half.write.format("parquet").partitionBy("State", "City").option("maxRecordsPerFile", 3). \
        mode("overwrite").saveAsTable("assignment.simple_zip")
    simpleZipDF = spark.table("assignment.simple_zip")
    simpleZipDF.createOrReplaceTempView("simplezip")
    spark.sql("select * from simplezip where not State = 'AL' and not City = 'SPRINGVILLE'").show()

    spark.stop()