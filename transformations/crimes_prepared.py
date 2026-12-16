from pyspark import pipelines as dp
from pyspark.sql.functions import (col, 
                                   lpad, 
                                   substring, 
                                   to_date, 
                                   when,)
from pyspark.sql.types import (DateType, 
                               IntegerType, 
                               StringType,)

@dp.materialized_view(
    comment="Data of the number of crimes committed in Colombia prepared for analysis"
)
@dp.expect("date", "date_format(date, 'yyyy-MM-dd') is not null")
@dp.expect("department_id", "department_id is not null")
@dp.expect("department", "department is not null")
@dp.expect("city_id", "city_id is not null")
@dp.expect("city", "city is not null")
@dp.expect("zone", "zone is not null")
@dp.expect("crime_count", "crime_count is not null and crime_count > 0")
def crimes_prepared():
    return (
        spark.read.table("crimes_raw")
        .withColumn("date", to_date(substring("FECHA_HECHO", 0, 10), "yyyy-MM-dd"))
        .withColumn("department", when(col("DEPARTAMENTO") == "BOGOTA D.C.", "BOGOTA").otherwise(col("DEPARTAMENTO")))
        .withColumn("department_id", lpad(col("COD_DEPTO"), 2, "0"))
        .withColumn("city_id", lpad(col("COD_MUNI"), 5, "0"))
        .withColumnRenamed("MUNICIPIO", "city")
        .withColumnRenamed("ZONA", "zone")
        .withColumnRenamed("CANTIDAD", "crime_count")
        .select(
            "date",
            "department_id",
            "department",
            "city_id",
            "city",
            "zone",
            "crime_count",
        )
    )