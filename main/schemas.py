from pyspark.sql.types import StructType, StructField, StringType, IntegerType

product_schema = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=False)
])

categories_schema = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=False)
])

product_category_schema = StructType([
    StructField("product_id", IntegerType(), nullable=False),
    StructField("category_id", IntegerType(), nullable=False)
])