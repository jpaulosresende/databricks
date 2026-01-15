from pyspark import pipelines as dp
from pyspark.sql import functions as F

SEED = 42 

@dp.table(
    name="dim_cat",
    comment="Synthetic cat dimension table based on synthetic_adoptions"
)
def dim_cat():
    df = spark.read.table("synthetic_adoptions")
    cats_df = df.select("cat_id", "cor", "nome").distinct()
    
    # Generate synthetic columns using Spark expressions with seeded random
    cats_df = cats_df.withColumn(
        "age",
        F.when(F.rand(SEED) < 0.53, 1)
         .when(F.rand(SEED) < 0.53 + 0.17, 2)
         .otherwise(
            F.floor(F.rand(SEED) * 8 + 3)
         )
    ).withColumn(
        "castrado",
        F.when(F.rand(SEED) < 0.34, 1).otherwise(0)
    ).withColumn(
        "fiv_felv_testado",
        F.when(F.rand(SEED) < 0.88, 1).otherwise(0)
    )
    return cats_df