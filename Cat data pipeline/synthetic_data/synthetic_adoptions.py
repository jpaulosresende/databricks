


from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.table(
    name="synthetic_adoptions",
    comment="Synthetic fact table with 1 million rows"
)
def synthetic_adoptions():
    source = spark.read.table("transformations_adoptions")

    # ---- dimensões indexadas ----
    def indexed(df, col):
        return (
            df.select(col)
            .distinct()
            .withColumn(
                "idx",
                F.row_number().over(Window.orderBy(F.monotonically_increasing_id())) - 1
            )
        )

    adotantes = indexed(source, "adotante_id")
    cores = indexed(source, "cor")
    datas = indexed(source, "data_da_adocao")
    nomes = indexed(source, "nome")

    # tamanhos
    n_adotantes = adotantes.count()
    n_cores = cores.count()
    n_datas = datas.count()
    n_nomes = nomes.count()

    # ---- base sintética ----
    base = (
        spark.range(1_000_000)
        .withColumn(
            "cat_id",
            F.concat(F.lit("cat_"), F.lpad(F.col("id") + 1, 7, "0"))
        )
    )

    # ---- sorteio via módulo ----
    synthetic = (
        base
        .withColumn("idx_adotante", (F.rand() * n_adotantes).cast("int"))
        .withColumn("idx_cor", (F.rand() * n_cores).cast("int"))
        .withColumn("idx_data", (F.rand() * n_datas).cast("int"))
        .withColumn("idx_nome", (F.rand() * n_nomes).cast("int"))

        .join(adotantes, F.col("idx_adotante") == adotantes["idx"], "left")
        .join(cores, F.col("idx_cor") == cores["idx"], "left")
        .join(datas, F.col("idx_data") == datas["idx"], "left")
        .join(nomes, F.col("idx_nome") == nomes["idx"], "left")

        .select(
            "cat_id",
            "adotante_id",
            "cor",
            "data_da_adocao",
            "nome"
        )
    )

    return synthetic


