from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table
def transformations_adoptions():
    df = spark.read.table("contatos_pos_adocao_raw")
    selected_columns = [
        'adotante_id',
        'adotantes__tutores',
        'cat_id',
        'cor',
        'data_da_adocao',
        'nome'
    ]
    df = df.select(*selected_columns)
    df = df.withColumn(
        'cor',
        F.when(F.col('cor') == '', 'Rajado').otherwise(F.col('cor'))
    ).withColumn(
        'nome',
        F.when(F.col('nome') == '', 'Desconhecido').otherwise(F.col('nome'))
    )
    return df