from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="dim_adopters",
    comment="Synthetic adopter dimension table based on synthetic_adoptions"
)
def dim_adopters():
    df = spark.read.table("workspace.default.synthetic_adoptions")
    # Get unique adotante_id
    adotante_df = df.select("adotante_id").distinct()
    
    # Generate synthetic names
    first_names = [
        'Ana', 'Bruno', 'Carlos', 'Daniela', 'Eduardo', 'Fernanda', 'Gabriel', 'Helena', 'Igor', 'Juliana',
        'Lucas', 'Marina', 'Nina', 'Otavio', 'Paula', 'Rafael', 'Sofia', 'Thiago', 'Vitor', 'Yasmin'
    ]
    last_names = [
        'Almeida', 'Barbosa', 'Cardoso', 'Dias', 'Esteves', 'Ferreira', 'Gomes', 'Henrique', 'Lima', 'Mendes',
        'Nascimento', 'Oliveira', 'Pereira', 'Queiroz', 'Ribeiro', 'Silva', 'Teixeira', 'Vieira', 'Xavier', 'Zanetti'
    ]
    streets = [
        'Rua das Flores', 'Avenida Brasil', 'Travessa da Paz', 'Rua do Sol', 'Alameda Santos', 'Rua das Palmeiras',
        'Rua Sao Joao', 'Rua XV de Novembro', 'Rua Augusta', 'Rua Bela Vista'
    ]
    cities = [
        'Sao Paulo', 'Rio de Janeiro', 'Belo Horizonte', 'Curitiba', 'Porto Alegre', 'Recife', 'Salvador',
        'Fortaleza', 'Brasilia', 'Manaus'
    ]
    states = ['SP', 'RJ', 'MG', 'PR', 'RS', 'PE', 'BA', 'CE', 'DF', 'AM']
    ddds = ['11','21','31','41','51','81','71','85','61','92']

    # Generate random name
    adotante_df = adotante_df.withColumn(
        "name",
        F.concat_ws(
            " ",
            F.array(
                F.element_at(F.array(*[F.lit(n) for n in first_names]), (F.rand()*len(first_names)).cast("int")+1),
                F.element_at(F.array(*[F.lit(n) for n in last_names]), (F.rand()*len(last_names)).cast("int")+1)
            )
        )
    )
    # Generate random address
    adotante_df = adotante_df.withColumn(
        "endereco",
        F.concat_ws(
            ", ",
            F.element_at(F.array(*[F.lit(s) for s in streets]), (F.rand()*len(streets)).cast("int")+1),
            (F.rand()*9999+1).cast("int"),
            F.element_at(F.array(*[F.lit(c) for c in cities]), (F.rand()*len(cities)).cast("int")+1),
            F.element_at(F.array(*[F.lit(s) for s in states]), (F.rand()*len(states)).cast("int")+1)
        )
    )
    # Generate random phone
    adotante_df = adotante_df.withColumn(
        "telefone",
        F.concat(
            F.lit("("),
            F.element_at(F.array(*[F.lit(d) for d in ddds]), (F.rand()*len(ddds)).cast("int")+1),
            F.lit(") 9"),
            (F.rand()*99999+90000).cast("int").cast("string"),
            F.lit("-"),
            (F.rand()*8999+1000).cast("int").cast("string")
        )
    )
    return adotante_df