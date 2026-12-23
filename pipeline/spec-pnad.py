import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, StructType, StructField, StringType

# Inicialização do Glue/Spark Context
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. Caminhos dos dados no S3
caminho_pnad = "s3://SEU-BUCKET/SOT Data/tb_sot_pnad/"
caminho_dicionario = "s3://SEU-BUCKET/SOT Data/tb_sot_dicionario/dicionario pnad_26May2026_1779839660127/"

# Schema exato com base no arquivo do DataBrew
schema_dicionario = StructType([
    StructField("codigo_variavel", StringType(), True),
    StructField("quesito", StringType(), True),
    StructField("quesito_descricao", StringType(), True),
    StructField("categorias", StringType(), True),
    StructField("categorias_descricao", StringType(), True)
])

# Carregar os DataFrames
df_pnad_raw = spark.read.parquet(caminho_pnad)
df_dic_raw = spark.read.schema(schema_dicionario).parquet(caminho_dicionario)

# 2. Padronização Avançada do Dicionário
df_dic = df_dic_raw.select(
    F.upper(F.trim(F.col("codigo_variavel"))).alias("cod_var"),
    F.regexp_replace(
        F.regexp_replace(F.trim(F.col("categorias")), r"\.0$", ""), 
        r"^0+", ""
    ).alias("cod_cat"),
    F.trim(F.col("categorias_descricao")).alias("cat_desc")
).filter(F.col("cod_cat").isNotNull() & (F.col("cod_cat") != "")).distinct()

# 3. Forçar a tipagem correta na Fato (tb_sot_pnad)
df_pnad = df_pnad_raw.select(
    F.col("anomes").cast(IntegerType()).alias("anomes"),
    F.col("uf").cast(IntegerType()).alias("uf_id"),
    F.col("capital").cast(IntegerType()).alias("tipo_area_id"),
    F.col("a002").cast(IntegerType()).alias("idade"),
    F.col("a003").cast(IntegerType()).alias("sexo_id"),
    F.col("a004").cast(IntegerType()).alias("raca_id"),
    F.col("a005").cast(IntegerType()).alias("escolaridade_id"),
    F.col("b0011").cast(IntegerType()).alias("febre"),
    F.col("b0012").cast(IntegerType()).alias("tosse"),
    F.col("b0014").cast(IntegerType()).alias("fadiga"),
    F.col("b0019").cast(IntegerType()).alias("dificuldade_respirar"),
    F.col("b00111").cast(IntegerType()).alias("perda_olfato_paladar"),
    F.col("b002").cast(IntegerType()).alias("procurou_hospital"),
    F.col("b005").cast(IntegerType()).alias("internado"),
    F.col("b008").cast(IntegerType()).alias("teste_covid"),
    F.col("b009b").cast(IntegerType()).alias("resultado_exame_cotonete"),
    F.col("b009d").cast(IntegerType()).alias("resultado_exame_dedo"),
    F.col("b009f").cast(IntegerType()).alias("resultado_exame_veia"),
    F.col("b0031").cast(IntegerType()).alias("ficou_em_casa"),
    F.col("b0033").cast(IntegerType()).alias("tomou_remedio_por_conta"),
    F.col("b0101").cast(IntegerType()).alias("diabetes"),
    F.col("b0102").cast(IntegerType()).alias("hipertensao"),
    F.col("c001").cast(IntegerType()).alias("trabalhou"),
    F.col("c007").cast(IntegerType()).alias("tipo_profession_id"),
    F.col("c013").cast(IntegerType()).alias("trabalho_remoto"),
    F.col("d0013").cast(DoubleType()).alias("rendimento")
)

# 4. Mapear as colunas para tradução
mapeamento_colunas = {
    "uf_id": "UF",
    "tipo_area_id": "CAPITAL",
    "sexo_id": "A003",
    "raca_id": "A004",
    "escolaridade_id": "A005",
    "febre": "B0011",
    "tosse": "B0012",
    "fadiga": "B0014",
    "dificuldade_respirar": "B0019",
    "perda_olfato_paladar": "B00111",
    "procurou_hospital": "B002",
    "internado": "B005",
    "teste_covid": "B008",
    "resultado_exame_cotonete": "B009B",
    "resultado_exame_dedo": "B009D",
    "resultado_exame_veia": "B009F",
    "ficou_em_casa": "B0031",
    "tomou_remedio_por_conta": "B0033",
    "diabetes": "B0101",
    "hipertensao": "B0102",
    "trabalhou": "C001",
    "tipo_profession_id": "C007",
    "trabalho_remoto": "C013"
}

# Aplicar os Joins
df_transformado = df_pnad
for col_id, cod_variavel_ibge in mapeamento_colunas.items():
    df_dic_temporario = df_dic.filter(F.col("cod_var") == cod_variavel_ibge.upper())
    
    nome_col_descricao = col_id.replace("_id", "") + "_descricao" if "_id" in col_id else col_id + "_descricao"
    if col_id == "tipo_area_id": nome_col_descricao = "tipo_area_descricao"
    
    chave_fato_limpa = F.regexp_replace(
        F.regexp_replace(F.trim(df_transformado[col_id].cast("string")), r"\.0$", ""),
        r"^0+", ""
    )
    
    df_transformado = df_transformado.join(
        df_dic_temporario,
        chave_fato_limpa == df_dic_temporario["cod_cat"],
        how="left"
    ).withColumnRenamed("cat_desc", nome_col_descricao).drop("cod_var", "cod_cat")

# =====================================================================
# 5. NOVO: Derivar colunas de Data a partir de 'anomes' e Faixa Etária
# =====================================================================
# Convertemos temporariamente anomes para string para extrair os pedaços
df_datas = df_transformado.withColumn("anomes_str", F.col("anomes").cast("string"))

df_datas = df_datas.withColumn("ano", F.substring(F.col("anomes_str"), 1, 4).cast(IntegerType())) \
                   .withColumn("mes_numero", F.substring(F.col("anomes_str"), 5, 2).cast(IntegerType()))

df_datas = df_datas.withColumn("ano_mes", F.concat_ws("_", F.col("ano"), F.substring(F.col("anomes_str"), 5, 2)))

# Mapeamento do nome do mês por extenso em português brasileiro
df_datas = df_datas.withColumn(
    "mes_nome",
    F.when(F.col("mes_numero") == 1, "Janeiro")
     .when(F.col("mes_numero") == 2, "Fevereiro")
     .when(F.col("mes_numero") == 3, "Março")
     .when(F.col("mes_numero") == 4, "Abril")
     .when(F.col("mes_numero") == 5, "Maio")
     .when(F.col("mes_numero") == 6, "Junho")
     .when(F.col("mes_numero") == 7, "Julho")
     .when(F.col("mes_numero") == 8, "Agosto")
     .when(F.col("mes_numero") == 9, "Setembro")
     .when(F.col("mes_numero") == 10, "Outubro")
     .when(F.col("mes_numero") == 11, "Novembro")
     .when(F.col("mes_numero") == 12, "Dezembro")
     .otherwise("Desconhecido")
)

# Adicionar a Regra de Negócio de Faixa Etária
df_final = df_datas.withColumn(
    "faixa_etaria_descricao",
    F.when((F.col("idade") >= 0) & (F.col("idade") <= 14), "0 a 14 anos")
     .when((F.col("idade") >= 15) & (F.col("idade") <= 29), "15 a 29 anos")
     .when((F.col("idade") >= 30) & (F.col("idade") <= 59), "30 a 59 anos")
     .when(F.col("idade") >= 60, "60 anos ou mais")
     .otherwise("Não Informado")
).withColumn(
    "faixa_etaria_id",
    F.when(F.col("faixa_etaria_descricao") == "0 a 14 anos", 1)
     .when(F.col("faixa_etaria_descricao") == "15 a 29 anos", 2)
     .when(F.col("faixa_etaria_descricao") == "30 a 59 anos", 3)
     .when(F.col("faixa_etaria_descricao") == "60 anos ou mais", 4)
     .otherwise(9)
).drop("anomes_str") # Remove a coluna temporária de apoio

# 6. AJUSTADO: Organizar a Ordem das colunas inserindo as novas variáveis no início
df_spec_export = df_final.select(
    "anomes", "ano_mes", "ano", "mes_numero", "mes_nome", # As 5 colunas de período juntas
    "uf_id", "uf_descricao", "sexo_id", "sexo_descricao", 
    "raca_id", "raca_descricao", "escolaridade_id", "escolaridade_descricao", 
    "idade", "faixa_etaria_id", "faixa_etaria_descricao", "tipo_area_id", "tipo_area_descricao",
    "febre", "febre_descricao", "tosse", "tosse_descricao", "fadiga", "fadiga_descricao", 
    "dificuldade_respirar", "dificuldade_respirar_descricao", "perda_olfato_paladar", "perda_olfato_paladar_descricao",
    "procurou_hospital", "procurou_hospital_descricao", "internado", "internado_descricao", 
    "teste_covid", "teste_covid_descricao", "resultado_exame_cotonete", "resultado_exame_cotonete_descricao",
    "resultado_exame_dedo", "resultado_exame_dedo_descricao", "resultado_exame_veia", "resultado_exame_veia_descricao",
    "ficou_em_casa", "ficou_em_casa_descricao", "tomou_remedio_por_conta", "tomou_remedio_por_conta_descricao",
    "diabetes", "diabetes_descricao", "hipertensao", "hipertensao_descricao", 
    "trabalhou", "trabalhou_descricao", "tipo_profession_id", "tipo_profession_descricao", 
    "trabalho_remoto", "trabalho_remoto_descricao", "rendimento"
)

# 7. Gravar o resultado no S3
caminho_saida_spec = "s3://SEU-BUCKET/SPEC Data/tb_spec_pnad_covid/"

df_spec_export.write \
    .mode("overwrite") \
    .partitionBy("anomes") \
    .parquet(caminho_saida_spec)

# 8. Catalogar no Athena
NOME_DATABASE = "default"
NOME_TABELA = "tb_spec_pnad_covid"

print(f"Atualizando a tabela {NOME_DATABASE}.{NOME_TABELA} no Athena...")
spark.sql(f"DROP TABLE IF EXISTS {NOME_DATABASE}.{NOME_TABELA}")

colunas_ddl = ",\n    ".join([f"{f.name} {f.dataType.simpleString()}" for f in df_spec_export.schema if f.name != "anomes"])

query_create = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS {NOME_DATABASE}.{NOME_TABELA} (
    {colunas_ddl}
)
PARTITIONED BY (anomes INT)
STORED AS PARQUET
LOCATION '{caminho_saida_spec}'
"""
spark.sql(query_create)
spark.sql(f"MSCK REPAIR TABLE {NOME_DATABASE}.{NOME_TABELA}")

print("Tabela Spec atualizada com sucesso incluindo as novas colunas temporais!")
job.commit()