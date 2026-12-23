import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# Inicialização do contexto do Glue e Spark
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. Mapeamento dos caminhos S3 das tabelas da camada SOR
caminhos_sor = {
    "202008": "s3://SEU-BUCKET/SOR Data/Output data/pnad_082020/",
    "202009": "s3://SEU-BUCKET/SOR Data/Output data/pnad_092020/",
    "202010": "s3://SEU-BUCKET/SOR Data/Output data/pnad_102020/"
}

# Lista estrita de colunas que pediu para manter
colunas_desejadas = [
    "anomes", "uf", "capital", "a002", "a003", "a004", "a005", 
    "b0011", "b0012", "b0019", "b0014", "b00111", "b002", "b005", 
    "b008", "b009b", "b009d", "b009f", "b0031", "b0033", 
    "b0101", "b0102", "c001", "c007", "c013", "d0013"
]

dfs_mensais = []

# 2. Ler cada tabela, padronizar nomes para minúsculo e filtrar colunas
for mes_ref, caminho in caminhos_sor.items():
    df = spark.read.parquet(caminho)
    
    # Padroniza todas as colunas para minúsculo (evita problemas com B009B, etc.)
    df_lower = df.select([F.col(c).alias(c.lower()) for c in df.columns])
    
    # Cria a coluna 'anomes' correspondente
    df_com_ref = df_lower.withColumn("anomes", F.lit(mes_ref))
    
    # Seleciona apenas as que existem no mês atual para evitar erros individuais
    colunas_existentes = [c for c in colunas_desejadas if c in df_com_ref.columns]
    df_filtrado = df_com_ref.select(*colunas_existentes)
    
    dfs_mensais.append(df_filtrado)

# 3. Unificar todas as 4 tabelas em uma só
df_final = dfs_mensais[0]
for df_proximo in dfs_mensais[1:]:
    df_final = df_final.unionByName(df_proximo, allowMissingColumns=True)

# Garante que se alguma coluna desejada ficou de fora em algum mês, ela entra como nula
for col_desejada in colunas_desejadas:
    if col_desejada not in df_final.columns:
        df_final = df_final.withColumn(col_desejada, F.lit(None))

# Ordena o DataFrame final conforme a sua lista de colunas
df_final = df_final.select(*colunas_desejadas)

# 4. Caminho de Destino na Camada SOT
caminho_saida_sot = "s3://SEU-BUCKET/SOT Data/tb_sot_pnad/"

# Escrever os dados no S3 particionados por anomes
df_final.write \
    .mode("overwrite") \
    .partitionBy("anomes") \
    .parquet(caminho_saida_sot)

# =====================================================================
# CORREÇÃO DO PASSO 5: Criar a tabela diretamente no Athena via Spark SQL
# =====================================================================
NOME_DATABASE = "default"  
NOME_TABELA = "tb_sot_pnad"

print(f"Criando/Atualizando a tabela {NOME_DATABASE}.{NOME_TABELA} no Data Catalog...")

# 1. Criar o Banco de Dados se ele não existir
spark.sql(f"CREATE DATABASE IF NOT EXISTS {NOME_DATABASE}")

# 2. Deletar a tabela antiga se houver algum schema corrompido guardado
spark.sql(f"DROP TABLE IF EXISTS {NOME_DATABASE}.{NOME_TABELA}")

# 3. Criar a estrutura exata da tabela apontando para o S3 (anomes entra como partição no final)
query_create = f"""
CREATE EXTERNAL TABLE IF NOT EXISTS {NOME_DATABASE}.{NOME_TABELA} (
    uf STRING,
    capital STRING,
    a002 STRING,
    a003 STRING,
    a004 STRING,
    a005 STRING,
    b0011 STRING,
    b0012 STRING,
    b0019 STRING,
    b0014 STRING,
    b00111 STRING,
    b002 STRING,
    b005 STRING,
    b008 STRING,
    b009b STRING,
    b009d STRING,
    b009f STRING,
    b0031 STRING,
    b0033 STRING,
    b0101 STRING,
    b0102 STRING,
    c001 STRING,
    c007 STRING,
    c013 STRING,
    d0013 STRING
)
PARTITIONED BY (anomes STRING)
STORED AS PARQUET
LOCATION '{caminho_saida_sot}'
"""

# Executa a criação da tabela externa
spark.sql(query_create)

print("Carregando as partições (MSCK REPAIR)...")
spark.sql(f"MSCK REPAIR TABLE {NOME_DATABASE}.{NOME_TABELA}")

print("Tabela unificada e catalogada com sucesso!")
job.commit()