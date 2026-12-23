import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node pnad_082020.csv
pnad_082020csv_node1779409200215 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://SEU-BUCKET/SOR Data/Input data/pnad_082020/"], "recurse": True}, transformation_ctx="pnad_082020csv_node1779409200215")

# Script generated for node pnad_102020.csv
pnad_102020csv_node1779146544584 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://SEU-BUCKET/SOR Data/Input data/pnad_102020/"], "recurse": True}, transformation_ctx="pnad_102020csv_node1779146544584")

# Script generated for node pnad_092020.csv
pnad_092020csv_node1778540060684 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://SEU-BUCKET/SOR Data/Input data/pnad_092020/"], "recurse": True}, transformation_ctx="pnad_092020csv_node1778540060684")

# Script generated for node SQL 20208
SqlQuery1477 = '''
select *, '202008' AS anomes 
from myDataSource
'''
SQL20208_node1779409255657 = sparkSqlQuery(glueContext, query = SqlQuery1477, mapping = {"myDataSource":pnad_082020csv_node1779409200215}, transformation_ctx = "SQL20208_node1779409255657")

# Script generated for node SQL 20210
SqlQuery1478 = '''
select *, '202010' AS anomes 
from myDataSource
'''
SQL20210_node1779233798548 = sparkSqlQuery(glueContext, query = SqlQuery1478, mapping = {"myDataSource":pnad_102020csv_node1779146544584}, transformation_ctx = "SQL20210_node1779233798548")

# Script generated for node SQL 202009
SqlQuery1476 = '''
select *, '202009' AS anomes 
from myDataSource
'''
SQL202009_node1779233779435 = sparkSqlQuery(glueContext, query = SqlQuery1476, mapping = {"myDataSource":pnad_092020csv_node1778540060684}, transformation_ctx = "SQL202009_node1779233779435")

# Script generated for node tb_sor_pnad_082020
EvaluateDataQuality().process_rows(frame=SQL20208_node1779409255657, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779404100299", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
tb_sor_pnad_082020_node1779409286085 = glueContext.getSink(path="s3://SEU-BUCKET/SOR Data/Output data/pnad_082020/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="tb_sor_pnad_082020_node1779409286085")
tb_sor_pnad_082020_node1779409286085.setCatalogInfo(catalogDatabase="default",catalogTableName="tb_sor_pnad_082020")
tb_sor_pnad_082020_node1779409286085.setFormat("glueparquet", compression="snappy")
tb_sor_pnad_082020_node1779409286085.writeFrame(SQL20208_node1779409255657)
# Script generated for node tb_sor_pnad_102020
EvaluateDataQuality().process_rows(frame=SQL20210_node1779233798548, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779145692913", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
tb_sor_pnad_102020_node1779146561954 = glueContext.getSink(path="s3://SEU-BUCKET/SOR Data/Output data/pnad_102020/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="tb_sor_pnad_102020_node1779146561954")
tb_sor_pnad_102020_node1779146561954.setCatalogInfo(catalogDatabase="default",catalogTableName="tb_sor_pnad_102020")
tb_sor_pnad_102020_node1779146561954.setFormat("glueparquet", compression="snappy")
tb_sor_pnad_102020_node1779146561954.writeFrame(SQL20210_node1779233798548)
# Script generated for node tb_sor_pnad_092020
EvaluateDataQuality().process_rows(frame=SQL202009_node1779233779435, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1778539900161", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
tb_sor_pnad_092020_node1778540106084 = glueContext.getSink(path="s3://SEU-BUCKET/SOR Data/Output data/pnad_092020/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="tb_sor_pnad_092020_node1778540106084")
tb_sor_pnad_092020_node1778540106084.setCatalogInfo(catalogDatabase="default",catalogTableName="tb_sor_pnad_092020")
tb_sor_pnad_092020_node1778540106084.setFormat("glueparquet", compression="snappy")
tb_sor_pnad_092020_node1778540106084.writeFrame(SQL202009_node1779233779435)
job.commit()