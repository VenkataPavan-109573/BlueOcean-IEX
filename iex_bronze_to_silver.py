import sys
import json
import re
import logging
import boto3
import yaml
from datetime import datetime, timezone
from urllib.parse import urlparse
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from concurrent.futures import(ThreadPoolExecutor, as_completed)
from uuid import uuid4


#Read Job parameters
args = getResolvedOptions(sys.argv,[
    "JOB_NAME",
    "environment",
    "config_path",
    "source_system",
    "max_parallel_feeds",
    "pipeline",
    "run_mode"])
environment = args["environment"]
source_system=args["source_system"]
max_parallel_feeds = int(args["max_parallel_feeds"])
if max_parallel_feeds < 1 :
    raise ValueError ("max_parallel_feeds must be positive")

#Initialize glue and Spark 

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)
logger = glue_context.get_logger()
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.legacy.timeParserPolicy","CORRECTED")
s3_client = boto3.client("s3")
lambda_client = boto3.client("lambda",region_name="ca-central-1")
started_utc = datetime.now(timezone.utc)

#Capture GLUE RUN ID 

glue_run_id = None
for i, arg in enumerate(sys.argv):
    if arg == "--JOB_RUN_ID":
        if i+1 < len(sys.argv):
            glue_run_id = sys.argv[i+1]
            break
    elif arg.startswith("--JOB_RUN_ID="):
        glue_run_id = arg.split("=",1)[1]
        break
if ( not glue_run_id or not 
glue_run_id.startswith("jr_")):
    raise RuntimeError("Valid Glue JOB_RUN_ID not found")
logger.info(f"Glue Run ID:{glue_run_id}")

# Configuration Loader

def resolve_environment(value):
    if isinstance(value,str):
        return (value.replace("{env}",environment).replace("{audit_lambda_name}",f"bo-dl-{environment}-runlog-writer")
        )
    if isinstance(value,dict):
        return { 
            key:resolve_environment(item)
            for key,item in value.items()
                }
    if isinstance(value,list):
        return [resolve_environment(item)
            for item in value]
    return value
    
def read_s3_file(uri):
    parsed = urlparse(uri)
    if ( parsed.scheme !="s3"
         or not parsed.netloc
         or not parsed.path.lstrip("/")
        ):
         raise ValueError(f"Invaild S3 URI:{uri}")
    response = s3_client.get_object(Bucket=parsed.netloc,Key=parsed.path.lstrip("/"))
    
    with response["Body"] as body:
        return body.read().decode("utf-8")

def load_yaml(uri):
    Configuration = yaml.safe_load(read_s3_file(uri))
    return resolve_environment(Configuration)
    
def load_json(uri):
    Configuration = json.loads(read_s3_file(uri))
    return resolve_environment(Configuration)
    
# Lambda Integration

def send_audit_record(audit_row,function_name):
    payload = {"row":audit_row}
    response = lambda_client.invoke(FunctionName=function_name,InvocationType="RequestResponse",Payload = json.dumps(payload).encode("utf-8"))
    result = json.loads(response["Payload"].read().decode("utf-8"))
    if response.get("FunctionError"):
        raise RuntimeError(f"Run log writer lambda failed:{result}")
    if result.get("status")!="SUCCESS":
        raise RuntimeError(f"Audit write was not confirmed:{result}")
    logger.info("Audit record inserted successfully")
       return result
       
       
# Expected column Availability

def ensure_expected_columns(df,expected_schema):
    for field in expected_schema.fields:
        if field.name not in df.columns:
            df = df.withColumn(field.name,F.lit(None).cast(field.dataType))
    return df
    
# Add data quality validation results

def add_dq_result(df,condition,rule_id,action):
    if action not in ["WARN","QUARANTINE"]:
        raise ValueError(f"Unsupported DQ action:{action}")
    result_column = ("dq_errors"
                     if action == "QUARANTINE"
                     else "dq_warnings")
    df = df.withColumn(
         result_column,
         F.when(
             F.coalesce(
                 condition,
                 F.lit(False)),F.concat(F.col(result_column),
                                        F.array(F.lit(rule_id)))).otherwise(F.col(result_column)))
    return df
    

# Configuration-Driven data quality Engine

def apply_dq_rules(df,rules):
    df =df.withColumn("dq_errors",F.array().cast("array<string>")).withColumn("dq_warnings",F.array().cast("array<string"))
    timestamp_columns = {}
    
# Prepare timestamp columns

  for rule in rules:
    if rule["rule_type"] == "timestamp":
        column = rule["column"]
        timestamp_format = rule["format"]
        parsed_column = (f"_parsed_{column}"
        if column not in ldf.columns:
            raise ValueError(f"DQ column unavailable:{column}")
        if isinstance(
df.schema[column].dataType,T.TimestampType):
            parsed_value = F.col(column)
        else:
            parsed_value = F.try_to_timestamp(F.col(column).cast("string"),
                           F.lit(timestamp_format))
        df = df.withColumn(parsed_column,parsed_value)
        timestamp_columns[column]=(parsed_column)
        
# Execute configured DQ rules

  for rule in rules:
    rule_id = rule["rule_id"]
    rule_type = rule["rule_type"]
    action = rule["action"]
    logger.info(f"Executing DQ rules:{rule_id}-{rule_type}")
    if rule_type == "timestamp_range":
        required_columns = [rule["start_column"],rule["end_column"]]
    elif rule_type == "duplicate":
        required_columns = rule["columns"]
    else:
        required_columns = [rule["column"]]
    unavailable = [ c for c in required_columns if c not in df.columns]
    if unavailable:
        raise ValueError(f"{rule_id}:DQ columns unavailable:"f"{unavailable}")
                
# Mandatory field and null validation

     if rule_type == "not_null_or_empty":
       column = rule["column"]
       condition = (F.col(column).isNull()|(F.trim(F.col(column).cast("string"))==""))
       
# Timestamp validation

elif rule_type == "timestamp":
    column = rule["column"]
    condition = F.col(timestamp_columns[column]).isNull()
    
# Timestamp range validation

elif rule_type == "timestamp_range":
    start_column = timestamp_columns[rule["start_column"]]
    end_column = timestamp_columns[rule["end_column"]]
    condition = (F.col(end_column)<F.col(start_column))
    
# Allowed values validation

elif rule_type == "allowed_values":
    column = rule["column"]
    allowed_values = rule["allowed_vales"]
    condition = (F.col(column).isNotNull()&~F.col(column).isin(allowed_values))
    
# Composite key duplicate validation

elif rule_type == "duplicate":
    key_columns = [timestamp_columns.get(column,column) for column in rule["column"]]
    duplicate_window = Window.partitionBy(*key_columns)
    condition = (F.count(F.lit(1)).over(duplicate_window)>1)
    else:
        raise ValueError(f"Unsupported DQ rule type:"
                         f"{rule_type}")
    df = add_dq_result(df,condition,rule_id,action)
return df, timestamp_columns

# Data type validation and conversion

def apply_target_schema(df,expected_schema,timestamp_columns):
    for field in expected_schema.fields:
        column = field.name
        converted_column = (f"_converted_{column}")
        if column in timestamp_columns:
            converted_value = F.col(timestamp_columns[column]).cast(field.dataType)
        else: 
            safe_column = column.replace("`","`")
            converted_value = F.expr(f"try_cast(`{safe_column}`AS"f" {field.dataType.simpleString()})")
        df = df.withColumn(converted_column,converted_value)
    
#validate unsuccessful data type conversions

    invalid_type = (F.col(column).isNotNull()& F.col(converted_column).isNull())
    df = add_dq_result(df,invalid_type,f"INVALID_DATA_TYPE:{column}","QUARANTINE")

#Validate mandatory target columns
  
   if not field.nullable:
       mandatory_condition = F.col(converted_column).isNull()
       df = add_dq_result(df,mandatory_condition,f"MANDATORY_COLUMN:{column}","QUARANTINE")
  return df

#Entity Level Processing FunctionError

def process_entity(entity_config):
    entity_name = entity_config["entity_name"]
    entity_run_id = str(uuid4())
    source_system = entity_config["source_name"]
    config = entity_config["bronze_to_silver"]
    source_path = entity_config["bronze_uri"]
    target_database = config["target_database"]
    target_table = config["target_table"]
    silver_path = config["silver_uri"]
    quarantine_path = config ["quarantine_uri"]
    audit_config = config["audit"]
    entity_spark = spark.newSession()
    entity_spark.sparkContext.setLocalProperty("spark.scheduler.pool",entity_name)
    started_utc = datetime.now(timezone.utc)

# Initialize processing and audit variables

    input_count = 0
    valid_count = 0
    rejected_count = 0
    warning_count = 0
    rows_written = 0
    status = "FAILED"
    error_code = None
    error_message = None
    validated_df = None



# Main Bronze to silver processing

try:
    logger.info("Bronze to silver processing started")
   config_path = resolve_environment(args["config_path"])
   report_config = load_yaml(config_path)
   report_id = report_config["report_id"]
   if not report_config["enabled"]:
       raise RuntimeError("report is disabled")
   if report_config["environment"]!=environment:
       raise RuntimeError("configuration environment mismatch")
   source_system = args["source_system"]
   iex_entities = [entity for entity in report_config["entities"]
        if(entity["source_name"].lower() == source_system.lower() and entity.get("enabled",True)and entity.get("bronze_to_silver",{}).get("enabled", False))]
  if not iex_entities:
      raise RuntimeError(f"No enabled feeds found for {source_system}")
  logger.info(f"Total enabled feeds:{len(iex_entities)}")
  for entity in iex_entities:
      logger.info(f"selected feed:{entity['entity_name']}")
execution_results = []
failed_entities = []

with ThreadPoolExecutor(max_workers = max_parallel_feeds) as executor:
    future_to_entity = {
        executor.submit(process_entity,entity): entity["entity_name"]
        for entity in iex_entities }
    for future in as_completed(future_to_entity):
        entity_name = future_to_entity[future]
        try:
            result = future.result()
execution_results.append(result)
            logger.info(f"Entity completed:{entity_name}")
        except Exception as error:
failed_entities.append(entity_name)
           logger.error(f"Entity failed:{entity_name},"f"Error:{str(error)}")
if failed_entities:
    raise RuntimeError(f"Failed entities:{failed_entities")
job.commit()
logger.info(f"All {source_system} feeds processed successfully")
    


# verify source and target Configuration

if config["source_format"].lower()!="parquet":
    raise RuntimeError("Expected parquet source format")
if config["target_format"].lower()!="iceberg":
    raise RuntimeError("Expected Iceberg target format")
if config["incremental"]["enabled"]:
    raise RuntimeError("Incremnetal processing is not implemented")
target_database = config["target_database"]
target_table = config ["target_table"]
silver_path = config["silver_uri"]
quarantine_path = config["quarantine_uri"]
bronze_prefix = entity_config["bronze_uri"].rstrip("/")
if not (source_path.rstrip("/")==bronze_prefix or source_path.startswith(bronze_prefix + "/")):
    raise RuntimeError("Source path is outside configured Bronze prefix")
logger.info(f"Source system:{source_system}")
logger.info(f"Report:{report_id}")
logger.info(f"Processing entity:{entity_name}")

#Load silver_schema.json

expected_schema = T.StructType.fromJson(load_json(config["schema_uri"]))
logger.info("Silver schema loaded successfully")

# Load dq_rules.json

dq_config = load_json(config["dq_rules_uri"])
rules = dq_config["rules"]
if dq_config["source_system"]!=source_system:
    raise RuntimeError("DQ source system mismatch")
if dq_config["dataset"]!=entity_name:
    raise RuntimeError("DQ dataset mismatch")
logger.info(f"Configured DQ rules:{len(rules)}")

# Read structured Bronze parquet data
 
 bronze_df = entity_spark.read.option("mergeSchema","true").parquet(source_path)
 input_count = bronze_df.count()
 logger.info(f"Bronze input records:{input_count}")
 
 # Expected column Availability safeguard
 
 bronze_df = ensure_expected_columns(bronze_df,expected_schema)
 
 # Execute data quality validations
 
 if not config["data_quality"]["enabled"]:
     raise RuntimeError("Data quality checks must be enabled")
validated_df , timestamp_columns = (apply_dq_rules(bronze_df,rules))


# Excute data type validations and conversions

validated_df = apply_target_schema(validated_df, expected_schema,timestamp_columns).persist()

# Seperate valid and rejected records

valid_df = validated_df.filter(F.size("dq_error")==0)
rejected_df = validated_df.filter(F.size("dq_errors")>0)
warning_df = validated_df.filter(F.size("dq_warnings")>0)

valid_count = valid_df.count()
rejected_count = rejected_df.count()
warning_count = warning_df.count()

logger.info(f"Valid records:{valid_count}")
logger.info(f"Rejected records:{rejected_count}")
logger.info(f"Records with warnings:{warning_count}")

for result_column in ["dq_errors","dq_warnings"]:
    rule_results = validated_df.select(F.explode(result_column).alias("rule")).groupBy("rule").count().collect()
    for result in rule_results:
        logger.info(f"{result_column}:"
                    f"{result['rule']}="
                    f"{result['count']}")
                    
# Data reconciliation

if input_count != valid_count + rejected_count:
    raise RuntimeError("Data reconciliation failed")
logger.info(f"Data reconciliation successful:"f"{input_count}=" f"{valid_count}+{rejected_count}")

# Write invalid records into quarantine 

if rejected_count > 0 :
    if not config["data_quality"]["quarantine_invalid_records"]:
        raise RuntimeError("Quarantine is disabled")
    rejected_df = rejected_df.withColumn("rejection_reason",F.concat_ws("; ",F.col("dq_errors"))).withColumn("rejected_utc",F.current_timestamp()).withColumn("silver_run_id",F.lit(entity_run_id))
    final_quarantine_path = (f"{quarantine_path.rstrip('/')}/"f"run_id={entity_run_id}/")
    rejected_df.write.mode("errorifexists").parquet(final_quarantine_path)
    logger.info(f"Quarantined records:{rejected_count}")
    logger.info(f"Quarantine path:{final_quarantine_path}")
    if not config["data_quality"]["continue_with_valid_records"]:
        raise RuntimeError ("Rejected records detected")
        
# Prepare Silver DataFrame

metadata_columns = ["ingestion_timestamp","source_file","source_system","report_name"]

silver_df = valid_df.select(*[F.col(f"converted_{field.name}").alias(field.name) for field in expected_schema.fields],*[F.col(column) for column in metadata_columns if column in valid_df.columns],F.col("dq_warnings"))

# add Silver technical metadata 

silver_df = silver_df.withColumn("silver_processed_utc",F.current_timestamp()).withColumn("silver_run_id",F.lit(entity_run_id))

# Prepare iceberg target table 

full_table_name = (f"glue_catalog."f"{target_database}."f"{target_table")

#Write valid records into silver Iceberg table

if valid_count > 0:
    if entity_spark.catalog.tableExists(full_table_name):
        raise RuntimeError("silver iceberg table already exists"
                           "Confirm append,merge or full-refresh"
                           "strategy before reprocessing")
    ( silver_df.writeTo(full_table_name).using("iceberg").tableProperty("format-version","2").tableProperty("loaction",silver_path).create())
    
    rows_written = valid_count
    
    logger.info(f"Silver Iceberg table created:"
                f"{full_table_name}")
    logger.info(f"silver records written:{rows_written}")

elif rejected_count > 0:

    raise RuntimeError("all input records failed validation")

else:
    logger.info("No input records available for processing")
    
# commit glue JOB

status = "SUCCESS"
logger.info(f"Bronze to silver processing completed:"f"{entity_name}")

# Exception Handling

except Exception as error:
   status = "FAILED"
   error_code = "BRONZE_TO_SILVER_FAILED"
   error_message = str(error)
   logger.error(f"Bronze to silver failed:{error_message}")
   raise 
   
# Audit logging and resource cleanup 

finally:
    ended_utc = datetime.now(timezone.utc)
    
    audit_row = {"run_id": entity_run_id,
                 "parent_run_id": glue_run_id,
                 "report": report_id,
                 "pipeline": args["pipeline"],
                 "step": "b2s",
                 "service": "GLUE",
                 "service_run_id": glue_run_id,
                 "execution_arn":(f"glue-job-run-{glue_run_id}"),
                 "attempt": 1,
                 "run_mode": args["run_mode"],
                 "status": status,
                 "started_utc":(started_utc.isoformat().replace("+00:00","Z")),
                 "ended_utc":(ended_utc.isoformat().replace("+00:00","Z")),
                 "source": source_system,
                 "dataset": entity_name,
                 "target_table":(f"{target_database}.{target_table}" 
                                 if target_databse and target_table
                                 else None),
                "rows_in": input_count,
                "rows_out": rows_written,
                "error_code": error_code,
                "error_message": error_message
            }
            
# invoke existing Audit lambda

try:
   if audit_config and audit_config["enabled"]:
      send_audit_record(audit_row,audit_config["lambda_function_name"])
except Exception as audit_error:
   logger.error(f"Audit logging failed:{audit_error}")
   if status == "SUCCESS":
      raise
  finally:
   if validated_df is not None:
validated_df.unpersist()
entity_spark.sparkContext.setLocalProperty("spark.scheduler.pool",None)
      logger.info(f"Final execution status:{status}")
    return { "entity_name": entity_name,
             "run_id": entity_run_id,
             "status": status,
             "rows_in": input_count,
             "rows_out": rows_written,
             "rows_rejected": rejected_count,
             "rows_with_warnings":warning_count }
             


  
  