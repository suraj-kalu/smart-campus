import json
import boto3
import urllib.parse
import pandas as pd
import time
import datetime

s3 = boto3.client('s3')
glue = boto3.client(service_name='glue')
lambda_client = boto3.client('lambda')
emr_client = boto3.client('emr')


def check_emr_status(cluster_id, step_id):
    response = emr_client.describe_step(
        ClusterId = cluster_id,
        StepId = step_id)
        
    status = response['Step']['Status']['State']
    return status
    
def remove_s3_file(bucket_name, old_key):
    keys = old_key.split("/")
    keys[0] = keys[0] + "_old"
    new_key = "/".join(keys)
    s3.copy_object(
        Bucket = bucket_name,
        CopySource={'Bucket' : bucket_name, 'Key': old_key},
        Key=new_key + str(datetime.datetime.now())
        )
    s3.delete_object(Bucket = bucket_name, Key = old_key)
    print("File moved to another location")
    

def create_hive_job(database_name, table_name, batch, program):
    table = str(batch) + "_" + program + "_" + table_name
    #     SET hive.exec.dynamic.partition = true;
    # SET hive.exec.dynamic.partition.mode = nonstrict;
    # hive_script_template = """
    # USE {param1};
    # """
    hive_script_template = """
    CREATE DATABASE IF NOT EXISTS {param1};
    """
    
    if table_name == "marks":
        hive_script_template = hive_script_template + """
        CREATE TABLE IF NOT EXISTS  {param1}.hive_{param2}(
        `uniquerollno` string, 
        `firstname` string, 
        `middlename` string, 
        `lastname` string, 
        `examdate` string, 
        `type` string, 
        `subject` string, 
        `fullmarks` int, 
        `passmarks` int, 
        `obtainedmarks` int)
        PARTITIONED BY (batch int, facultycode string)
        ROW FORMAT DELIMITED
        FIELDS TERMINATED BY ','
        LOCATION 's3://pcl-temp/{param1}/{param2}';
        MSCK REPAIR TABLE  {param1}.hive_{param2};
        INSERT OVERWRITE TABLE {param1}.hive_{param2}
        SELECT uniquerollno, firstname, middlename, lastname, examdate, type, subject, fullmarks, passmarks, obtainedmarks, batch, facultycode FROM {param2};
        """
    elif table_name == "students":
        hive_script_template = hive_script_template + """
        CREATE TABLE  IF NOT EXISTS  {param1}.hive_{param2}(
        `uniquerollno` string, 
        `programtype` string, 
        `firstname` string, 
        `middlename` string, 
        `lastname` string, 
        `dob` string, 
        `gender` string, 
        `emailid` string, 
        `mobileno` bigint, 
        `district` string, 
        `facultyname` string)
        PARTITIONED BY (batch int, facultycode string)
        ROW FORMAT DELIMITED
        FIELDS TERMINATED BY ','
        LOCATION 's3://pcl-temp/{param1}/{param2}';
        MSCK REPAIR TABLE  {param1}.hive_{param2};
        INSERT OVERWRITE TABLE {param1}.hive_{param2}
        
        SELECT uniquerollno, programtype, firstname, middlename, lastname, dob, gender, emailid, mobileno, district, facultyname, batch, facultycode FROM {param2};
        """        
# PARTITION(batch, facultycode)
    hive_script = hive_script_template.format(param1 = database_name.replace('-', '_'), param2 = table_name, param3 = batch, param4 = program)
    print(hive_script.replace("\n", " "))
    script_path = "/tmp/hive_query.sql"
    try:
        with open(script_path, "w") as file:
            file.write(hive_script)
        s3.upload_file(script_path, "hive-query-files", "hive_query.sql")
        return "s3://hive-query-files/hive_query.sql"
    except IOError as e:
        print(e)
    
def lambda_handler(event, context):
    # TODO implement
    bucket_name = event['Records'][0]['s3']['bucket']['name']
    file_key = event['Records'][0]['s3']['object']['key']
    
    print(f"Bucket Name: {bucket_name}")
    print(f"File Key: {file_key}")
    
    # get csv file
    try:
        response = s3.get_object(Bucket = bucket_name, Key = file_key)
        print(response)
        df = pd.read_csv(response['Body'])
        print(df.head().to_json(orient= "records"))
        batch = df["batch"].values[0]
        program = df["facultyCode"].values[0]
        print(f"{batch} : {program}")
        
        # Group by 'batch' and 'facultycode' to get distinct combinations
        distinct_values_df = df.groupby(['batch', 'facultyCode']).size().reset_index()
        
        # Drop the count column, keeping only 'batch' and 'facultycode'
        distinct_values_df = distinct_values_df[['batch', 'facultyCode']]
        
        # Convert DataFrame to a set of tuples
        distinct_values_set = set(tuple(row) for row in distinct_values_df.to_numpy())
        
        print(distinct_values_set)
        
        if file_key.startswith("student"):
            crawer_name = "student_crawler"
            table_name = "students"
        elif file_key.startswith("mark"):
            crawer_name = "mark_crawler"
            table_name = "marks"
        print(crawer_name)
        try:
            response = glue.start_crawler(Name = crawer_name)
            prev_crawler_status = glue.get_crawler(Name = crawer_name)['Crawler']['State']
            while True:
                crawler_status = glue.get_crawler(Name = crawer_name)['Crawler']['State']
                print(crawler_status)
                if crawler_status == "STOPPING" and prev_crawler_status == 'RUNNING':
                    print("Crawler completed")
                    break
                elif crawler_status == "STOPPED" or crawler_status == "FAILED":
                    return {
                            'statusCode': 500,
                            'body': 'Crawler stopped or failed'
                        }
                else:
                    print("Crawler working")
                    print("Sleep set to 30 second.")
                    time.sleep(30)
 
            path = create_hive_job(bucket_name, table_name, batch, program)
            cluster_id = "j-9MFXPXPI4WNJ"
            try:
                a = emr_client.add_job_flow_steps(
                    JobFlowId = cluster_id,
                    Steps = [
                        {
                            'Name': 'Hive Job',
                            'ActionOnFailure': 'CONTINUE',
                            'HadoopJarStep': {
                                'Jar' : 'command-runner.jar',
                                'Args' : ['hive-script', 
                                "--run-hive-script",
                                "--args",
                                "-f",
                                path]
                            }
                        }
                        ]
                    )
                print(a)
                # return {
                #     'statusCode': 200,
                #     'body' : 'Successfully inserted records in hive table'
                # }
                while True:
                    status = check_emr_status(cluster_id, a['StepIds'][0])
                    if status  == 'COMPLETED':
                        print("Hive job completed")
                        break
                    elif status == 'FAILED' or status == 'CANCELLED':
                        return {
                            'statusCode': 500,
                            'body': 'EMR job cancelled or failed'
                            }
                    else:
                        print("Executing hive command")
                        print("Sleep set to 30 second.")
                        time.sleep(30)
                response = lambda_client.invoke(
                FunctionName='test_test',
                InvocationType='RequestResponse',  # Asynchronous invocation
                )
                remove_s3_file(bucket_name, file_key)
                return {
                    'statusCode': 200,
                    'body': 'All task executed successfully.'
                }
                
            except Exception as e:
                print(e)
        except Exception as e:
            print(e)
        # print(df.head().to_json(orient= "records"))
        
    except Exception as e:
        print(e)
        print(f"Error getting object {file_key} from bucket {bucket_name}")

    
    # print(context)
    # return {
    #     'statusCode': 200,
    #     'body': json.dumps('Hello from Lambda!')
    # }
