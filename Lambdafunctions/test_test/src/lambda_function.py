import mysql.connector
import boto3
from io import StringIO
import pandas as pd
import time

s3 = boto3.client('s3')
athena_client = boto3.client('athena')

def lambda_handler(event, context):
    print("Hive Loader called")
    # bucket_name = event['Records'][0]['s3']['bucket']['name']
    bucket_name = 'pcl-temp'
    print(bucket_name)
    time.sleep(15)
    response = s3.list_objects(Bucket = bucket_name)
    print(response)
    for res in response['Contents']:
        print(res)
        if 'hadoop' in res['Key'].lower().split("/")[-1]:
            
            # file_key = event['Records'][0]['s3']['object']['key']
            file_key = res['Key']
            print(bucket_name)
            print(file_key)
            
            new_key = file_key.replace("=", "_").split("/")
            # if len(new_key) == 5 and new_key[-1].startswith("000000_0-hadoop_"):
            db_name = new_key[0] 
            table_name = new_key[1] + "_" + new_key[2] + "_" + new_key[3]
            file_name = new_key[-1]
        
            try:
                cnx = mysql.connector.connect(
                    host='',
                    port = '',
                    user = '',
                    password='')
                cursor = cnx.cursor()
                
                
                create_db_query = f"CREATE DATABASE IF NOT EXISTS {db_name.lower().replace('-', '_')};"
                cursor.execute(create_db_query)
                cursor.execute(f"USE {db_name.lower().replace('-','_')};")
                create_table_query = f"CREATE TABLE IF NOT EXISTS {table_name.lower()} ("
                if table_name.startswith('mark'):
                    create_table_query += """
                    `uniquerollno` varchar(255), 
                        `firstname` varchar(255) not null, 
                        `middlename` varchar(255) , 
                        `lastname` varchar(255) not null, 
                        `examdate` varchar(255), 
                        `type` varchar(255)  not null, 
                        `subject` varchar(255) not null, 
                        `fullmarks` int not null, 
                        `passmarks` int not null, 
                        `obtainedmarks` int);"""
                elif table_name.startswith('student'):
                    create_table_query += """
                    `uniquerollno` varchar(255) primary key, 
                        `programtype` varchar(255) not null, 
                        `firstname` varchar(255) not null, 
                        `middlename` varchar(255), 
                        `lastname` varchar(255)  not null, 
                        `dob` varchar(255)  not null, 
                        `gender` varchar(255) not null, 
                        `emailid` varchar(255) not null, 
                        `mobileno` bigint, 
                        `district` varchar(255), 
                        `facultyname` varchar(255) not null);
                    """
                
                
                cursor.execute(create_table_query)
                
                try:
                    response = s3.get_object(Bucket = bucket_name, Key = file_key.replace("%3D", "="))
                    print(response)
                    file_content = response['Body'].read().decode('utf-8')
                    df = pd.read_csv(StringIO(file_content), header = None, dtype = str)
                    print(df.head())
                    for i, row in df.iterrows():
                        print(i)
                        insert_query = f"INSERT INTO  {table_name.lower()} VALUES ('"
                        insert_query += '\',\''.join(row) + "');"
                        print(insert_query)
                        cursor.execute(insert_query)
                except Exception as e:
                    print(e)
                cursor.execute("commit;")
                cursor.close()
                cnx.close()
                
                if table_name.startswith('mark'):
                    query1 = "DROP TABLE IF EXISTS default.marks;"
                    query2 = f"DROP TABLE IF EXISTS {db_name.replace('-','_')}.hive_marks;"
                elif table_name.startswith('student'):
                    query1 ="DROP TABLE IF EXISTS default.students;"
                    query2 =f"DROP TABLE IF EXISTS {db_name.replace('-','_')}.hive_students;"
                    
                response1 = athena_client.start_query_execution(
                            QueryString=query1,
                            QueryExecutionContext={'Database': 'default'},
                             ResultConfiguration={
                                'OutputLocation': 's3://delete-data-catalog'
                            })
                print(response1)
                
                response2 = athena_client.start_query_execution(
                            QueryString=query2,
                            QueryExecutionContext={'Database': f'{db_name.replace('-','_')}'},
                                ResultConfiguration={
                                'OutputLocation': 's3://delete-data-catalog'
                            })
                print(response2)            
                
                print("Table removed from data catalog successfully.")
                s3.delete_object(Bucket = bucket_name,
                                Key = file_key)
                print("Object removed from s3 successfully.")
                return {
                        'statusCode': 200,
                        'body': 'Query executed successfully'
                }
                
            except Exception as e:
                    print(e)
        else:
            print("wrong file")
