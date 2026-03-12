from datetime import datetime
import os

def upload_file_s3(file_path, s3):


    # access 23 bucket

    # for bucket in s3.buckets.all():
    #     print(bucket.name)
    # bucket_name = "pcl-students"
    # path = "C:\\Users\\suraj.kalu\\OneDrive - Cotiviti\\Documents\\fs"
    # for file in os.listdir(folder_path):
    #     abs_path = os.path.join(folder_path, str(file))
    #     if os.path.isfile(abs_path):
    #         filename = str(file)
    #         key = filename + str(datetime.now())
    #         try:
    #             if filename.lower().startswith('student'):
    #                 s3.Bucket('pulchowk').upload_file(abs_path, "students/" + filename)
    #                 print(f"{filename} uploaded successfully")
    #                 os.remove(abs_path)
    #                 print("File deleted successfully from local folder")
    #             elif filename.lower().startswith('mark'): 
    #                 s3.Bucket('pulchowk').upload_file(abs_path, "marks/" + filename)
    #                 print(f"{filename} uploaded successfully")
    #                 os.remove(abs_path)
    #                 print("File deleted successfully from local folder") 
    #         except:
    #             print("Error")
    print(file_path)
    if os.path.isfile(file_path):
        path_list = file_path.split('/')
        if path_list[-3] != "data":
            return 0
        filename = path_list[-1]
        db = path_list[-2]
        print(db)
        print(filename)
        key = filename + str(datetime.now())
        try:
            if filename.lower().startswith('student'):
                s3.Bucket(db).upload_file(file_path, "students/" + filename)
                print(f"{filename} uploaded successfully")
                os.remove(file_path)
                print("File deleted successfully from local folder")
            elif filename.lower().startswith('mark'): 
                s3.Bucket(db).upload_file(file_path, "marks/" + filename)
                print(f"{filename} uploaded successfully")
                os.remove(file_path)
                print("File deleted successfully from local folder") 
        except:
            print("Error")
