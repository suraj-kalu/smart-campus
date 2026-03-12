import time
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import boto3
import upload_files

class EventHandler(FileSystemEventHandler):
    def __init__(self, path, key_id = '', access_key = ''):
        self.path = path
        self.session = boto3.Session(
                                    aws_access_key_id =key_id,
                                    aws_secret_access_key = access_key
                                    )
        self.s3 = self.session.resource('s3')

    def on_created(self, event):
        if not event.is_directory:
            print("New file is detected")
            # upload_files.upload_file_s3(self.path, self.s3)
            upload_files.upload_file_s3(event.src_path, self.s3)

if __name__ == "__main__":
    path = ""
    event_handler = EventHandler(path)
    observer = Observer()
    observer.schedule(event_handler, path, recursive= True)
    observer.start()
    try:
        while True:
            pass
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
