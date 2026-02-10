"""
Log Collector for MinIO
Uploads system logs to MinIO for analysis
"""
import io
import json
import os
from datetime import datetime
from pathlib import Path

from minio import Minio
from minio.error import S3Error


class MinIOLogCollector:
    """Collect and upload logs to MinIO"""
    
    def __init__(self):
        self.client = Minio(
            f"{os.getenv('MINIO_HOST', 'localhost')}:9000",
            access_key=os.getenv('MINIO_ROOT_USER', 'minioadmin'),
            secret_key=os.getenv('MINIO_ROOT_PASSWORD', 'minioadmin'),
            secure=False
        )
        self.bucket_name = "system-logs"
        self._ensure_bucket_exists()
    
    def _ensure_bucket_exists(self):
        """Create bucket if it doesn't exist"""
        try:
            if not self.client.bucket_exists(self.bucket_name):
                self.client.make_bucket(self.bucket_name)
                print(f"✅ Created bucket: {self.bucket_name}")
        except S3Error as e:
            print(f"⚠️ Bucket error: {e}")
    
    def upload_log_file(self, log_file_path: str, component_name: str):
        """Upload a log file to MinIO"""
        try:
            if not os.path.exists(log_file_path):
                print(f"⚠️ Log file not found: {log_file_path}")
                return False
            
            # Create object name with timestamp and component
            date_str = datetime.now().strftime("%Y-%m-%d")
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            object_name = f"{component_name}/{date_str}/{component_name}_{timestamp}.log"
            
            # Upload file
            self.client.fput_object(
                self.bucket_name,
                object_name,
                log_file_path,
                content_type='text/plain'
            )
            print(f"✅ Uploaded: {object_name}")
            return True
            
        except Exception as e:
            print(f"❌ Error uploading {log_file_path}: {e}")
            return False
    
    def upload_log_text(self, log_text: str, component_name: str, log_type: str = "info"):
        """Upload log text directly to MinIO"""
        try:
            date_str = datetime.now().strftime("%Y-%m-%d")
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            object_name = f"{component_name}/{date_str}/{log_type}_{timestamp}.log"
            
            # Convert text to bytes
            log_bytes = log_text.encode('utf-8')
            
            # Upload to MinIO
            self.client.put_object(
                self.bucket_name,
                object_name,
                io.BytesIO(log_bytes),
                length=len(log_bytes),
                content_type='text/plain'
            )
            print(f"✅ Uploaded log: {object_name}")
            return True
            
        except Exception as e:
            print(f"❌ Error uploading log text: {e}")
            return False
    
    def upload_structured_log(self, log_data: dict, component_name: str):
        """Upload structured log (JSON) to MinIO"""
        try:
            date_str = datetime.now().strftime("%Y-%m-%d")
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            object_name = f"{component_name}/{date_str}/structured_{timestamp}.json"
            
            # Add metadata
            log_data['uploaded_at'] = datetime.now().isoformat()
            log_data['component'] = component_name
            
            # Convert to JSON
            json_data = json.dumps(log_data, indent=2)
            json_bytes = json_data.encode('utf-8')
            
            # Upload to MinIO
            self.client.put_object(
                self.bucket_name,
                object_name,
                io.BytesIO(json_bytes),
                length=len(json_bytes),
                content_type='application/json'
            )
            print(f"✅ Uploaded structured log: {object_name}")
            return True
            
        except Exception as e:
            print(f"❌ Error uploading structured log: {e}")
            return False
    
    def list_logs(self, component_name: str = None, date_str: str = None):
        """List all logs for a component and/or date"""
        try:
            prefix = ""
            if component_name and date_str:
                prefix = f"{component_name}/{date_str}/"
            elif component_name:
                prefix = f"{component_name}/"
            
            objects = self.client.list_objects(
                self.bucket_name,
                prefix=prefix,
                recursive=True
            )
            
            logs = []
            for obj in objects:
                logs.append({
                    'name': obj.object_name,
                    'size': obj.size,
                    'last_modified': obj.last_modified
                })
            
            return logs
            
        except Exception as e:
            print(f"❌ Error listing logs: {e}")
            return []
    
    def download_log(self, object_name: str, local_path: str):
        """Download a log file from MinIO"""
        try:
            self.client.fget_object(
                self.bucket_name,
                object_name,
                local_path
            )
            print(f"✅ Downloaded: {object_name} → {local_path}")
            return True
            
        except Exception as e:
            print(f"❌ Error downloading {object_name}: {e}")
            return False
    
    def get_log_content(self, object_name: str) -> str:
        """Get log content as string"""
        try:
            response = self.client.get_object(self.bucket_name, object_name)
            content = response.read().decode('utf-8')
            response.close()
            response.release_conn()
            return content
            
        except Exception as e:
            print(f"❌ Error reading {object_name}: {e}")
            return ""


# Global instance
log_collector = MinIOLogCollector()
