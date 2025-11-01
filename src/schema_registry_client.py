"""
Schema Registry Client for interacting with Confluent Schema Registry.
"""
import requests
import json
from typing import Dict, Optional


class SchemaRegistryClient:
    """Client for Confluent Schema Registry operations."""
    
    def __init__(self, url: str = "http://localhost:8081"):
        """
        Initialize the Schema Registry client.
        
        Args:
            url: Schema Registry URL
        """
        self.url = url.rstrip('/')
        self.headers = {'Content-Type': 'application/vnd.schemaregistry.v1+json'}
    
    def register_schema(self, subject: str, schema: Dict) -> int:
        """
        Register a schema under a subject.
        
        Args:
            subject: Subject name (usually topic-name-key or topic-name-value)
            schema: Avro schema as a dictionary
            
        Returns:
            Schema ID
        """
        url = f"{self.url}/subjects/{subject}/versions"
        
        schema_str = json.dumps(schema)
        payload = {
            "schema": schema_str,
            "schemaType": "AVRO"
        }
        
        try:
            response = requests.post(url, json=payload, headers=self.headers)
            response.raise_for_status()
            result = response.json()
            schema_id = result.get('id')
            print(f"Schema registered successfully. ID: {schema_id}")
            return schema_id
        except requests.exceptions.RequestException as e:
            print(f"Error registering schema: {e}")
            if hasattr(e.response, 'text'):
                print(f"Response: {e.response.text}")
            raise
    
    def get_schema(self, schema_id: int) -> Optional[Dict]:
        """
        Get a schema by ID.
        
        Args:
            schema_id: Schema ID
            
        Returns:
            Schema as a dictionary
        """
        url = f"{self.url}/schemas/ids/{schema_id}"
        
        try:
            response = requests.get(url)
            response.raise_for_status()
            result = response.json()
            schema = json.loads(result.get('schema'))
            return schema
        except requests.exceptions.RequestException as e:
            print(f"Error getting schema: {e}")
            return None
    
    def get_latest_schema(self, subject: str) -> Optional[Dict]:
        """
        Get the latest schema version for a subject.
        
        Args:
            subject: Subject name
            
        Returns:
            Schema as a dictionary
        """
        url = f"{self.url}/subjects/{subject}/versions/latest"
        
        try:
            response = requests.get(url)
            response.raise_for_status()
            result = response.json()
            schema = json.loads(result.get('schema'))
            return schema
        except requests.exceptions.RequestException as e:
            print(f"Error getting latest schema: {e}")
            return None
    
    def check_compatibility(self, subject: str, schema: Dict) -> bool:
        """
        Check if a schema is compatible with the subject's latest version.
        
        Args:
            subject: Subject name
            schema: Schema to check
            
        Returns:
            True if compatible, False otherwise
        """
        url = f"{self.url}/compatibility/subjects/{subject}/versions/latest"
        
        schema_str = json.dumps(schema)
        payload = {
            "schema": schema_str,
            "schemaType": "AVRO"
        }
        
        try:
            response = requests.post(url, json=payload, headers=self.headers)
            response.raise_for_status()
            result = response.json()
            is_compatible = result.get('is_compatible', False)
            print(f"Schema compatibility check: {is_compatible}")
            return is_compatible
        except requests.exceptions.RequestException as e:
            print(f"Error checking compatibility: {e}")
            return False
    
    def get_subjects(self):
        """Get all registered subjects."""
        url = f"{self.url}/subjects"
        
        try:
            response = requests.get(url)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Error getting subjects: {e}")
            return []
    
    def delete_subject(self, subject: str):
        """
        Delete a subject and all its versions.
        
        Args:
            subject: Subject name
        """
        url = f"{self.url}/subjects/{subject}"
        
        try:
            response = requests.delete(url)
            response.raise_for_status()
            print(f"Subject '{subject}' deleted successfully")
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Error deleting subject: {e}")
            raise


if __name__ == "__main__":
    # Test the Schema Registry client
    client = SchemaRegistryClient()
    
    # List subjects
    print("Registered subjects:")
    subjects = client.get_subjects()
    for subject in subjects:
        print(f"  - {subject}")
