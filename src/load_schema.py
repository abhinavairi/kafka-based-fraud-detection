"""
Schema loader utility for dynamic Avro schema loading.
"""
import json
import os
from pathlib import Path


class SchemaLoader:
    """Loads and manages Avro schemas."""
    
    def __init__(self, schema_dir="schemas"):
        """
        Initialize the schema loader.
        
        Args:
            schema_dir: Directory containing schema files
        """
        self.schema_dir = Path(schema_dir)
        if not self.schema_dir.exists():
            # Try relative to this file
            base_dir = Path(__file__).parent.parent
            self.schema_dir = base_dir / schema_dir
    
    def load_schema(self, schema_file):
        """
        Load an Avro schema from a file.
        
        Args:
            schema_file: Name of the schema file
            
        Returns:
            Schema as a dictionary
        """
        schema_path = self.schema_dir / schema_file
        
        if not schema_path.exists():
            raise FileNotFoundError(f"Schema file not found: {schema_path}")
        
        with open(schema_path, 'r') as f:
            schema = json.load(f)
        
        print(f"Loaded schema from {schema_path}")
        return schema
    
    def get_schema_string(self, schema_file):
        """
        Get schema as a JSON string.
        
        Args:
            schema_file: Name of the schema file
            
        Returns:
            Schema as a JSON string
        """
        schema = self.load_schema(schema_file)
        return json.dumps(schema)
    
    def list_schemas(self):
        """List all available schema files."""
        if not self.schema_dir.exists():
            return []
        
        return [f.name for f in self.schema_dir.glob("*.avsc")]


# Convenience function
def load_schema(schema_file):
    """Load a schema file."""
    loader = SchemaLoader()
    return loader.load_schema(schema_file)


if __name__ == "__main__":
    # Test the schema loader
    loader = SchemaLoader()
    
    print("Available schemas:")
    for schema in loader.list_schemas():
        print(f"  - {schema}")
    
    print("/nLoading fraud_v1.avsc:")
    schema_v1 = loader.load_schema("fraud_v1.avsc")
    print(json.dumps(schema_v1, indent=2))
    
    print("/nLoading fraud_v2.avsc:")
    schema_v2 = loader.load_schema("fraud_v2.avsc")
    print(json.dumps(schema_v2, indent=2))
