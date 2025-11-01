"""
Schema Validation for Version 1 - Tests backward compatibility.
"""
import sys
import json
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / 'src'))

from load_schema import SchemaLoader
from schema_registry_client import SchemaRegistryClient


def validate_schema_v1():
    """Validate schema version 1."""
    print("="*70)
    print("Schema Validation for Version 1")
    print("="*70)
    
    # Load schema
    loader = SchemaLoader()
    try:
        schema_v1 = loader.load_schema("fraud_v1.avsc")
        print("✓ Schema v1 loaded successfully")
    except Exception as e:
        print(f"✗ Failed to load schema v1: {e}")
        return False
    
    # Validate schema structure
    print("/nValidating schema structure...")
    
    required_fields = [
        'transaction_id',
        'user_id',
        'amount',
        'timestamp',
        'merchant_id',
        'location'
    ]
    
    schema_fields = [field['name'] for field in schema_v1['fields']]
    
    for field in required_fields:
        if field in schema_fields:
            print(f"  ✓ Field '{field}' present")
        else:
            print(f"  ✗ Field '{field}' missing")
            return False
    
    # Validate field types
    print("/nValidating field types...")
    
    expected_types = {
        'transaction_id': 'string',
        'user_id': 'string',
        'amount': 'double',
        'timestamp': 'long',
        'merchant_id': 'string',
        'location': 'string'
    }
    
    for field in schema_v1['fields']:
        field_name = field['name']
        field_type = field['type']
        
        if field_name in expected_types:
            if field_type == expected_types[field_name]:
                print(f"  ✓ Field '{field_name}' has correct type: {field_type}")
            else:
                print(f"  ✗ Field '{field_name}' has incorrect type: {field_type} (expected {expected_types[field_name]})")
                return False
    
    # Test schema registration (optional - requires running Schema Registry)
    print("/nTesting Schema Registry registration...")
    try:
        client = SchemaRegistryClient()
        
        # Try to register schema
        subject = "transactions-value"
        schema_id = client.register_schema(subject, schema_v1)
        print(f"  ✓ Schema registered successfully with ID: {schema_id}")
        
        # Verify we can retrieve it
        retrieved_schema = client.get_schema(schema_id)
        if retrieved_schema:
            print(f"  ✓ Schema retrieved successfully")
        else:
            print(f"  ✗ Failed to retrieve schema")
            return False
            
    except Exception as e:
        print(f"  ⚠ Schema Registry not available (this is optional): {e}")
    
    print("/n" + "="*70)
    print("✓ Schema v1 validation completed successfully!")
    print("="*70)
    
    return True


def test_sample_data_v1():
    """Test with sample transaction data."""
    print("/n" + "="*70)
    print("Testing Sample Data with Schema v1")
    print("="*70)
    
    sample_transaction = {
        "transaction_id": "txn_12345",
        "user_id": "user_001",
        "amount": 150.50,
        "timestamp": 1698364800000,
        "merchant_id": "merchant_100",
        "location": "New York, NY"
    }
    
    print("/nSample Transaction:")
    print(json.dumps(sample_transaction, indent=2))
    
    # Validate all required fields are present
    loader = SchemaLoader()
    schema_v1 = loader.load_schema("fraud_v1.avsc")
    required_fields = [field['name'] for field in schema_v1['fields']]
    
    print("/nValidating sample data against schema...")
    
    all_valid = True
    for field in required_fields:
        if field in sample_transaction:
            print(f"  ✓ Field '{field}': {sample_transaction[field]}")
        else:
            print(f"  ✗ Field '{field}' missing in sample data")
            all_valid = False
    
    if all_valid:
        print("/n✓ Sample data is valid for schema v1")
    else:
        print("/n✗ Sample data validation failed")
    
    return all_valid


if __name__ == "__main__":
    print("/n" + "="*70)
    print("FRAUD DETECTION SCHEMA VALIDATION - VERSION 1")
    print("="*70 + "/n")
    
    # Run validations
    schema_valid = validate_schema_v1()
    data_valid = test_sample_data_v1()
    
    # Summary
    print("/n" + "="*70)
    print("VALIDATION SUMMARY")
    print("="*70)
    print(f"Schema Validation: {'✓ PASSED' if schema_valid else '✗ FAILED'}")
    print(f"Data Validation:   {'✓ PASSED' if data_valid else '✗ FAILED'}")
    print("="*70 + "/n")
    
    sys.exit(0 if (schema_valid and data_valid) else 1)
