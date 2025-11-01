"""
Setup configuration for Fraud Detection System
"""
from setuptools import setup, find_packages

import os

readme_path = "docs/README.md" if os.path.exists("docs/README.md") else "README.md"
with open(readme_path, "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="fraud-detection-system",
    version="1.0.0",
    author="Fraud Detection Team",
    description="Real-time fraud detection system using Apache Kafka",
    long_description=long_description,
    long_description_content_type="text/markdown",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries :: Application Frameworks",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
    ],
    python_requires=">=3.8",
    install_requires=[
        "confluent-kafka[avro]>=2.3.0",
        "avro-python3>=1.10.2",
        "kafka-python>=2.0.2",
        "fastavro>=1.9.0",
        "requests>=2.31.0",
        "flask>=3.0.0",
        "plotly>=5.18.0",
        "dash>=2.14.2",
        "pandas>=2.1.4",
        "numpy>=1.26.2",
    ],
    entry_points={
        "console_scripts": [
            "fraud-producer=src.fraud_producer:main",
            "fraud-consumer=src.fraud_consumer:main",
            "fraud-processor=src.fraud_stream_processor:main",
            "fraud-dashboard=utils.dashboard:main",
        ],
    },
    include_package_data=True,
    package_data={
        "": ["schemas/*.avsc"],
    },
)
