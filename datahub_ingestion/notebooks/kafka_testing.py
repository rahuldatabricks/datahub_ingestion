# Databricks notebook source
# MAGIC %pip install confluent-kafka
# MAGIC import sys
# MAGIC from pathlib import Path
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 1. Initialize project
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC project_root = None
# MAGIC
# MAGIC for path in [Path.cwd(), *Path.cwd().parents]:
# MAGIC     if (
# MAGIC         (path / "bootstrap.py").is_file()
# MAGIC         and (path / "framework").is_dir()
# MAGIC         and (path / "configs").is_dir()
# MAGIC     ):
# MAGIC         project_root = path
# MAGIC         break
# MAGIC
# MAGIC if project_root is None:
# MAGIC     raise RuntimeError("Project root not found")
# MAGIC
# MAGIC sys.path.insert(0, str(project_root))
# MAGIC
# MAGIC from bootstrap import initialize_project
# MAGIC
# MAGIC initialize_project()
# MAGIC
# MAGIC print("Project initialization: SUCCESS")
# MAGIC print(f"Project root: {project_root}")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 2. Import framework modules
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC from framework.config_loader import load_config
# MAGIC
# MAGIC from framework.kafka_connector import (
# MAGIC     resolve_kafka_connection,
# MAGIC     load_ca_certificate,
# MAGIC     get_kafka_credentials,
# MAGIC     test_kafka_connection,
# MAGIC     get_topic_offsets
# MAGIC )
# MAGIC
# MAGIC print("Framework imports: SUCCESS")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 3. Load and validate configurations
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC environment_path = str(
# MAGIC     project_root / "configs/environment.yaml"
# MAGIC )
# MAGIC
# MAGIC pipeline_path = str(
# MAGIC     project_root / "configs/customer_kafka_ingestion.yaml"
# MAGIC )
# MAGIC
# MAGIC runtime_config = load_config(
# MAGIC     environment_path=environment_path,
# MAGIC     pipeline_path=pipeline_path
# MAGIC )
# MAGIC
# MAGIC print("Configuration loading and validation: SUCCESS")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 4. Resolve Kafka connection
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC connection = resolve_kafka_connection(runtime_config)
# MAGIC
# MAGIC print("Kafka connection resolution: SUCCESS")
# MAGIC print(f"Bootstrap servers: {connection['bootstrap_servers']}")
# MAGIC print(f"Security protocol: {connection['security_protocol']}")
# MAGIC print(f"SASL mechanism: {connection['sasl_mechanism']}")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 5. Validate CA certificate
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC certificate = load_ca_certificate(connection)
# MAGIC
# MAGIC assert certificate, "CA certificate is empty"
# MAGIC
# MAGIC assert "-----BEGIN CERTIFICATE-----" in certificate, \
# MAGIC     "Invalid PEM certificate"
# MAGIC
# MAGIC print("CA certificate: SUCCESS")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 6. Validate Kafka credentials
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC username, password = get_kafka_credentials(
# MAGIC     connection,
# MAGIC     dbutils
# MAGIC )
# MAGIC
# MAGIC assert username, "Kafka username is empty"
# MAGIC assert password, "Kafka password is empty"
# MAGIC
# MAGIC print("Kafka credentials retrieval: SUCCESS")
# MAGIC
# MAGIC del username
# MAGIC del password
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 7. Validate Kafka dependency
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC try:
# MAGIC     import confluent_kafka
# MAGIC
# MAGIC     print("Kafka dependency: SUCCESS")
# MAGIC     print(f"Version: {confluent_kafka.__version__}")
# MAGIC
# MAGIC except ImportError:
# MAGIC     raise RuntimeError(
# MAGIC         "confluent-kafka is not installed "
# MAGIC         "in the current notebook environment"
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 8. Test Kafka connectivity
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC connection_status = test_kafka_connection(
# MAGIC     runtime_config,
# MAGIC     dbutils
# MAGIC )
# MAGIC
# MAGIC assert connection_status, "Kafka connectivity test failed"
# MAGIC
# MAGIC print("Kafka connectivity: SUCCESS")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 9. Retrieve Kafka partition offsets
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC offsets = get_topic_offsets(
# MAGIC     runtime_config,
# MAGIC     dbutils
# MAGIC )
# MAGIC
# MAGIC print("Kafka offset retrieval: SUCCESS")
# MAGIC print(f"Topic: {offsets['topic']}")
# MAGIC print(f"Earliest offsets: {offsets['earliest_offsets']}")
# MAGIC print(f"Latest offsets: {offsets['latest_offsets']}")
# MAGIC
# MAGIC
# MAGIC # --------------------------------------------------
# MAGIC # 10. Final validation result
# MAGIC # --------------------------------------------------
# MAGIC
# MAGIC print("=" * 60)
# MAGIC print("ALL KAFKA PRE-VALIDATION CHECKS PASSED")
# MAGIC print("=" * 60)