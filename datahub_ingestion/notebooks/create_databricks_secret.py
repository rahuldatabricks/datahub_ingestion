# Databricks notebook source
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

scope_name = "datahub_secrets"

existing_scopes = [
    scope.name for scope in w.secrets.list_scopes()
]

if scope_name not in existing_scopes:
    w.secrets.create_scope(scope=scope_name)
    print("Secret scope created successfully")
else:
    print("Secret scope already exists")


from getpass import getpass

w.secrets.put_secret(
    scope="datahub_secrets",
    key="kafka_username",
    string_value="avnadmin"
)

w.secrets.put_secret(
    scope="datahub_secrets",
    key="kafka_password",
    string_value=getpass("Enter Kafka password: ")
)

print("Kafka secrets created successfully")

#display(dbutils.secrets.list("datahub_secrets"))