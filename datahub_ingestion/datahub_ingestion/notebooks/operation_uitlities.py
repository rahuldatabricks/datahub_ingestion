# Databricks notebook source

#Delete folder from volumes
'''
path = "/Volumes/datahub/landing/config_files/registered/"

for file in dbutils.fs.ls(path):
    dbutils.fs.rm(file.path, recurse=True)
    print(f"Deleted: {file.name}") 
'''