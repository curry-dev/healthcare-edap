# day 2

1. in adls, assigned `storage blob data contributor` role to ddeshmukh@ccsglobaltech.com
2. uploaded files to landing

3. in kv, assigned `key vault secrets officer` role to ddeshmukh@ccsglobaltech.com
4. in kv, assigned `key vault secrets officer` role to ADF
5. in ADLS, `storage blob data contributor` role to ADF

6. create ADLS linked service in ADF

7. create datasets for landing csv, landing json, bronze parquet

8. create pipeline




# day 3

1. create access connector for databricks `accessdbw-devankshi-hdp`
resource id - `/subscriptions/e622c8da-9640-4fa9-973f-6f0621566603/resourceGroups/NewBench/providers/Microsoft.Databricks/accessConnectors/access-dbw-devankshi-hdp`

2. in ADLS, assigned `storage blob data contributor` role to access connector

3. in DBX, create credential for ADLS `cred_ADLS_devankshi_hdp`

4. create external location `ext_<container>_devankshi_hdp` for each container (bronze, silver, gold)




# day 4

1. create metadata driven transformation infrastructure by making a config table that dictates how a single notebook can be reused by automation

2. create python modules for repititive transformations



# day 5

1. in ADF, create a master pipeline that invokes PL_landing_to_bronze first, then PL_bronze_to_silver.

2. in PL_bronze_to_silver, invoke a databricks job while sending source parameter along, and let databricks handle the foreach loop for all sources

3. additionally, for incomplete pipelines integrate git in adf

4. also connect github with databricks, move the notebooks to git folder in workspace

5. create 3 params in PL_master: sources, ingestDate, databricksJobId

6. give contributor role to adf in databricks iam access





job id
788810607058202

d5c1468b-2030-4e2d-b00f-a8a22fb31040


todo:
1. fhir transformations (json)
2. any type of transformations left?
3. MERGE the silver transformations
4. DONE: PL_landing_to_bronze conditional file format copy
