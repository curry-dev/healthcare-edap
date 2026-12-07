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

5. 
