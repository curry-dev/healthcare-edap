using './main.bicep'

param location = 'westus2'
param environment = 'dev'
param projectName = 'devankshi-hdp'
param owner = 'devankshi'

param storageAccountName = 'adlsdevankshihdp'
param dataFactoryName = 'adf-devankshi-hdp'
param keyVaultName = 'kv-devankshi-hdp'
param workspaceName = 'law-devankshi-hdp'

// Databricks
param databricksWorkspaceName = 'dbw-devankshi-hdp'
param databricksManagedRgName = 'rg-devankshi-hdp-dbw-managed'

// Synapse
param synapseWorkspaceName = 'syn-devankshi-hdp'
param synapseManagedRgName = 'rg-devankshi-hdp-syn-managed'

param sqlAdministratorLogin = 'hdpsqladmin'
param sqlAdministratorPassword = readEnvironmentVariable('HDP_SQL_PASSWORD')
