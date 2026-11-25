targetScope = 'resourceGroup'

param location string = resourceGroup().location

@allowed([
  'dev'
  'qa'
  'prod'
])
param environment string = 'dev'

param projectName string = 'hdp'
param owner string

// // uniqueString generates a deterministic suffix based on the resource group id
// var suffix = uniqueString(resourceGroup().id, owner)
param storageAccountName string
param dataFactoryName string
param keyVaultName string
param workspaceName string
param databricksWorkspaceName string
param databricksManagedRgName string

var tags = {
  project: projectName
  environment: environment
  owner: owner
  dataClassification: 'synthetic'
  managedBy: 'bicep'
}

module storage './modules/storage.bicep' = {
  name: 'deploy-storage-${owner}'
  params: {
    location: location
    storageAccountName: storageAccountName
    tags: tags
  }
}

module dataFactory './modules/datafactory.bicep' = {
  name: 'deploy-datafactory-${owner}'
  params: {
    location: location
    dataFactoryName: dataFactoryName
    tags: tags
  }
}

module keyVault './modules/keyvault.bicep' = {
  name: 'deploy-keyvault-${owner}'
  params: {
    location: location
    keyVaultName: keyVaultName
    tags: tags
  }
}

module databricks './modules/databricks.bicep' = {
  name: 'deploy-databricks-${owner}'

  params: {
    location: location
    databricksWorkspaceName: databricksWorkspaceName
    managedResourceGroupName: databricksManagedRgName
    tags: tags
  }
}

module monitoring './modules/monitoring.bicep' = {
  name: 'deploy-monitoring-${owner}'
  params: {
    location: location
    workspaceName: workspaceName
    tags: tags
  }
}

output storageName string = storage.outputs.storageAccountName
output adfPrincipalId string = dataFactory.outputs.principalId
output keyVaultUri string = keyVault.outputs.keyVaultUri
output databricksUrl string = databricks.outputs.workspaceUrl
output logAnalyticsId string = monitoring.outputs.workspaceId
