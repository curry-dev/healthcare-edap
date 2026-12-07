// parameters, supplied by main.bicep
param location string
param synapseWorkspaceName string
param storageAccountName string
param managedResourceGroupName string
param sqlAdministratorLogin string

@secure()
param sqlAdministratorPassword string

param tags object

resource synapse 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: synapseWorkspaceName
  location: location
  tags: tags

  identity: {
    type: 'SystemAssigned'
  }

  properties: {
    defaultDataLakeStorage: {
      accountUrl: 'https://${storageAccountName}.dfs.core.windows.net'
      filesystem: 'synapse'
    }

    managedResourceGroupName: managedResourceGroupName

    sqlAdministratorLogin: sqlAdministratorLogin
    sqlAdministratorLoginPassword: sqlAdministratorPassword

    publicNetworkAccess: 'Enabled'
  }
}

output workspaceId string = synapse.id
output workspaceName string = synapse.name
output principalId string = synapse.identity.principalId
output serverlessSqlEndpoint string = synapse.properties.connectivityEndpoints.sqlOnDemand
