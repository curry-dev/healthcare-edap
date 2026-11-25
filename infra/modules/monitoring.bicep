// parameters, supplied by main.bicep
param location string
param workspaceName string
param tags object



resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: workspaceName
  location: location
  tags: tags

  properties: {
    sku: {
      name: 'PerGB2018'
    }

    retentionInDays: 30
  }
}

output workspaceId string = logAnalytics.id
