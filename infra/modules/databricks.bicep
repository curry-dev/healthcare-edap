// parameters, supplied by main.bicep
param location string
param databricksWorkspaceName string
param managedResourceGroupName string
param tags object

resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: databricksWorkspaceName
  location: location
  tags: tags

  sku: {
    name: 'premium'
  }

  properties: {
    managedResourceGroupId: subscriptionResourceId(
      'Microsoft.Resources/resourceGroups',
      managedResourceGroupName
    )

    parameters: {
      enableNoPublicIp: {
        value: true
      }
    }
  }
}

output workspaceId string = databricks.id
output workspaceName string = databricks.name
output workspaceUrl string = databricks.properties.workspaceUrl
