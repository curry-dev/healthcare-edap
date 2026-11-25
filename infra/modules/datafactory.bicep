// parameters, supplied by main.bicep
param location string
param dataFactoryName string
param tags object



resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  tags: tags

  identity: {
    type: 'SystemAssigned'    // creates a managed identity for ADF in microsoft entra id
  }
  // TODO: grant this identity permission to access ADLS

  properties: {}
}

output dataFactoryId string = dataFactory.id
output principalId string = dataFactory.identity.principalId
