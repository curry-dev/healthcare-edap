// parameters, supplied by main.bicep
param location string
param storageAccountName string
param tags object



// resource declaration
resource storageAccount 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  tags: tags

  sku: {
    name: 'Standard_LRS'            // low cost, locally redundant storage
  }

  kind: 'StorageV2'                 // general purpose storage account

  properties: {
    isHnsEnabled: true              // hierarchical namespace
    accessTier: 'Cold'              // frequency of accessed data
    supportsHttpsTrafficOnly: true  // encrypts data in transit using HTTPS
    minimumTlsVersion: 'TLS1_2'     // ?
    allowBlobPublicAccess: false    // prevent anonymous blob access
    allowSharedKeyAccess: false     // storage account key authentication
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storageAccount
  name: 'default'
}

var containerNames = [
  'landing'
  'bronze'
  'silver'
  'gold'
  'synapse'
]

resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [
  for containerName in containerNames: {
    parent: blobService
    name: containerName
    properties: {
      publicAccess: 'None'
    }
  }
]

output storageAccountId string = storageAccount.id
output storageAccountName string = storageAccount.name
