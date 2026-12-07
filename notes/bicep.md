# bicep
bicep is microsoft's declarative infrastructure as code (IaC) language for azure.
instead of manually creating ADLS, ADF, DBX workspace and other resources, you can define them in code and deploy them using azure CLI.

> installations
1. install azure cli `winget install -e --id Microsoft.AzureCLI`
2. restart powershell
3. verify `az --version`
4. install bicep `az bicep install`
5. verify `az bicep version`

> connect to azure subscription
1. `az login`
2. list available subscriptions `az account list --output table`
3. select your subscription `az account set --subscription "<subscription-id>"`
4. verify active subcription `az account show --output table`

> file structure
infra/
    main.bicep - main entry point that coordinates deployment
    main.bicepparam - environment specific parameter values
    modules/
        storage.bicep - adls containers
        datafactory.bicep - adf
        keyvault.bicep - key vault
        monitoring.bicep- log analytics workspace



> deploy

0. set password securely in terminal env
```powershell
$securePassword = Read-Host "Enter Synapse SQL admin password" -AsSecureString

$env:HDP_SQL_PASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
```

1. check azure resource providers
```bash
az provider show `
  --namespace Microsoft.Synapse `
  --query registrationState `
  --output tsv
```
>>> should return 'Registered'. if not, register them with:
```bash
az provider register --namespace Microsoft.Synapse
```

2. compile the bicep template
```bash
az bicep build --file infra/main.bicep
```

3. validate 
```bash
az deployment group validate `
  --resource-group "NewBench" `
  --parameters infra/main.bicepparam
```

4. preview changes with what-if
```bash
az deployment group what-if `
  --resource-group "NewBench" `
  --parameters infra/main.bicepparam `
  --mode Incremental
```

5. deploy 
```bash
az deployment group create `
  --name devankshi-hdp-infrastructure `
  --resource-group "NewBench" `
  --parameters infra/main.bicepparam `
  --mode Incremental
```

6. verify resources
```bash
az resource list `
  --resource-group "NewBench" `
  --tag owner=devankshi `
  --output table

# or

az resource list `
  --resource-group "NewBench" `
  --query "[?tags.owner=='devankshi'].{Name:name, Type:type, Location:location}" `
  --output table
```

7. remove password from terminal env
```bash
Remove-Item Env:HDP_SQL_PASSWORD
Remove-Variable securePassword
```

