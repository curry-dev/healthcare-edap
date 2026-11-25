# nomenclature
1. resource group: `NewBench`
2. data lake:
3. data factory: 
4. databricks:
5. synapse:
6. key vault:
7. entra id:
8. 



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

