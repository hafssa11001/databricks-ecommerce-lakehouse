resource "azurerm_resource_group" "rg" {
  name     = "rg-lakehouse-ecommerce"
  location = var.location        #Région autorisée pour les comptes étudiants
}

resource "azurerm_eventhub_namespace" "eh" {
  name                = "eh-lakehouse-sajia-2026" # Nom unique dans Azure
  resource_group_name = azurerm_resource_group.rg.name
  location            = var.location
  sku                 = "Standard"        # le moins cher (~10 $/mois max) si on met bacis, mais tandard pour faire functionner kafka
  capacity            = 1              # 1 unité de traitement, ça suffit largement
}



resource "azurerm_eventhub" "clickstream" {
  name                = "clickstream"
  namespace_name      = azurerm_eventhub_namespace.eh.name
  resource_group_name = azurerm_resource_group.rg.name
  partition_count     = 2              # 2 plutôt que 1 : même coût en Basic, permet
                                        # de démontrer la lecture parallèle Spark
  message_retention   = 1              # 1 jour de rétention = coût minimal
}

output "eventhub_name" {
  value = azurerm_eventhub.clickstream.name
}

output "eventhub_namespace" {
  value = azurerm_eventhub_namespace.eh.name
}

output "eventhub_connection_string" {
  value     = azurerm_eventhub_namespace.eh.default_primary_connection_string
  sensitive = true
}