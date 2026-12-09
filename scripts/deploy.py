import os
from azure.identity import ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items

# Log in as the service principal (values come from GitHub secrets)
cred = ClientSecretCredential(
    tenant_id=os.environ["AZURE_TENANT_ID"],
    client_id=os.environ["AZURE_CLIENT_ID"],
    client_secret=os.environ["AZURE_CLIENT_SECRET"],
)

# Target: the Prd workspace, source: the Fabric items in the repo
ws = FabricWorkspace(
    workspace_id=os.environ["PRD_WORKSPACE_ID"],
    environment="PRD",
    repository_directory="./fabric",
    item_type_in_scope=["Lakehouse", "Notebook", "DataPipeline"],
    token_credential=cred,
)

publish_all_items(ws)            # create or update items in Prd
unpublish_all_orphan_items(ws)   # delete Prd items that were removed from Git
