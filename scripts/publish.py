import argparse
import os
from azure.identity import AzureCliCredential, ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items

parser = argparse.ArgumentParser()
parser.add_argument(
    "--workspace-id",
    required=True,
    help="Target Fabric Workspace GUID",
)
parser.add_argument(
    "--environment",
    required=True,
    help="Value set / environment name (e.g., DEV, Test, Prod)",
)
args = parser.parse_args()

# Use Service Principal in CI/CD when env vars are present; fall back to az login locally
if (
    os.getenv("AZURE_CLIENT_ID")
    and os.getenv("AZURE_CLIENT_SECRET")
    and os.getenv("AZURE_TENANT_ID")
):
    token_credential = ClientSecretCredential(
        tenant_id=os.environ["AZURE_TENANT_ID"],
        client_id=os.environ["AZURE_CLIENT_ID"],
        client_secret=os.environ["AZURE_CLIENT_SECRET"],
    )
else:
    token_credential = AzureCliCredential()

target_workspace = FabricWorkspace(
    workspace_id=args.workspace_id,
    environment=args.environment,
    repository_directory="./fabric_items",
    item_type_in_scope=[
        "VariableLibrary",
        "Lakehouse",
        "Warehouse",
        "Notebook",
        "DataPipeline",
        "SemanticModel",
    ],
    token_credential=token_credential,
)

publish_all_items(target_workspace)