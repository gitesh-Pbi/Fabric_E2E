import argparse
from azure.identity import AzureCliCredential
from fabric_cicd import FabricWorkspace, publish_all_items

parser = argparse.ArgumentParser()
parser.add_argument("--workspace-id", required=True, help="Target Fabric Workspace GUID")
parser.add_argument("--environment", required=True, help="Value set / environment name (e.g., DEV, TEST, PROD)")
args = parser.parse_args()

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
