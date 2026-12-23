import argparse
import os
from pathlib import Path

from azure.identity import AzureCliCredential, ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items


def get_credential():
    """Use Service Principal in CI/CD, fallback to Azure CLI locally."""
    tenant_id = os.environ.get("AZURE_TENANT_ID")
    client_id = os.environ.get("AZURE_CLIENT_ID")
    client_secret = os.environ.get("AZURE_CLIENT_SECRET")

    if tenant_id and client_id and client_secret:
        print("Using ClientSecretCredential (Service Principal)")
        return ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
        )

    print("Using AzureCliCredential (local development)")
    return AzureCliCredential()


def main():
    parser = argparse.ArgumentParser(description="Deploy Microsoft Fabric items using fabric-cicd.")
    parser.add_argument(
        "--workspace-id",
        required=True,
        help="Target Microsoft Fabric Workspace GUID.",
    )
    parser.add_argument(
        "--environment",
        required=True,
        help="Environment name (must match Variable Library value set and parameter.yml, e.g., Test or Prod).",
    )
    parser.add_argument(
        "--repository-directory",
        default=str(Path(__file__).resolve().parent.parent / "fabric_items"),
        help="Path to the folder containing Fabric items.",
    )
    parser.add_argument(
        "--unpublish-orphans",
        action="store_true",
        help="Optionally unpublish orphan items in the target workspace that are no longer in Git.",
    )
    args = parser.parse_args()

    # Adjust this list to match the exact item types in your fabric_items/ folder
    item_type_in_scope = [
        "VariableLibrary",
        "Lakehouse",
        "Notebook",
        "DataPipeline",
    ]

    credential = get_credential()

    target_workspace = FabricWorkspace(
        workspace_id=args.workspace_id,
        environment=args.environment,
        repository_directory=args.repository_directory,
        item_type_in_scope=item_type_in_scope,
        token_credential=credential,
    )

    print(f"Publishing items from '{args.repository_directory}' to workspace '{args.workspace_id}' ({args.environment})...")
    publish_all_items(target_workspace)

    if args.unpublish_orphans:
        print("Unpublishing orphan items...")
        unpublish_all_orphan_items(target_workspace)

    print(f"Deployment to {args.environment} completed successfully.")


if __name__ == "__main__":
    main()