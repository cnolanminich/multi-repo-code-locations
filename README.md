# Multi-Repository Code Locations in Dagster+

**Title**: "Setting up two code locations from separate git repositories in Dagster+"
**Category**: cloud
**Priority**: Medium
**Customer Tier**: Enterprise

## Problem Description

This reproduction demonstrates how to set up two separate code locations in Dagster+ where each code location resides in its own git repository. This is a common pattern for organizations that want to:

1. Separate different teams' Dagster code into different repositories
2. Maintain independent deployment cycles for different parts of their data platform
3. Implement different access controls and permissions per repository

## Project Structure

This reproduction simulates two separate git repositories:

```
multi-repo-code-locations/
├── README.md                           # This documentation
├── repo-analytics/                     # First repository (Analytics Team)
│   ├── dagster_cloud.yaml            # Dagster+ deployment configuration
│   ├── pyproject.toml                 # Project dependencies
│   ├── src/analytics/                 # Main package
│   │   ├── __init__.py
│   │   └── definitions.py             # Dagster definitions entry point
│   └── assets/                        # Analytics assets
│       ├── __init__.py
│       ├── raw_data.py               # Raw data ingestion assets
│       └── analytics_models.py       # Analytics transformation assets
├── repo-ml/                           # Second repository (ML Team)
│   ├── dagster_cloud.yaml            # Dagster+ deployment configuration
│   ├── pyproject.toml                 # Project dependencies
│   ├── src/ml_platform/              # Main package
│   │   ├── __init__.py
│   │   └── definitions.py             # Dagster definitions entry point
│   └── models/                        # ML assets
│       ├── __init__.py
│       ├── features.py               # Feature engineering assets
│       └── training.py               # Model training assets
└── deployment/                        # Deployment configuration examples
    ├── branch_deployment.yaml         # Branch deployment example
    └── production_deployment.yaml     # Production deployment example
```

## Repository Configurations

### Repository 1: Analytics Team (repo-analytics/)

This repository contains assets for data ingestion and analytics:
- Raw data ingestion from various sources
- Data transformation and cleaning
- Analytics models and reports

**Code Location Name**: `analytics-team`
**Git Repository**: `https://github.com/your-org/dagster-analytics.git`

### Repository 2: ML Platform Team (repo-ml/)

This repository contains machine learning assets:
- Feature engineering pipelines
- Model training and validation
- Model deployment assets

**Code Location Name**: `ml-platform`
**Git Repository**: `https://github.com/your-org/dagster-ml-platform.git`

## How to Test Locally

### Setup Analytics Repository
```bash
cd /Users/christian/code/knowledge-repo/examples/reproductions/multi-repo-code-locations/repo-analytics
uv pip install -e .

# Test analytics code location
uv run dagster dev -m analytics.definitions
```

### Setup ML Repository
```bash
cd /Users/christian/code/knowledge-repo/examples/reproductions/multi-repo-code-locations/repo-ml
uv pip install -e .

# Test ML code location
uv run dagster dev -m ml_platform.definitions
```

### Combined Local Testing (Recommended)

To test both code locations together in a single Dagster instance (simulating Dagster+ behavior):

```bash
# Option 1: Use the setup script
./setup_workspace.sh

# Then start the webserver
source .venv/bin/activate
DAGSTER_WORKSPACE_YAML=workspace.yaml dagster-webserver
```

### Alternative: Separate Testing
You can also run both repositories in separate terminals with different ports:

```bash
# Terminal 1 - Analytics
cd repo-analytics && uv run dagster-webserver -p 3000 -m analytics.definitions

# Terminal 2 - ML Platform  
cd repo-ml && uv run dagster-webserver -p 3001 -m ml_platform.definitions
```

**Note:** The workspace approach is recommended as it better simulates the Dagster+ environment where both code locations exist in the same instance.

## Dagster+ Deployment

### Prerequisites
1. Dagster+ organization set up
2. GitHub repositories created for each code location
3. Dagster+ GitHub App installed and configured
4. Agent running in your infrastructure (optional for Serverless)

### Step 1: Repository Setup

For each repository:

1. **Create separate git repositories**:
   ```bash
   # Analytics repository
   git init dagster-analytics
   cd dagster-analytics
   # Copy contents of repo-analytics/
   
   # ML repository  
   git init dagster-ml-platform
   cd dagster-ml-platform
   # Copy contents of repo-ml/
   ```

2. **Configure dagster_cloud.yaml in each repository**:
   Each repository needs its own `dagster_cloud.yaml` file at the root.

### Step 2: Code Location Configuration

In your Dagster+ organization settings:

1. **Add Analytics Code Location**:
   - Repository: `https://github.com/your-org/dagster-analytics.git`
   - Code Location Name: `analytics-team`
   - Python File: `analytics/definitions.py`

2. **Add ML Platform Code Location**:
   - Repository: `https://github.com/your-org/dagster-ml-platform.git` 
   - Code Location Name: `ml-platform`
   - Python File: `ml_platform/definitions.py`

### Step 3: Deployment

Each repository can be deployed independently:

```bash
# Deploy analytics code location
cd dagster-analytics
git add . && git commit -m "Deploy analytics assets"
git push origin main

# Deploy ML code location
cd dagster-ml-platform
git add . && git commit -m "Deploy ML assets"
git push origin main
```

## Cross-Repository Dependencies

This reproduction demonstrates how assets in one code location can depend on assets from another code location in separate repositories:

### Current Cross-Repository Dependencies

**ML Platform → Analytics Dependencies:**
- `customer_features` depends on `customer_order_summary` (from analytics repo)
- `product_features` depends on `product_performance` (from analytics repo)

### Implementation Pattern

In the ML repository, external assets are defined as `SourceAsset` objects:

```python
# In repo-ml/models/features.py
from dagster import asset, AssetIn, SourceAsset

# Define external assets from analytics repository
customer_order_summary = SourceAsset(
    key="customer_order_summary",
    description="Customer order summary from analytics team (repo-analytics)",
)

@asset(
    ins={"customer_order_summary": AssetIn(key="customer_order_summary")},
    group_name="ml_features"
)
def customer_features(customer_order_summary: pd.DataFrame) -> pd.DataFrame:
    """Features for customer behavior prediction models."""
    # Process data from analytics team for ML use cases
    return process_for_ml(customer_order_summary)
```

### Key Requirements for Cross-Repository Dependencies

1. **Asset Key Matching**: Asset keys must match exactly between repositories
2. **SourceAsset Definition**: External assets must be defined as `SourceAsset` in dependent repository  
3. **Definitions Registration**: SourceAssets must be included in the `Definitions` object
4. **Shared Storage**: Both repositories use the same I/O manager configuration for asset storage
5. **Data Availability**: Assets from one repository must be materialized before dependent assets in another repository can run

### Local Testing with Cross-Repository Dependencies

For local testing, both repositories are configured with a shared `FilesystemIOManager`:

```python
# Both repositories use this configuration in definitions.py
resources={
    "io_manager": dg.FilesystemIOManager(base_dir="/tmp/dagster_shared_assets"),
}
```

**To test cross-repository execution:**
1. Start the workspace: `DAGSTER_WORKSPACE_YAML=workspace.yaml dagster-webserver`
2. In the UI, materialize analytics assets first (e.g., `customer_order_summary`)
3. Then materialize ML assets that depend on them (e.g., `customer_features`)
4. The UI will show the full asset lineage across both code locations

## Branch Deployments

Each repository can have its own branch deployment strategy:

```yaml
# In dagster_cloud.yaml
locations:
  - location_name: analytics-team
    code_source:
      python_file: analytics/definitions.py
    build:
      directory: .
      registry: your-registry.amazonaws.com/analytics
```

## Best Practices

1. **Independent Deployment**: Each repository can be deployed independently
2. **Clear Ownership**: Each team owns and maintains their repository
3. **Shared Dependencies**: Use shared Python packages for common utilities
4. **Asset Naming**: Use clear prefixes to avoid naming conflicts
5. **Documentation**: Maintain clear documentation of asset dependencies across code locations
6. **Testing**: Test cross-code-location dependencies in staging environments

## Troubleshooting

### Common Issues

1. **Asset Key Conflicts**: Ensure unique asset names across code locations
2. **Dependency Resolution**: External asset references must match exact asset keys
3. **Permission Issues**: Ensure proper GitHub access for Dagster+ app
4. **Build Failures**: Check dagster_cloud.yaml configuration and dependency installation

### Validation Commands

```bash
# Validate code location configuration
uv run dagster definitions validate

# List all assets
uv run dagster asset list

# Check for dependency issues
uv run dagster asset show-deps --show-upstream --show-downstream ASSET_NAME
```

## Customer Context

This pattern is ideal for:
- **Multi-team organizations** with different deployment requirements
- **Microservice architectures** where data assets are distributed
- **Organizations with strict access controls** requiring repository-level permissions
- **Teams with different development cycles** and release schedules