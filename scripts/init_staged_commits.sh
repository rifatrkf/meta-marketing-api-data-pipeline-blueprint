#!/usr/bin/env bash
# ==============================================================================
# Natural Ordered Git Commit History Generator
# ==============================================================================
# Initializes a Git repository with a chronological, natural commit sequence
# mirroring production software and analytics engineering workflows:
# 1. Base project scaffolding & environment config
# 2. Creative & campaign naming convention taxonomy
# 3. Functional Extract layer (HTTP retry client, Meta Async Report, Normalizer)
# 4. Functional Load & EL orchestrator (GCS Data Lake & BigQuery Raw Loader)
# 5. Layered dbt project (raw -> staging -> intermediate -> marts)
# 6. Architecture documentation & quickstart guide
# ==============================================================================

set -euo pipefail

# Clean any stray Windows Zone.Identifier metadata files before staging
find . -type f -name "*:Zone.Identifier" -exec rm -f {} + 2>/dev/null || true

if [ -d ".git" ]; then
  echo "A .git directory already exists. Remove it first (`rm -rf .git`) to regenerate commit history."
  exit 1
fi

git init
git branch -M main

# Commit 1: Base project scaffolding
git add .gitignore .env.example requirements.txt
git commit -m "chore: initialize project scaffolding, gitignore, and environment template"

# Commit 2: Creative & campaign naming taxonomy
git add config/naming_convention_schema.yml
git commit -m "feat(config): define creative and campaign naming convention schema"

# Commit 3: Functional Extract layer (Meta Async Report API)
git add src/__init__.py src/extract/
git commit -m "feat(extract): add functional Meta Async Report API client with backoff and normalizer"

# Commit 4: Functional Load layer & EL pipeline runner
git add src/load/ src/pipeline/
git commit -m "feat(load): add functional GCS and BigQuery raw loaders with EL pipeline runner"

# Commit 5: dbt multi-layer transformation models (raw -> staging -> intermediate -> marts)
git add dbt/
git commit -m "feat(dbt): implement raw, staging, intermediate, and mart creative funnel models"

# Commit 6: Documentation & architecture blueprint
git add README.md scripts/init_staged_commits.sh docs/
git commit -m "docs: add architecture overview, T-1 cadence rationale, and local simulation guide"

echo ""
echo "Done! Natural commit history created:"
git log --oneline --graph
