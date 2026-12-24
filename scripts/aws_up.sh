#!/usr/bin/env bash
# Create the resources in a real AWS account. Terraform shows the plan and asks.
# Uses the normal AWS sign-in. Bucket names are global, so they get the account id.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../infra/terraform"
: "${ALERT_EMAIL:?set the address for budget alerts}"
account="$(aws sts get-caller-identity --query Account --output text)"
terraform init -input=false
terraform workspace select -or-create aws
terraform apply -var use_localstack=false -var "alert_email=$ALERT_EMAIL" \
  -var "raw_bucket=logwarehouse-raw-$account" -var "curated_bucket=logwarehouse-curated-$account" "$@"
