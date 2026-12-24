#!/usr/bin/env bash
# Delete everything scripts/aws_up.sh created, including the data in the buckets.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../infra/terraform"
terraform workspace select aws
terraform destroy -var use_localstack=false -var alert_email=unused@example.com "$@"
left="$(terraform state list | wc -l | tr -d ' ')"
echo "resources left in the Terraform state: $left"
[ "$left" -eq 0 ]
