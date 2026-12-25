#!/usr/bin/env bash
# Delete everything scripts/aws_up.sh created, including the data in the buckets.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../infra/terraform"
# The alarms are made by the Python code, so Terraform does not know them.
aws cloudwatch delete-alarms --alarm-names logwarehouse-freshness logwarehouse-rowcount-floor \
  logwarehouse-rowcount-drop logwarehouse-error-rate logwarehouse-quarantine-rate
terraform workspace select aws
terraform destroy -var use_localstack=false -var alert_email=unused@example.com "$@"
left="$(terraform state list | wc -l | tr -d ' ')"
echo "resources left in the Terraform state: $left"
[ "$left" -eq 0 ]
