# Runs without an AWS account.
mock_provider "aws" {}

run "local_plan_leaves_out_what_the_emulators_lack" {
  command = plan
  assert {
    condition     = length(aws_kinesis_firehose_delivery_stream.raw) == 0 && length(aws_budgets_budget.monthly) == 0
    error_message = "Firehose and the budget belong to a real account only."
  }
}

run "aws_plan_has_a_budget" {
  command = plan
  variables {
    use_localstack = false
    alert_email    = "alerts@example.com"
  }
  assert {
    condition     = aws_budgets_budget.monthly[0].limit_amount == "10" && length(aws_kinesis_firehose_delivery_stream.raw) == 1
    error_message = "A real account needs the budget and Firehose."
  }
  assert {
    condition     = aws_kinesis_firehose_delivery_stream.raw[0].extended_s3_configuration[0].processing_configuration[0].processors[0].type == "AppendDelimiterToRecord"
    error_message = "Firehose must put each record on its own line."
  }
}

run "aws_needs_an_alert_address" {
  command = plan
  variables {
    use_localstack = false
  }
  expect_failures = [aws_budgets_budget.monthly]
}
