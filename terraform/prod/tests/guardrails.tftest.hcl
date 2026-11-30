mock_provider "google" {}

variables {
  project_id       = "fixture-project"
  credentials_file = "tests/provisioner.fixture.json"
  bucket_name      = "runcolab-offline-fixture"
}

run "dedicated_key" {
  command = plan
}

run "reject_user_key_alias" {
  command = plan
  variables {
    credentials_file = "tests/alias.fixture.json"
  }
  expect_failures = [var.project_id]
}

run "reject_wrong_project" {
  command = plan
  variables {
    project_id = "other-project"
  }
  expect_failures = [var.project_id]
}

run "reject_wrong_principal" {
  command = plan
  variables {
    expected_client_email = "worker@fixture-project.iam.gserviceaccount.com"
  }
  expect_failures = [var.project_id]
}

run "reject_invalid_retention" {
  command = plan
  variables {
    hot_ttl_days     = 1.5
    staging_ttl_days = 2.5
    drain_ttl_days   = 0
  }
  expect_failures = [var.hot_ttl_days, var.staging_ttl_days, var.drain_ttl_days]
}
