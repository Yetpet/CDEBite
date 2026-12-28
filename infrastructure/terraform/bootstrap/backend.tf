terraform {
  backend "s3" {
    bucket       = "cdebite-tfstate-6163"
    key          = "bootstrap/terraform.tfstate"
    region       = "eu-west-1"
    profile      = "terraform"
    encrypt      = true
    use_lockfile = true
  }
}