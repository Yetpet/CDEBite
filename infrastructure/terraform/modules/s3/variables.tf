
variable "bucket_name" {
  description = "Globally unique name for the S3 data lake bucket"
  type        = string
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}
