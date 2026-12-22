# Changelog

## 0.0.3 (Unreleased)
  * Resume eligible interrupted FULL_TABLE streams from page checkpoints, with source safety checks and full-load fallback.

## 0.0.2
  * Add SSRF protection by rejecting ServiceNow instance hostnames longer than the DNS 63-character label limit before building API URLs.[#10](https://github.com/singer-io/tap-servicenow/pull/10)

## 0.0.1
  * Initial commit
