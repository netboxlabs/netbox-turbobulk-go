# Security Policy

## Reporting a vulnerability

Please report suspected vulnerabilities in this client privately to
**security@netboxlabs.com**. Include the client version, a description of the
issue and, where possible, a minimal reproduction. We acknowledge reports
within two business days and keep you informed as we work on a fix.

Please do not open public GitHub issues for security problems.

## Scope

This repository contains the Go client only. Issues in the TurboBulk server
plugin or in NetBox itself should be reported through the same address; they
are handled by the respective teams.

## What the client does with your credentials

- The API token is sent only to the configured NetBox base URL, in the
  `Authorization` header, over the scheme you configure. Use HTTPS.
- Download redirects to object storage (S3, GCS, Azure) are followed **without**
  the token; presigned URLs carry their own credentials.
- `Client.String()` and the logger redact the token.
- `WithInsecureSkipVerify` disables TLS verification and is intended for local
  development only.

## Supported versions

Security fixes are released for the latest minor version.
