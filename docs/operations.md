# Operations

## Open or Close Registration

Set the repository variable `REGISTRATION_ENABLED` under **Settings > Secrets and variables > Actions > Variables**:

- `false` disables the Cloud Run API with manual scaling to zero and pauses the outbox scheduler.
- `true` restores API autoscaling and resumes the scheduler. An unset variable defaults to `true`.

After changing the variable, run **Actions > Apply Terraform > Run workflow** on `main`.

Close registration when there is no processing backlog. The functions remain deployed so existing events can finish; Firestore, uploads, secrets, domain mapping, and container images are retained. The website stays available, but API requests fail while registration is disabled.

For local Terraform runs, pass `-var='registration_enabled=false'` or set `TF_VAR_registration_enabled=false`.
