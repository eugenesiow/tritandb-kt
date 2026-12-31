# AWS access for the benchmarks

The benchmarks run on EC2 in `us-east-1` ([benchmark environment](../../wiki/synthesis/benchmark-environment.md)).
Whoever runs them, a person or an agent, uses a CLI profile, `tritandb-bench`, that can do only
what a benchmark campaign needs. No new access keys are created: the profile assumes a role
using your existing credentials.

## What the pieces are

| Piece | What it is | Why |
|---|---|---|
| `tritandb-bench-operator` (role) | What the `tritandb-bench` profile acts as. Trusted by your `cli-admin` user only (`operator-trust.json`). | Your own keys keep full access; the profile gets a narrow subset, and every call shows up in CloudTrail as the role. |
| `operator-policy.json` | The role's permissions. | See below. |
| `tritandb-bench-instance` (role and instance profile) | What the EC2 machines act as: AWS Systems Manager (SSM), plus writing to the results bucket (`instance-policy.json`). | Commands reach the machines through SSM, so no SSH keys and no open inbound ports. |
| `tritandb-bench-<account>` (S3 bucket) | Results, copied off each machine after every run. | Local NVMe is wiped when a machine stops. |

`operator-policy.json`, statement by statement:

- **Region lock:** every read and every create is limited to `us-east-1`.
- **Tags:** a machine, volume, security group or placement group can be created only if it is
  tagged `project=tritandb-bench`. Stopping, terminating and deleting work only on resources
  with that tag. Nothing else in the account can be touched.
- **Instance types:** only the four benchmark types can be launched (an explicit `Deny`).
- **`iam:PassRole`:** machines can be given the `tritandb-bench-instance` role and no other.
  Without this limit, a launch could hand a machine an admin role.
- **SSM:** commands can run only on tagged machines, and only through `AWS-RunShellScript`.
- **S3:** read and write on the results bucket only.
- **Cost:** read-only access to budgets and Cost Explorer, so spend can be checked during a
  campaign.
- **No IAM changes** (apart from the spot service-linked role, created once), no billing
  changes, no other services.

## Set it up (about 2 minutes)

Run these from this folder with your normal (admin) credentials. They work in bash and zsh; keep
the braces in `${A}`, because in zsh `$A:r...` means "remove the extension".

```sh
A=$(aws sts get-caller-identity --query Account --output text)
sub() { sed "s/ACCOUNT_ID/${A}/g" "$1"; }

# 1. The operator role, which the profile assumes (sessions up to 12 hours)
aws iam create-role --role-name tritandb-bench-operator --max-session-duration 43200 \
  --assume-role-policy-document "$(sub operator-trust.json)"
aws iam put-role-policy --role-name tritandb-bench-operator --policy-name tritandb-bench \
  --policy-document "$(sub operator-policy.json)"

# 2. The machines' role: SSM, plus the results bucket
aws iam create-role --role-name tritandb-bench-instance \
  --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam attach-role-policy --role-name tritandb-bench-instance \
  --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam put-role-policy --role-name tritandb-bench-instance --policy-name results \
  --policy-document "$(sub instance-policy.json)"
aws iam create-instance-profile --instance-profile-name tritandb-bench-instance
aws iam add-role-to-instance-profile --instance-profile-name tritandb-bench-instance \
  --role-name tritandb-bench-instance

# 3. The results bucket (new buckets block public access by default)
aws s3api create-bucket --bucket "tritandb-bench-${A}" --region us-east-1

# 4. The profile
aws configure set profile.tritandb-bench.role_arn "arn:aws:iam::${A}:role/tritandb-bench-operator"
aws configure set profile.tritandb-bench.source_profile default
aws configure set profile.tritandb-bench.region us-east-1
```

## Check it

```sh
aws sts get-caller-identity --profile tritandb-bench     # ...:assumed-role/tritandb-bench-operator/...
aws ec2 describe-instances --profile tritandb-bench      # allowed: read-only in us-east-1
aws iam list-users --profile tritandb-bench              # AccessDenied: no IAM
aws ec2 describe-instances --profile tritandb-bench --region eu-west-1   # AccessDenied: other region
```

## Remove it

```sh
aws iam delete-role-policy --role-name tritandb-bench-operator --policy-name tritandb-bench
aws iam delete-role --role-name tritandb-bench-operator
aws iam remove-role-from-instance-profile --instance-profile-name tritandb-bench-instance --role-name tritandb-bench-instance
aws iam delete-instance-profile --instance-profile-name tritandb-bench-instance
aws iam detach-role-policy --role-name tritandb-bench-instance --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam delete-role-policy --role-name tritandb-bench-instance --policy-name results
aws iam delete-role --role-name tritandb-bench-instance
aws s3 rb "s3://tritandb-bench-${A}" --force               # deletes the results too
```

## Spending

- The `tritandb-bench` budget is $25 a month. Budgets only alert, and only once you add an
  alert address (Billing → Budgets → `tritandb-bench` → Alerts).
- Every machine is launched with a shutdown timer and `InstanceInitiatedShutdownBehavior=terminate`,
  so a forgotten machine terminates itself after a fixed number of hours.
- A campaign ends with the teardown in the benchmark environment's §6, and a check that
  nothing tagged `project=tritandb-bench` is still running.

## Scripts

All three use the `tritandb-bench` profile and `us-east-1` by default, and run under bash.

| Script | Does |
|---|---|
| `launch.sh <name> <type> <hours> [spot\|on-demand] [az] [placement-group]` | Launches one tagged Ubuntu 24.04 machine with the instance role, and prints its id. It terminates itself after `<hours>`. `DRY_RUN=1` checks permissions and parameters without launching. |
| `run.sh <instance-id> <script> [timeout]` | Runs a shell script on the machine through SSM, prints the output and returns its exit code. The full output is also saved under `ssm/` in the results bucket. |
| `teardown.sh` | Terminates every tagged machine, cancels spot requests, deletes tagged volumes and placement groups, and fails if anything is left. Results in S3 are kept. |

Smoke test (2026-12-31): a c6gd.2xlarge spot machine in us-east-1d registered with SSM within
seconds. It had its shutdown scheduled one hour out, saw its 441 GB local NVMe, and wrote to the
results bucket through its role. Teardown left nothing running. If a zone has no spot capacity
(`InsufficientInstanceCapacity`), pick another zone.
