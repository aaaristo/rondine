---
title: AWS
description: "Deploy to AWS: Lambda, DynamoDB, S3, SQS and more."
---

## What runs where

| You declare | AWS service |
|---|---|
| Endpoints | Lambda, with a function URL |
| Documents, change feed | DynamoDB, with streams |
| Files | S3 |
| Queues | SQS |
| Cron | EventBridge Scheduler |
| Secrets | Secrets Manager |
| Fan-out | Lambda, invoking itself |
| Long jobs | ECS on Fargate |

## Target

```rust
aws::target("aws-eu").account("123456789012").region("eu-west-1")
```

The account is required: every command checks that you are signed in to it.

| Setting | Meaning |
|---|---|
| `.profile(name)` | Deploy with this profile from `~/.aws/config` |
| `.sso(start_url, role)` | Sign in through IAM Identity Center |
| `.suffix(s)` | Appended to generated resource names |
| `.role_arn(arn)` | Run functions as this existing IAM role |
| `.vpc(..)` | Run in an existing VPC |
| `.keep_logs(30.days())` | How long CloudWatch keeps the logs; 7 days otherwise |
| `.secret_ref(name, secret)` | Use an existing Secrets Manager secret |
| `.bind::<Bucket>(..)`, `.bind_table::<Entity>(..)` | Use an existing S3 bucket or DynamoDB table |

## Sign in and deploy

You need the AWS CLI. The app is compiled for arm64 on your computer, [without Docker](/look-up/how-it-works/#building-for-linux).

```sh
rondine login test
rondine preview test
rondine up test
```

## Good to know

- **New accounts run only 10 functions at once.** That leaves nothing for `max_instances` or `always_on`, and large
  [fan-outs](/build/fan-out/) take turns. Ask for more "Concurrent executions" of Lambda in Service Quotas first.
  `rondine preview` checks it.
- `max_instances` reserves them for this app, and AWS refuses if too few remain for other functions.
- **Domains:** ACM refuses a certificate to credentials from `aws login`, even for an administrator. Use a profile with a
  role that you assume. See [domains](/run/domains/).
- **Email** is sent with Amazon SES. **Models** can run on Amazon Bedrock without a key.
- **Long jobs** run in the default VPC of the region, with a public address for requests to the internet and no open
  ports. Their containers are arm64.
