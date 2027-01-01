---
title: Azure
description: "Deploy to Azure: Functions, Cosmos DB, Blob Storage and more."
---

## What runs where

| You declare | Azure service |
|---|---|
| Endpoints | Functions (Flex Consumption) |
| Documents, change feed | Cosmos DB |
| Files | Blob Storage |
| Queues | Storage Queues |
| Cron | timer triggers |
| Secrets | Key Vault |
| Fan-out | requests to itself |
| Long jobs | Container Apps jobs |

## Target

```rust
azure::target("azure-eu").subscription("00000000-0000-0000-0000-000000000000").region("westeurope")
```

The subscription is required. Each app, environment and target has a resource group of its own.

| Setting | Meaning |
|---|---|
| `.tenant(t)` | The Entra ID tenant to sign in to |
| `.resource_group(name)` | The name of the resource group |
| `.app_registration(name)` | Protect a [private app](/build/calling-apps/) with Entra ID instead of function keys |
| `.application_insights(id)`, `.no_logs()` | Where logs go |
| `.keep_logs(30.days())` | How long logs are kept, 4 to 730 days; 7 otherwise |
| `.network(..)` | Use an existing subnet, and private endpoints |
| `.identity(..)` | Use an existing user-assigned managed identity |
| `.secret_ref(name, secret)` | Use an existing Key Vault secret |
| `.bind::<Bucket>(..)`, `.bind_table::<Entity>(..)` | Use an existing storage container or Cosmos DB container |

## Sign in and deploy

You need the Azure CLI (`az`). The app is compiled for amd64 on your computer, [without Docker](/look-up/how-it-works/#building-for-linux).

```sh
rondine login test
rondine preview test
rondine up test
```

## Good to know

- `.memory_mb(..)` is 512, 2048 or 4096.
- `rondine secret set` needs the first `rondine up` for the secret of a token exchange.
- **Logs** go to an Application Insights resource that `rondine up` creates; you pay for the amount of logs.
- **Domains:** only subdomains. See [domains](/run/domains/).
- **Production:** continuous backups can't be turned off again.
- **Long jobs:** the registry for the image costs a few dollars a month, also while no job runs. The first deployment with
  jobs takes some minutes longer.
- **Fan-out:** in the first minutes after the first deployment, pieces can wait until new permissions work.
- **Models** in Microsoft Foundry or Azure OpenAI need no key. **Email** is sent with Cloudflare Email Sending.
