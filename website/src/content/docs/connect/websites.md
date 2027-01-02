---
title: Websites
description: "Serve a web app from the API address, or allow a website on another address (CORS)."
---

## Static files

Serve a web app from the same address as its API, so it needs no CORS. Name its build folder in the
deploy crate:

```rust
Environments::new().assets("web/dist")
```

`rondine build` and `rondine up` put the files in the release, next to the program that goes with
them. Run the web app's own build first (`npm run build`). `rondine start` serves the folder too.

- Endpoints come first, so give them a common prefix such as `/api`.
- A page the folder doesn't have shows `index.html`, for apps that do their own routing. If there is
  a `404.html`, that is shown instead. Scripts that call a wrong API path still get a 404.
- Files with a hash in their name (`index-BX3k9aZ1.js`) are cached for a year; for all others the
  browser asks whether they changed.
- Files of earlier versions stay available, so a tab that is still open keeps working.
- Everyone can read the files. Hidden ones (`.env`) are left out, and one file can have up to 6 MB.

The app itself sends the files, from a private bucket, uncompressed except on Cloudflare.

The folder is a path from the workspace root. Put endpoints under `/api`: they win over files. The bucket name
`web-assets` is reserved.

## Websites on another address (CORS)

If a website on another address calls the API, list it per environment in the deploy crate:

```rust
Env::new().allow_origins(["https://app.acme.com"])
```

Give scheme, host and port only, with no trailing `/`. `"*"` allows every website. Preflights, error responses and
presigned URLs are covered: don't write `OPTIONS` endpoints or CORS headers. Cookies aren't sent across websites; use an
`Authorization` header.
