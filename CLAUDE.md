# CLAUDE.md

The conventions every homelab repository follows are in `homelab-conventions`, a private repository. The review
workflow checks it out into `.homelab-conventions/`, and these imports load it there; locally, the homelab
workspace's `CLAUDE.md` imports the same files.

@.homelab-conventions/CONVENTIONS.md
@.homelab-conventions/REVIEW.md

What follows is specific to this repository.

## What the toolkit is

Shared Scala 3 + ZIO libraries, published to GitHub Packages as `com.andremeira.homelab`: `homelab-common` (the
ports, the error hierarchy, and everything that needs no third-party library) and one artifact per adapter
(`postgres`, `nats`, `auth`, `telemetry`, `llm`, `llm-*`). `incubator` is never published.

## What a change must keep true

- **Its public surface is other repositories' API.** A changed signature, a renamed type or a moved package breaks
  every consumer on its next upgrade: say so in the PR, as a breaking change the next release notes must list.
- **Module boundaries.** An adapter depends on `common`, and an LLM provider adapter on `llm` (its port module) too,
  never on another adapter, so depending on one never drags in another's dependencies; a port goes to `common` only
  when it needs no third-party library
  ([`docs/architecture/module-boundaries.md`](docs/architecture/module-boundaries.md)).
- **Ports are the canonical Scaladoc shape.** `common/store/KeyValueStore.scala` and `common/data/Batch.scala` are
  what the conventions point to: a new or changed port documents its role and every method in full.
- **The ports' contracts are in `docs/architecture/`** (messaging, mailbox, processing, shutdown, auth, LLM
  adapters). A change to a port's behaviour updates its page; an adapter that behaves differently from the port's
  documented contract is a correctness finding.
