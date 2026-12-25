# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v3.14.0 - 2026-12-25

- :rocket: Make requests through the `@tak-ps/etl` `fetch`, which checks every redirect and applies a request timeout
- :bug: Encode `ShareId` when it is placed in a request path
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v3.13.0

- :arrow_up: Update Core Dependencies

### v3.12.0 - 2026-11-17

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v3.11.0

- :arrow_up: Update Core Dependencies

### v3.10.0

- :arrow_up: Update Core Dependencies

### v3.9.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v3.8.0

- :arrow_up: Update Core Dependencies

### v3.7.0

- :arrow_up: Update Core Dependencies

### v3.6.0

- :arrow_up: Update Core Dependencies

### v3.5.0

- :arrow_up: Update Core Dependencies

### v3.4.0

- :arrow_up: Update Core Dependencies

### v3.3.0

- :arrow_up: Update Core Dependencies

### v3.2.0

- :arrow_up: Update Core Deps

### v3.1.0

- :arrow_up: Update Core Deps

### v3.0.1

- :bug: Fix Build Error

### v3.0.0

- :tada: Update to `CloudTAK@v6`

### v2.8.0

- :tada: Add Capabilities API

### v2.7.0

- :rocket: Update to latest ETL Base Version

### v2.6.0

- :rocket: Handle XML Error Messages

### v2.5.1

- :bug: Update Share type

### v2.5.0

- :arrow_up: Update all core deps
- :tada: Add `Password` support and drop callsign as multiple devices can exist on a single account

### v2.4.3

- :arrow_up: Remove legacy ESLint Config file

### v2.4.2

- :arrow_up: Schema method shouldn't be static

### v2.4.1

- :arrow_up: Update to use helpers and metadata

### v2.4.0

- :rocket: Update to use helpers and metadata

### v2.3.1

- :bug: Fix Build

### v2.3.0

- :rocket: Add support for config defined DateTime

### v2.2.0

- :rocket: Continue to work on auto-timezone 

### v2.1.1

- :rocket: Fix `date-time` format

### v2.1.0

- :rocket: Add initial support for timezone overrides

### v2.0.1

- :arrow_up: Update Core Deps

### v2.0.0

- :rocket: Update to latest token format

### v1.3.0

- :tada: Add `dateTime` field to schema and returned results

### v1.2.1

- :bug: Add Time parsing

### v1.2.0

- :rocket: Only look at messages within the last 30 minutes

### v1.1.1

- :bug: Syntax Bug

### v1.1.0

- :tada: Improve Schema output and fix CallSign Bug

### v1.0.3

- :bug: Improved Callsign & ID

### v1.0.2

- :bug: Remove Debug Code

### v1.0.1

- :bug: Fallback to MessangerId if CallSign is not set

### v1.0.0

- :tada: Initial Commit
