# Feature Specification: Shared metadata consistency

## User Scenarios & Testing
### User Story 1 - Restart a replica (P1)
An operator starts a replica during uploads. A local scan missing a blob must leave its shared index and reconstruction intact.
### User Story 2 - Replace a file (P1)
A client commits new content at an existing path. Subsequent reads must never return the previous Xet hash with the new identifier.
### Edge Cases
A listing may include only a path. Empty files have a valid size of zero.

## Requirements
### Functional Requirements
- FR-1 Preserve shared entries across incomplete storage scans.
- FR-2 Keep metadata from sparse listings only when content identifiers agree or are absent.
- FR-3 Read a file and its revision together. Reject negative file sizes and inconsistent offset counts.
### Key Entities
Revision, file reference, xorb footer and reconstruction.

## Success Criteria
### Measurable Outcomes
Two independent connections observe identical file metadata after replacement. A restart loses zero shared entries. Invalid writes fail before commit.

## Assumptions
Replicas serve one common blob store. Operators handle removal of missing shared objects separately.

## Scale and compatibility
Preserve legacy JSON and binary installations. Repeated commit paths and
shard keys follow last-write order. Empty reconstructions drop old edges.
Large trees use bounded writes. Explorer receives revision summaries.
Startup avoids loading all proxy sizes. Eviction reads ordered pages.
Measure lookup plans at 10 and 100 million links on disposable PostgreSQL.

## Replica safety
- Concurrent uploads sharing chunks must both succeed.
- A failed proxy refresh must preserve the previous revision and commit.
- Shared storage eviction must skip a refreshed candidate and coordinate writers.
- Bound deduplication queries independently of the number of matching files.
- Propagate upstream routing changes without letting cached tokens overwrite them.
