---
id: F15
title: "Account tier dimension across the venue-neutral contract"
layer: "contract"
state: planned
needs: ['F3']
optional_needs: []
specs: ['S6']
requirements: ['R27']
paths: ['pkg/contract', 'pkg/contract/hladapter', 'pkg/contract/bnfutures', 'pkg/contract/bnspot', 'pkg/contract/asfutures', 'pkg/contract/lighteradapter', 'pkg/lighter/exchange']
blocked: false
body: ""
---

## Outcome

The account tier dimension: one venue-neutral `AccountTierReader` surface on every contract adapter,
detected on the venue where the venue has tiers (Lighter), the neutral `standard` type everywhere
else, and the Lighter action-quota budget built from the detected tier. Issue #46.

## Boundary

The shared contract gains the tier surface; venue-specific fee/latency tables and the volume-quota
balance are out of scope.
