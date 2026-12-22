# Changelog

## [«unknown»](https://github.com/NASA-PDS/registry-sweepers/tree/«unknown») (2026-12-22)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.8...«unknown»)

**Other closed issues:**

- Minor audit script fixes [\#326](https://github.com/NASA-PDS/registry-sweepers/issues/326)
- PR313 Issue 1 - erroneous double-application of -deferred-updates index suffix [\#321](https://github.com/NASA-PDS/registry-sweepers/issues/321)
- Overhaul testing framework - add real test opensearch database [\#316](https://github.com/NASA-PDS/registry-sweepers/issues/316)

## [v1.7.8](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.8) (2026-12-02)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.8-rc.2...v1.7.8)

## [v1.7.8-rc.2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.8-rc.2) (2026-12-02)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.8-rc.1...v1.7.8-rc.2)

## [v1.7.8-rc.1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.8-rc.1) (2026-12-01)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.7...v1.7.8-rc.1)

## [v1.7.7](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.7) (2026-11-24)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.6...v1.7.7)

## [v1.7.6](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.6) (2026-11-23)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.6-rc.1...v1.7.6)

## [v1.7.6-rc.1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.6-rc.1) (2026-11-23)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.5...v1.7.6-rc.1)

## [v1.7.5](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.5) (2026-11-19)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.8rc1...v1.7.5)

## [v1.7.8rc1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.8rc1) (2026-11-19)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.8rc2...v1.7.8rc1)

## [v1.7.8rc2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.8rc2) (2026-11-19)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.6rc1...v1.7.8rc2)

## [v1.7.6rc1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.6rc1) (2026-11-19)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.5-rc.2...v1.7.6rc1)

## [v1.7.5-rc.2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.5-rc.2) (2026-11-18)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.5-rc.1...v1.7.5-rc.2)

**Defects:**

- ancestry sweeper does not link a bundle to a re-harvested collection when the bundle is already stamped, leaving collection ancestor\_refs empty and /members at 0 [\#284](https://github.com/NASA-PDS/registry-sweepers/issues/284) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]

## [v1.7.5-rc.1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.5-rc.1) (2026-11-12)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.5rc1...v1.7.5-rc.1)

## [v1.7.5rc1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.5rc1) (2026-11-12)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.5rc2...v1.7.5rc1)

## [v1.7.5rc2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.5rc2) (2026-11-12)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.4...v1.7.5rc2)

## [v1.7.4](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.4) (2026-11-03)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.3...v1.7.4)

**Improvements:**

- \(re\)implement handling of partially-uploaded collections, missing products, etc [\#200](https://github.com/NASA-PDS/registry-sweepers/issues/200)

**Defects:**

- Missing ancestry\_version = 7 for ATM registry products [\#260](https://github.com/NASA-PDS/registry-sweepers/issues/260) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]
- Ancestry not working properly for SBN in Prod [\#171](https://github.com/NASA-PDS/registry-sweepers/issues/171) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]

**Other closed issues:**

- Activate the new sweepers 1.7.3 in production  with Airflow [\#259](https://github.com/NASA-PDS/registry-sweepers/issues/259)
- Implement replacement for orphan detection [\#199](https://github.com/NASA-PDS/registry-sweepers/issues/199)
- Deploy and/or execute sweeper upgrade in production to close our membership issues in API [\#197](https://github.com/NASA-PDS/registry-sweepers/issues/197)
- Implement support in ancestry for tracking history of non-aggregate products and collections which do not yet exist in the db [\#188](https://github.com/NASA-PDS/registry-sweepers/issues/188)

## [v1.7.3](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.3) (2026-09-03)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.3-rc.2...v1.7.3)

## [v1.7.3-rc.2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.3-rc.2) (2026-09-03)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.2...v1.7.3-rc.2)

## [v1.7.2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.2) (2026-09-02)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.3rc2...v1.7.2)

## [v1.7.3rc2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.3rc2) (2026-09-02)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.7.0...v1.7.3rc2)

**Requirements:**

- As a node operator, I want `pds-registry-sweepers` available as an installed CLI command [\#229](https://github.com/NASA-PDS/registry-sweepers/issues/229)
- As a node operator, I want to run any individual sweeper by name from the command line [\#228](https://github.com/NASA-PDS/registry-sweepers/issues/228)
- As a PDS cloud operator, I want to automatically deploy sweepers with specific docker commands [\#211](https://github.com/NASA-PDS/registry-sweepers/issues/211)
- As a registry administrator, I want the system to enforce that only one sweeper can operate on a single node concurrently [\#203](https://github.com/NASA-PDS/registry-sweepers/issues/203)

**Other closed issues:**

- Document on-demand sweeper execution for operators [\#231](https://github.com/NASA-PDS/registry-sweepers/issues/231)
- Update sweepers to support new structured metadata [\#189](https://github.com/NASA-PDS/registry-sweepers/issues/189)

## [v1.7.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.7.0) (2026-06-23)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.6.2...v1.7.0)

**Defects:**

- Race condition exists when sweepers ensures index mappings and writes document updates very soon after [\#220](https://github.com/NASA-PDS/registry-sweepers/issues/220) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]
- Legacy registry sync node assignment does not use registry API metadata, causing incorrect node assignments [\#212](https://github.com/NASA-PDS/registry-sweepers/issues/212) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]
- Legacy registry sync reconciliation report incorrectly flags bundles as missing from registry [\#209](https://github.com/NASA-PDS/registry-sweepers/issues/209) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]
- legacy-sync sweeper does not run in DEV venue on EN node via airflow. [\#208](https://github.com/NASA-PDS/registry-sweepers/issues/208) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]

**Other closed issues:**

- Update cloudwatch log group to match Airflow Role [\#237](https://github.com/NASA-PDS/registry-sweepers/issues/237)
- Fix per-request/per-batch log.info calls that still clutter logs [\#217](https://github.com/NASA-PDS/registry-sweepers/issues/217)
- Fix way-too-verbose logging [\#207](https://github.com/NASA-PDS/registry-sweepers/issues/207)

## [v1.6.2](https://github.com/NASA-PDS/registry-sweepers/tree/v1.6.2) (2026-01-08)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.6.1...v1.6.2)

**Other closed issues:**

- Verify repair-kit has executed in prod to fix NASA-PDS/registry-api\#705 [\#194](https://github.com/NASA-PDS/registry-sweepers/issues/194)

## [v1.6.1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.6.1) (2025-12-18)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.6.0...v1.6.1)

**Improvements:**

- Remove `parent_bundle_identifier` support for non-aggregate products [\#185](https://github.com/NASA-PDS/registry-sweepers/issues/185)

**Other closed issues:**

- Document or remove Claude code container stuff [\#196](https://github.com/NASA-PDS/registry-sweepers/issues/196)
- Document the memory requirements needed for sweepers based upon the data being updated [\#162](https://github.com/NASA-PDS/registry-sweepers/issues/162)

## [v1.6.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.6.0) (2025-12-11)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.5.0...v1.6.0)

**Improvements:**

- Update ancestry handling for handling members of collection LIDVID [\#187](https://github.com/NASA-PDS/registry-sweepers/issues/187)

**Defects:**

- Docker container does not run with non-root user [\#192](https://github.com/NASA-PDS/registry-sweepers/issues/192) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]

## [v1.5.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.5.0) (2025-11-19)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.4.0...v1.5.0)

**Improvements:**

- Enable Python 3.12 compatibility [\#181](https://github.com/NASA-PDS/registry-sweepers/issues/181)

**Other closed issues:**

- Optimize sweepers further for memory usage [\#165](https://github.com/NASA-PDS/registry-sweepers/issues/165)
- Enable/Start sweepers in production [\#159](https://github.com/NASA-PDS/registry-sweepers/issues/159)

## [v1.4.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.4.0) (2025-07-16)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.3.0...v1.4.0)

**Requirements:**

- As a developer, I want legacy sync sweeper run to be shortened in dev mode [\#153](https://github.com/NASA-PDS/registry-sweepers/issues/153)

**Improvements:**

- Finalize deployment of sweeper in production [\#156](https://github.com/NASA-PDS/registry-sweepers/issues/156) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]

**Defects:**

- ATM Registry-Sweeper ECS task is failing [\#164](https://github.com/NASA-PDS/registry-sweepers/issues/164) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]
- Unable to search for`cassini` LDD attributes in ISS datasets [\#148](https://github.com/NASA-PDS/registry-sweepers/issues/148) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]
- sweepers not run\(ning\) against geo-prod [\#124](https://github.com/NASA-PDS/registry-sweepers/issues/124) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]

**Other closed issues:**

- Update README with latest sweeper development [\#161](https://github.com/NASA-PDS/registry-sweepers/issues/161)
- Document how to monitor Registry Sweepers execution [\#160](https://github.com/NASA-PDS/registry-sweepers/issues/160)

## [v1.3.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.3.0) (2024-10-14)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.2.1...v1.3.0)

**Requirements:**

- Investigate/implement non-redundant ancestry processing [\#91](https://github.com/NASA-PDS/registry-sweepers/issues/91)

**Improvements:**

- Investigate/implement non-redundant provenance processing [\#92](https://github.com/NASA-PDS/registry-sweepers/issues/92)

**Defects:**

- Nonaggregate products present in "foreign" collections/bundles do not have correct ancestry. [\#114](https://github.com/NASA-PDS/registry-sweepers/issues/114)
- Timeout bug when running legacy dashboard sync [\#111](https://github.com/NASA-PDS/registry-sweepers/issues/111) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- When building registry-sweeper version 1.2.1, docker image 1.3.0 was published on docker hub [\#109](https://github.com/NASA-PDS/registry-sweepers/issues/109) [[s.medium](https://github.com/NASA-PDS/registry-sweepers/labels/s.medium)]

**Other closed issues:**

- Deploy Registry-Sweeper in MCP Prod [\#135](https://github.com/NASA-PDS/registry-sweepers/issues/135)
- Registry-sweeper upgrade for multitenant registry [\#120](https://github.com/NASA-PDS/registry-sweepers/issues/120) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- Investigate questionable repairkit behaviour [\#119](https://github.com/NASA-PDS/registry-sweepers/issues/119)
- Run sweepers locally against PSA prod [\#108](https://github.com/NASA-PDS/registry-sweepers/issues/108) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- Test latest sweeper changes on all production OpenSearch clusters [\#98](https://github.com/NASA-PDS/registry-sweepers/issues/98)
- Add node information to select log messages [\#18](https://github.com/NASA-PDS/registry-sweepers/issues/18)
- Implement functional tests for provenance.py [\#13](https://github.com/NASA-PDS/registry-sweepers/issues/13)
- Switch utils from raw requests calls to opensearch-py [\#12](https://github.com/NASA-PDS/registry-sweepers/issues/12)

## [v1.2.1](https://github.com/NASA-PDS/registry-sweepers/tree/v1.2.1) (2024-01-24)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.2.0...v1.2.1)

**Defects:**

- Property values returned by the API are inconsistent, as list or single value. [\#86](https://github.com/NASA-PDS/registry-sweepers/issues/86) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]

**Other closed issues:**

- docs build fails due to dependency incompatibility [\#94](https://github.com/NASA-PDS/registry-sweepers/issues/94)
- Refresh ancestry metadata on all nodes [\#85](https://github.com/NASA-PDS/registry-sweepers/issues/85)
- ensure ancestry metadata key presence in index [\#83](https://github.com/NASA-PDS/registry-sweepers/issues/83)
- Profile memory usage [\#39](https://github.com/NASA-PDS/registry-sweepers/issues/39) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- registry-sweeper deployment on AWS \(prod\) [\#17](https://github.com/NASA-PDS/registry-sweepers/issues/17)

## [v1.2.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.2.0) (2023-10-09)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/v1.0.0...v1.2.0)

**Improvements:**

- Update repairkit to include repairkit version metadata and check to streamline execution [\#70](https://github.com/NASA-PDS/registry-sweepers/issues/70) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]

**Defects:**

- Fatal error upon unexpected error due to bad json path [\#37](https://github.com/NASA-PDS/registry-sweepers/issues/37)
- Provenance bulk update db writes fail under specific conditions related to presence of CCRs [\#34](https://github.com/NASA-PDS/registry-sweepers/issues/34) [[s.critical](https://github.com/NASA-PDS/registry-sweepers/labels/s.critical)]
- Properly resolve errors during db write operations [\#32](https://github.com/NASA-PDS/registry-sweepers/issues/32)
- registry-sweepers breaks when run against production-scale data [\#28](https://github.com/NASA-PDS/registry-sweepers/issues/28)
- Malformed product docs break ancestry sweeper [\#20](https://github.com/NASA-PDS/registry-sweepers/issues/20)
- Bundle documents with string-like reference properties are not handled well [\#19](https://github.com/NASA-PDS/registry-sweepers/issues/19)

**Other closed issues:**

- Standardize CICD on python 3.9 [\#78](https://github.com/NASA-PDS/registry-sweepers/issues/78)
- Registry-Sweepers Error: contained no hits when hits were expected [\#69](https://github.com/NASA-PDS/registry-sweepers/issues/69) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- Fix bugged retry functionality [\#66](https://github.com/NASA-PDS/registry-sweepers/issues/66)
- Empty write HTTP400 regression [\#64](https://github.com/NASA-PDS/registry-sweepers/issues/64)
- Deploy repairkit sweeper to delta and prod [\#61](https://github.com/NASA-PDS/registry-sweepers/issues/61)
- Registry-Sweeper ECS Enchancements \(Pre Multi-Tenancy\) [\#59](https://github.com/NASA-PDS/registry-sweepers/issues/59)
- Regularly synchronize the legacy registry collections on Solr in the registry in opensearch [\#58](https://github.com/NASA-PDS/registry-sweepers/issues/58)
- Remedy absent retry-behaviour [\#56](https://github.com/NASA-PDS/registry-sweepers/issues/56)
- Remediate findings from Provenance Script Testing [\#55](https://github.com/NASA-PDS/registry-sweepers/issues/55)
- Create registry-sweeper cluster and deploy/schedule the tasks [\#52](https://github.com/NASA-PDS/registry-sweepers/issues/52)
- Tweak \_bulk flush threshold [\#46](https://github.com/NASA-PDS/registry-sweepers/issues/46)
- Remove CCS support [\#43](https://github.com/NASA-PDS/registry-sweepers/issues/43)
- Consider suppress-data-warnings option [\#40](https://github.com/NASA-PDS/registry-sweepers/issues/40) [[s.high](https://github.com/NASA-PDS/registry-sweepers/labels/s.high)]
- Review CCR behaviour [\#36](https://github.com/NASA-PDS/registry-sweepers/issues/36)
- Configure monitoring for Registry Sweeper ECS cluster [\#30](https://github.com/NASA-PDS/registry-sweepers/issues/30)
- Catch empty remotes list and add logging to sweepers\_driver [\#21](https://github.com/NASA-PDS/registry-sweepers/issues/21)
- Prepare the deployment of the registry-sweeper on AWS \(stage\) [\#16](https://github.com/NASA-PDS/registry-sweepers/issues/16)
- Implement ancestry [\#14](https://github.com/NASA-PDS/registry-sweepers/issues/14)
- Add a configuration for the cloudwatch event monitoring  [\#9](https://github.com/NASA-PDS/registry-sweepers/issues/9)

## [v1.0.0](https://github.com/NASA-PDS/registry-sweepers/tree/v1.0.0) (2023-04-27)

[Full Changelog](https://github.com/NASA-PDS/registry-sweepers/compare/3fabe85a65d26f2509c830d02c2b5f09a2793cf7...v1.0.0)

**Other closed issues:**

- Create the docker image and push it to docker hub as part of the CICD [\#6](https://github.com/NASA-PDS/registry-sweepers/issues/6)
- Update non-essential Dockerfile elements for new repository structure  [\#2](https://github.com/NASA-PDS/registry-sweepers/issues/2)
- Migrate registry-api/provenance script into this repository [\#1](https://github.com/NASA-PDS/registry-sweepers/issues/1)



\* *This Changelog was automatically generated by [github_changelog_generator](https://github.com/github-changelog-generator/github-changelog-generator)*
