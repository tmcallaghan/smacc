# smacc
Small MongoDB API Compatibility Checker

Produce a count of supported MongoDB aggregation stages and operators in as little time as possible.

### requirement
```
npm install mongodb
```
### for older wire protocol versions (MongoDB 3.6 - 4.0)
```
npm install mongodb@3.6.12
```
### execute the compatibility test
```
export MONGO_URI=mongodb://<full-uri-connection-string>
node small-mongodb-api-compatibility-checker.js
```
### notes
- Run against a replica set (a single-node replica set is fine) or a sharded cluster. On a standalone mongod, `$changeStream`, `$changeStreamSplitLargeEvent`, `$listSampledQueries`, and `$$CLUSTER_TIME` fail because they require a replica set.
- Some stages run against the `admin` database (`$currentOp`, `$listCatalog`, `$listExtensions`, `$listMqlEntities`, `$listSampledQueries`, `$queryStats`) and `$listSessions` runs against `config.system.sessions`, so the connecting user needs privileges on those namespaces.
