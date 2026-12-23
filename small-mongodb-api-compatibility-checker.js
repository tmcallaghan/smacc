globalThis.crypto = require('crypto');
const { MongoClient, Timestamp, Binary } = require('mongodb');

const uri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = 'smacc_test_db';
const results = { passed: [], failed: [] };

async function runTests() {
  const client = new MongoClient(uri);
  try {
    await client.connect();
    const db = client.db(dbName);
    await db.dropDatabase();
    const adminDb = client.db("admin");
    const coll = db.collection('test');
    
    await coll.deleteMany({});
    await coll.insertMany([
      { _id: 1, name: 'Alice', age: 25, score: 85, dept: 'Sales', salary: 50000, tags: ['a', 'b'], date: new Date('2024-01-15'), items: [{ qty: 5, price: 10 }], location: { type: "Point", coordinates: [-72.11, 35.66] }, ts: new Timestamp()},
      { _id: 2, name: 'Bob', age: 30, score: 90, dept: 'IT', salary: 60000, tags: ['b', 'c'], date: new Date('2024-02-20'), items: [{ qty: 3, price: 15 }], location: { type: "Point", coordinates: [-71.12, 24.86] }, ts: new Timestamp()},
      { _id: 3, name: 'Charlie', age: 35, score: 75, dept: 'Sales', salary: 55000, tags: ['a', 'c'], date: new Date('2024-03-10'), items: [{ qty: 8, price: 12 }], location: { type: "Point", coordinates: [-74.44, 32.44] }, ts: new Timestamp()},
      { _id: 4, name: 'Diana', age: 28, score: 95, dept: 'IT', salary: 65000, tags: ['d'], date: new Date('2024-04-05'), items: [{ qty: 2, price: 20 }], location: { type: "Point", coordinates: [-76.21, 31.55] }, ts: new Timestamp()}
    ]);
    await coll.createIndex({ location: "2dsphere" });
    const coll2d = db.collection('test2d');
    await coll2d.insertMany([
      { _id: 1, loc: [-72.11, 35.66] },
      { _id: 2, loc: [-71.12, 24.86] },
      { _id: 3, loc: [-74.44, 32.44] },
      { _id: 4, loc: [-76.21, 31.55] }
    ]);

    // AGGREGATION STAGES
    await test('$addFields', () => coll.aggregate([{ $addFields: { newField: 'test' } }]).toArray());
    await test('$bucket', () => coll.aggregate([{ $bucket: { groupBy: '$age', boundaries: [20, 30, 40], default: 'Other' } }]).toArray());
    await test('$bucketAuto', () => coll.aggregate([{ $bucketAuto: { groupBy: '$score', buckets: 2 } }]).toArray());
    // change streams require a replica set or sharded cluster; tryNext() sends the aggregate and returns after maxAwaitTimeMS
    await test('$changeStream', async () => { const cs = coll.watch([], { maxAwaitTimeMS: 100 }); try { await cs.tryNext(); } finally { await cs.close(); } return []; });
    await test('$changeStreamSplitLargeEvent', async () => { const cs = coll.watch([{ $changeStreamSplitLargeEvent: {} }], { maxAwaitTimeMS: 100 }); try { await cs.tryNext(); } finally { await cs.close(); } return []; });
    await test('$collStats (count)', () => coll.aggregate([{ $collStats: { count: {} } }]).toArray());
    await test('$collStats (latencyStats)', () => coll.aggregate([{ $collStats: { latencyStats: {} } }]).toArray());
    await test('$collStats (queryExecStats)', () => coll.aggregate([{ $collStats: { queryExecStats: {} } }]).toArray());
    await test('$collStats (storageStats)', () => coll.aggregate([{ $collStats: { storageStats: {scale:1024*1024*1024} } }]).toArray());
    await test('$currentOp', () => adminDb.aggregate([{ $currentOp: {} }]).toArray());
    await test('$count', () => coll.aggregate([{ $count: 'total' }]).toArray());
    await test('$densify', () => coll.aggregate([{ $densify: { field: 'age', range: { step: 1, bounds: [25, 35] } } }]).toArray());
    await test('$documents', () => db.aggregate([{ $documents: [{ x: 1 }, { x: 2 }] }]).toArray());
    await test('$facet', () => coll.aggregate([{ $facet: { byDept: [{ $group: { _id: '$dept', count: { $sum: 1 } } }], byAge: [{ $group: { _id: '$age' } }] } }]).toArray());
    await test('$fill', () => coll.aggregate([{ $fill: { sortBy: { age: 1 }, output: { score: { method: 'linear' } } } }]).toArray());
    await test('$geoNear', () =>coll.aggregate([{$geoNear: {near: { type: "Point", coordinates: [-73.97, 40.77] },distanceField: "distance", spherical: true, maxDistance: 1000}}]).toArray());
    await test('$graphLookup', () => coll.aggregate([{ $graphLookup: { from: 'test', startWith: '$_id', connectFromField: '_id', connectToField: '_id', as: 'connections' } }]).toArray());
    await test('$group', () => coll.aggregate([{ $group: { _id: '$dept', total: { $sum: 1 } } }]).toArray());
    await test('$indexStats', () => coll.aggregate([{ $indexStats: {} }]).toArray());
    await test('$limit', () => coll.aggregate([{ $limit: 2 }]).toArray());
    await test('$listCachedAndActiveUsers', () => db.aggregate([{ $listCachedAndActiveUsers: {} }]).toArray());
    await test('$listCatalog', () => adminDb.aggregate([{ $listCatalog: {} }]).toArray());
    await test('$listClusterCatalog', () => db.aggregate([{ $listClusterCatalog: {} }]).toArray());
    await test('$listExtensions', () => adminDb.aggregate([{ $listExtensions: {} }]).toArray());
    await test('$listMqlEntities', () => adminDb.aggregate([{ $listMqlEntities: { entityType: 'aggregationStages' } }]).toArray());
    await test('$listLocalSessions', () => db.aggregate([{ $listLocalSessions: {} }]).toArray());
    await test('$listSampledQueries', () => adminDb.aggregate([{ $listSampledQueries: {aggregate: 1} }]).toArray());
    await test('$listSearchIndexes', () => coll.aggregate([{ $listSearchIndexes: {} }]).toArray());
    await test('$listSessions', () => client.db('config').collection('system.sessions').aggregate([{ $listSessions: {} }]).toArray());
    await test('$lookup', () => coll.aggregate([{ $lookup: { from: 'test', localField: 'dept', foreignField: 'dept', as: 'colleagues' } }]).toArray());
    await test('$mergeCursors', () => Promise.resolve([]), true);
    await test('$match', () => coll.aggregate([{ $match: { age: { $gt: 25 } } }]).toArray());
    await test('$operationMetrics', () => db.aggregate([{ $operationMetrics: {} }]).toArray());
    await test('$planCacheStats', () => coll.aggregate([{ $planCacheStats: {} }]).toArray());
    await test('$querySettings', () => db.aggregate([{ $querySettings: {} }]).toArray());
    await test('$queryStats', () => adminDb.aggregate([{ $queryStats: {} }]).toArray());
    await test('$queue', () => Promise.resolve([]), true);
    await test('$rankFusion', () => coll.aggregate([{ $rankFusion: { input: { pipelines: { byAge: [{ $sort: { age: 1 } }], byScore: [{ $sort: { score: -1 } }] } } } }]).toArray());
    await test('$score', () => coll.aggregate([{ $score: { score: '$score', normalization: 'none' } }]).toArray());
    await test('$scoreFusion', () => coll.aggregate([{ $scoreFusion: { input: { pipelines: { byAge: [{ $score: { score: '$age', normalization: 'none' } }] }, normalization: 'none' } } }]).toArray());
    await test('$merge', () => coll.aggregate([{ $merge: { into: 'output', whenMatched: 'replace' } }]).toArray());
    await test('$out', () => coll.aggregate([{ $out: 'output2' }]).toArray());
    await test('$project', () => coll.aggregate([{ $project: { name: 1, age: 1 } }]).toArray());
    await test('$redact', () => coll.aggregate([{ $redact: '$$KEEP' }]).toArray());
    await test('$replaceRoot', () => coll.aggregate([{ $replaceRoot: { newRoot: { name: '$name', age: '$age' } } }]).toArray());
    await test('$replaceWith', () => coll.aggregate([{ $replaceWith: { name: '$name' } }]).toArray());
    await test('$sample', () => coll.aggregate([{ $sample: { size: 2 } }]).toArray());
    await test('$search', () => Promise.resolve([]), true);
    await test('$searchBeta', () => Promise.resolve([]), true);
    await test('$searchMeta', () => Promise.resolve([]), true);
    await test('$set', () => coll.aggregate([{ $set: { computed: { $multiply: ['$age', 2] } } }]).toArray());
    await test('$setVariableFromSubPipeline', () => Promise.resolve([]), true);
    await test('$setWindowFields', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { rank: { $rank: {} } } } }]).toArray());
    await test('$shardedDataDistribution', () => db.aggregate([{ $shardedDataDistribution: {} }]).toArray());
    await test('$skip', () => coll.aggregate([{ $skip: 1 }]).toArray());
    await test('$sort', () => coll.aggregate([{ $sort: { age: -1 } }]).toArray());
    await test('$sortByCount', () => coll.aggregate([{ $sortByCount: '$dept' }]).toArray());
    await test('$unionWith', () => coll.aggregate([{ $unionWith: 'test' }]).toArray());
    await test('$unset', () => coll.aggregate([{ $unset: 'tags' }]).toArray());
    await test('$unwind', () => coll.aggregate([{ $unwind: '$tags' }]).toArray());
    await test('$vectorSearch', () => Promise.resolve([]), true);

    // OPERATORS - Arithmetic
    await test('$abs', () => coll.aggregate([{ $project: { result: { $abs: -5 } } }]).toArray());
    await test('$acos', () => coll.aggregate([{ $project: { result: { $acos: 0.5 } } }]).toArray());
    await test('$acosh', () => coll.aggregate([{ $project: { result: { $acosh: 2 } } }]).toArray());
    await test('$add', () => coll.aggregate([{ $project: { result: { $add: ['$age', 5] } } }]).toArray());
    await test('$asin', () => coll.aggregate([{ $project: { result: { $asin: 0.5 } } }]).toArray());
    await test('$asinh', () => coll.aggregate([{ $project: { result: { $asinh: 1 } } }]).toArray());
    await test('$atan', () => coll.aggregate([{ $project: { result: { $atan: 1 } } }]).toArray());
    await test('$atan2', () => coll.aggregate([{ $project: { result: { $atan2: [1, 1] } } }]).toArray());
    await test('$atanh', () => coll.aggregate([{ $project: { result: { $atanh: 0.5 } } }]).toArray());
    await test('$ceil', () => coll.aggregate([{ $project: { result: { $ceil: 4.2 } } }]).toArray());
    await test('$cos', () => coll.aggregate([{ $project: { result: { $cos: 1 } } }]).toArray());
    await test('$cosh', () => coll.aggregate([{ $project: { result: { $cosh: 1 } } }]).toArray());
    await test('$degreesToRadians', () => coll.aggregate([{ $project: { result: { $degreesToRadians: 180 } } }]).toArray());
    await test('$divide', () => coll.aggregate([{ $project: { result: { $divide: ['$score', 10] } } }]).toArray());
    await test('$exp', () => coll.aggregate([{ $project: { result: { $exp: 2 } } }]).toArray());
    await test('$floor', () => coll.aggregate([{ $project: { result: { $floor: 4.8 } } }]).toArray());
    await test('$ln', () => coll.aggregate([{ $project: { result: { $ln: 10 } } }]).toArray());
    await test('$log', () => coll.aggregate([{ $project: { result: { $log: [10, 2] } } }]).toArray());
    await test('$log10', () => coll.aggregate([{ $project: { result: { $log10: 100 } } }]).toArray());
    await test('$median', () => coll.aggregate([{ $project: { result: { $median: {input: ['$age', 40, 45, 50], method: "approximate" } } } }]).toArray());
    await test('$mod', () => coll.aggregate([{ $project: { result: { $mod: ['$age', 10] } } }]).toArray());
    await test('$multiply', () => coll.aggregate([{ $project: { result: { $multiply: ['$age', 2] } } }]).toArray());
    await test('$pow', () => coll.aggregate([{ $project: { result: { $pow: [2, 3] } } }]).toArray());
    await test('$round', () => coll.aggregate([{ $project: { result: { $round: [4.567, 2] } } }]).toArray());
    await test('$sqrt', () => coll.aggregate([{ $project: { result: { $sqrt: 16 } } }]).toArray());
    await test('$subtract', () => coll.aggregate([{ $project: { result: { $subtract: ['$age', 5] } } }]).toArray());
    await test('$trunc', () => coll.aggregate([{ $project: { result: { $trunc: [4.567, 1] } } }]).toArray());
    await test('$radiansToDegrees', () => coll.aggregate([{ $project: { result: { $radiansToDegrees: 3.14159 } } }]).toArray());
    await test('$sigmoid', () => coll.aggregate([{ $project: { result: { $sigmoid: 1 } } }]).toArray());
    await test('$sin', () => coll.aggregate([{ $project: { result: { $sin: 1 } } }]).toArray());
    await test('$sinh', () => coll.aggregate([{ $project: { result: { $sinh: 1 } } }]).toArray());
    await test('$tan', () => coll.aggregate([{ $project: { result: { $tan: 1 } } }]).toArray());
    await test('$tanh', () => coll.aggregate([{ $project: { result: { $tanh: 1 } } }]).toArray());

    // OPERATORS - Array
    await test('$allElementsTrue', () => coll.aggregate([{ $project: { result: { $allElementsTrue: [[true, true, true]] } } }]).toArray());
    await test('$anyElementTrue', () => coll.aggregate([{ $project: { result: { $anyElementTrue: [[false, true, false]] } } }]).toArray());
    await test('$arrayElemAt', () => coll.aggregate([{ $project: { result: { $arrayElemAt: ['$tags', 0] } } }]).toArray());
    await test('$arrayToObject', () => coll.aggregate([{ $project: { result: { $arrayToObject: [[{ k: 'a', v: 1 }]] } } }]).toArray());
    await test('$concatArrays', () => coll.aggregate([{ $project: { result: { $concatArrays: ['$tags', ['x']] } } }]).toArray());
    await test('$filter', () => coll.aggregate([{ $project: { result: { $filter: { input: '$tags', as: 't', cond: { $eq: ['$$t', 'a'] } } } } }]).toArray());
    await test('$first', () => coll.aggregate([{ $project: { result: { $first: '$tags' } } }]).toArray());
    await test('$firstN', () => coll.aggregate([{ $project: { result: { $firstN: { input: '$tags', n: 1 } } } }]).toArray());
    await test('$in', () => coll.aggregate([{ $project: { result: { $in: ['a', '$tags'] } } }]).toArray());
    await test('$indexOfArray', () => coll.aggregate([{ $project: { result: { $indexOfArray: ['$tags', 'b'] } } }]).toArray());
    await test('$isArray', () => coll.aggregate([{ $project: { result: { $isArray: '$tags' } } }]).toArray());
    await test('$last', () => coll.aggregate([{ $project: { result: { $last: '$tags' } } }]).toArray());
    await test('$lastN', () => coll.aggregate([{ $project: { result: { $lastN: { input: '$tags', n: 1 } } } }]).toArray());
    await test('$map', () => coll.aggregate([{ $project: { result: { $map: { input: '$tags', as: 't', in: { $toUpper: '$$t' } } } } }]).toArray());
    await test('$maxN', () => coll.aggregate([{ $project: { result: { $maxN: { input: '$tags', n: 2 } } } }]).toArray());
    await test('$minN', () => coll.aggregate([{ $project: { result: { $minN: { input: '$tags', n: 2 } } } }]).toArray());
    await test('$objectToArray', () => coll.aggregate([{ $project: { result: { $objectToArray: { a: 1, b: 2 } } } }]).toArray());
    await test('$range', () => coll.aggregate([{ $project: { result: { $range: [0, 5] } } }]).toArray());
    await test('$reduce', () => coll.aggregate([{ $project: { result: { $reduce: { input: '$tags', initialValue: '', in: { $concat: ['$$value', '$$this'] } } } } }]).toArray());
    await test('$reverseArray', () => coll.aggregate([{ $project: { result: { $reverseArray: '$tags' } } }]).toArray());
    await test('$size', () => coll.aggregate([{ $project: { result: { $size: '$tags' } } }]).toArray());
    await test('$slice', () => coll.aggregate([{ $project: { result: { $slice: ['$tags', 1] } } }]).toArray());
    await test('$sortArray', () => coll.aggregate([{ $project: { result: { $sortArray: { input: '$tags', sortBy: 1 } } } }]).toArray());
    await test('$zip', () => coll.aggregate([{ $project: { result: { $zip: { inputs: [['a', 'b'], [1, 2]] } } } }]).toArray());
    await test('$top', () => coll.aggregate([{ $project: { result: { $top: { input: '$items', sortBy: { qty: 1 } } } } }]).toArray());
    await test('$topN', () => coll.aggregate([{ $project: { result: { $topN: { input: '$tags', sortBy: 1, n: 2 } } } }]).toArray());
    await test('$bottom', () => coll.aggregate([{ $project: { result: { $bottom: { input: '$items', sortBy: { qty: 1 } } } } }]).toArray());
    await test('$bottomN', () => coll.aggregate([{ $project: { result: { $bottomN: { input: '$tags', sortBy: 1, n: 2 } } } }]).toArray());
    await test('$arrayIndexAs ($map)', () => coll.aggregate([{ $project: { result: { $map: { input: '$tags', as: 't', arrayIndexAs: 'i', in: { $concat: ['$$t', { $toString: '$$i' }] } } } } }]).toArray());
    await test('$arrayIndexAs ($filter)', () => coll.aggregate([{ $project: { result: { $filter: { input: '$tags', as: 't', arrayIndexAs: 'i', cond: { $eq: ['$$i', 0] } } } } }]).toArray());
    await test('$arrayIndexAs ($reduce)', () => coll.aggregate([{ $project: { result: { $reduce: { input: '$tags', initialValue: 0, arrayIndexAs: 'i', in: { $add: ['$$value', '$$i'] } } } } }]).toArray());

    // OPERATORS - Set
    await test('$setDifference', () => coll.aggregate([{ $project: { result: { $setDifference: [['a', 'b', 'c'], ['b', 'd']] } } }]).toArray());
    await test('$setEquals', () => coll.aggregate([{ $project: { result: { $setEquals: [['a', 'b'], ['b', 'a']] } } }]).toArray());
    await test('$setIntersection', () => coll.aggregate([{ $project: { result: { $setIntersection: [['a', 'b'], ['b', 'c']] } } }]).toArray());
    await test('$setIsSubset', () => coll.aggregate([{ $project: { result: { $setIsSubset: [['a', 'b'], ['a', 'b', 'c']] } } }]).toArray());
    await test('$setUnion', () => coll.aggregate([{ $project: { result: { $setUnion: [['a', 'b'], ['b', 'c']] } } }]).toArray());

    // OPERATORS - Bitwise
    await test('$bitAnd', () => coll.aggregate([{ $project: { result: { $bitAnd: [5, 3] } } }]).toArray());
    await test('$bitNot', () => coll.aggregate([{ $project: { result: { $bitNot: 5 } } }]).toArray());
    await test('$bitOr', () => coll.aggregate([{ $project: { result: { $bitOr: [5, 3] } } }]).toArray());
    await test('$bitXor', () => coll.aggregate([{ $project: { result: { $bitXor: [5, 3] } } }]).toArray());

    // OPERATORS - Boolean
    await test('$and', () => coll.aggregate([{ $project: { result: { $and: [true, true] } } }]).toArray());
    await test('$not', () => coll.aggregate([{ $project: { result: { $not: [false] } } }]).toArray());
    await test('$or', () => coll.aggregate([{ $project: { result: { $or: [false, true] } } }]).toArray());

    // OPERATORS - Comparison
    await test('$cmp', () => coll.aggregate([{ $project: { result: { $cmp: ['$age', 30] } } }]).toArray());
    await test('$eq', () => coll.aggregate([{ $project: { result: { $eq: ['$age', 30] } } }]).toArray());
    await test('$gt', () => coll.aggregate([{ $project: { result: { $gt: ['$age', 25] } } }]).toArray());
    await test('$gte', () => coll.aggregate([{ $project: { result: { $gte: ['$age', 30] } } }]).toArray());
    await test('$lt', () => coll.aggregate([{ $project: { result: { $lt: ['$age', 30] } } }]).toArray());
    await test('$lte', () => coll.aggregate([{ $project: { result: { $lte: ['$age', 30] } } }]).toArray());
    await test('$ne', () => coll.aggregate([{ $project: { result: { $ne: ['$age', 30] } } }]).toArray());

    // OPERATORS - Conditional
    await test('$cond', () => coll.aggregate([{ $project: { result: { $cond: [{ $gt: ['$age', 30] }, 'old', 'young'] } } }]).toArray());
    await test('$ifNull', () => coll.aggregate([{ $project: { result: { $ifNull: ['$missing', 'default'] } } }]).toArray());
    await test('$switch', () => coll.aggregate([{ $project: { result: { $switch: { branches: [{ case: { $eq: ['$age', 25] }, then: 'match' }], default: 'no match' } } } }]).toArray());

    // OPERATORS - Date
    await test('$currentDateExpression', () => coll.aggregate([{ $project: { result: { $currentDate: {} } } }]).toArray());
    await test('$dateAdd', () => coll.aggregate([{ $project: { result: { $dateAdd: { startDate: '$date', unit: 'day', amount: 1 } } } }]).toArray());
    await test('$dateDiff', () => coll.aggregate([{ $project: { result: { $dateDiff: { startDate: '$date', endDate: new Date(), unit: 'day' } } } }]).toArray());
    await test('$dateFromParts', () => coll.aggregate([{ $project: { result: { $dateFromParts: { year: 2024, month: 1, day: 1 } } } }]).toArray());
    await test('$dateFromString', () => coll.aggregate([{ $project: { result: { $dateFromString: { dateString: '2024-01-01' } } } }]).toArray());
    await test('$dateSubtract', () => coll.aggregate([{ $project: { result: { $dateSubtract: { startDate: '$date', unit: 'day', amount: 1 } } } }]).toArray());
    await test('$dateToParts', () => coll.aggregate([{ $project: { result: { $dateToParts: { date: '$date' } } } }]).toArray());
    await test('$dateToString', () => coll.aggregate([{ $project: { result: { $dateToString: { date: '$date', format: '%Y-%m-%d' } } } }]).toArray());
    await test('$dateTrunc', () => coll.aggregate([{ $project: { result: { $dateTrunc: { date: '$date', unit: 'month' } } } }]).toArray());
    await test('$dayOfMonth', () => coll.aggregate([{ $project: { result: { $dayOfMonth: '$date' } } }]).toArray());
    await test('$dayOfWeek', () => coll.aggregate([{ $project: { result: { $dayOfWeek: '$date' } } }]).toArray());
    await test('$dayOfYear', () => coll.aggregate([{ $project: { result: { $dayOfYear: '$date' } } }]).toArray());
    await test('$hour', () => coll.aggregate([{ $project: { result: { $hour: '$date' } } }]).toArray());
    await test('$isoDayOfWeek', () => coll.aggregate([{ $project: { result: { $isoDayOfWeek: '$date' } } }]).toArray());
    await test('$isoWeek', () => coll.aggregate([{ $project: { result: { $isoWeek: '$date' } } }]).toArray());
    await test('$isoWeekYear', () => coll.aggregate([{ $project: { result: { $isoWeekYear: '$date' } } }]).toArray());
    await test('$millisecond', () => coll.aggregate([{ $project: { result: { $millisecond: '$date' } } }]).toArray());
    await test('$minute', () => coll.aggregate([{ $project: { result: { $minute: '$date' } } }]).toArray());
    await test('$month', () => coll.aggregate([{ $project: { result: { $month: '$date' } } }]).toArray());
    await test('$second', () => coll.aggregate([{ $project: { result: { $second: '$date' } } }]).toArray());
    await test('$toDate', () => coll.aggregate([{ $project: { result: { $toDate: '$date' } } }]).toArray());
    await test('$tsIncrement', () => coll.aggregate([{ $project: { result: { $tsIncrement: '$ts' } } }]).toArray());
    await test('$tsSecond', () => coll.aggregate([{ $project: { result: { $tsSecond: '$ts' } } }]).toArray());
    await test('$week', () => coll.aggregate([{ $project: { result: { $week: '$date' } } }]).toArray());
    await test('$year', () => coll.aggregate([{ $project: { result: { $year: '$date' } } }]).toArray());

    // OPERATORS - Data Size
    await test('$binarySize', () => coll.aggregate([{ $project: { result: { $binarySize: '$name' } } }]).toArray());
    await test('$bsonSize', () => coll.aggregate([{ $project: { result: { $bsonSize: '$$ROOT' } } }]).toArray());

    // OPERATORS - String
    await test('$concat', () => coll.aggregate([{ $project: { result: { $concat: ['$name', ' test'] } } }]).toArray());
    await test('$indexOfBytes', () => coll.aggregate([{ $project: { result: { $indexOfBytes: ['$name', 'l'] } } }]).toArray());
    await test('$indexOfCP', () => coll.aggregate([{ $project: { result: { $indexOfCP: ['$name', 'l'] } } }]).toArray());
    await test('$ltrim', () => coll.aggregate([{ $project: { result: { $ltrim: { input: '  test  ' } } } }]).toArray());
    await test('$regexFind', () => coll.aggregate([{ $project: { result: { $regexFind: { input: '$name', regex: /^A/ } } } }]).toArray());
    await test('$regexFindAll', () => coll.aggregate([{ $project: { result: { $regexFindAll: { input: '$name', regex: /[aeiou]/i } } } }]).toArray());
    await test('$regexMatch', () => coll.aggregate([{ $project: { result: { $regexMatch: { input: '$name', regex: /^A/ } } } }]).toArray());
    await test('$replaceAll', () => coll.aggregate([{ $project: { result: { $replaceAll: { input: '$name', find: 'a', replacement: 'X' } } } }]).toArray());
    await test('$replaceOne', () => coll.aggregate([{ $project: { result: { $replaceOne: { input: '$name', find: 'a', replacement: 'X' } } } }]).toArray());
    await test('$rtrim', () => coll.aggregate([{ $project: { result: { $rtrim: { input: '  test  ' } } } }]).toArray());
    await test('$split', () => coll.aggregate([{ $project: { result: { $split: ['$name', 'l'] } } }]).toArray());
    await test('$strLenBytes', () => coll.aggregate([{ $project: { result: { $strLenBytes: '$name' } } }]).toArray());
    await test('$strLenCP', () => coll.aggregate([{ $project: { result: { $strLenCP: '$name' } } }]).toArray());
    await test('$strcasecmp', () => coll.aggregate([{ $project: { result: { $strcasecmp: ['$name', 'alice'] } } }]).toArray());
    await test('$substr', () => coll.aggregate([{ $project: { result: { $substr: ['$name', 0, 3] } } }]).toArray());
    await test('$substrBytes', () => coll.aggregate([{ $project: { result: { $substrBytes: ['$name', 0, 3] } } }]).toArray());
    await test('$substrCP', () => coll.aggregate([{ $project: { result: { $substrCP: ['$name', 0, 3] } } }]).toArray());
    await test('$toLower', () => coll.aggregate([{ $project: { result: { $toLower: '$name' } } }]).toArray());
    await test('$toString', () => coll.aggregate([{ $project: { result: { $toString: '$age' } } }]).toArray());
    await test('$trim', () => coll.aggregate([{ $project: { result: { $trim: { input: '  test  ' } } } }]).toArray());
    await test('$toUpper', () => coll.aggregate([{ $project: { result: { $toUpper: '$name' } } }]).toArray());

    // OPERATORS - Type
    await test('$convert', () => coll.aggregate([{ $project: { result: { $convert: { input: '$age', to: 'string' } } } }]).toArray());
    await test('$isNumber', () => coll.aggregate([{ $project: { result: { $isNumber: '$age' } } }]).toArray());
    await test('$toBool', () => coll.aggregate([{ $project: { result: { $toBool: 1 } } }]).toArray());
    await test('$toDecimal', () => coll.aggregate([{ $project: { result: { $toDecimal: '$age' } } }]).toArray());
    await test('$toDouble', () => coll.aggregate([{ $project: { result: { $toDouble: '$age' } } }]).toArray());
    await test('$toInt', () => coll.aggregate([{ $project: { result: { $toInt: '$score' } } }]).toArray());
    await test('$toLong', () => coll.aggregate([{ $project: { result: { $toLong: '$age' } } }]).toArray());
    await test('$toObjectId', () => coll.aggregate([{ $project: { result: { $toObjectId: '507f1f77bcf86cd799439011' } } }]).toArray());
    await test('$type', () => coll.aggregate([{ $project: { result: { $type: '$age' } } }]).toArray());
    await test('$toHashedIndexKey', () => coll.aggregate([{ $project: { result: { $toHashedIndexKey: '$name' } } }]).toArray());
    await test('$toUUID', () => coll.aggregate([{ $project: { result: { $toUUID: '12345678-1234-1234-1234-123456789012' } } }]).toArray());
    await test('$subtype', () => coll.aggregate([{ $project: { result: { $subtype: new Binary(Buffer.from('abc'), 0) } } }]).toArray());
    await test('$createObjectId', () => coll.aggregate([{ $project: { result: { $createObjectId: {} } } }]).toArray());
    await test('$createUUID', () => coll.aggregate([{ $project: { result: { $createUUID: {} } } }]).toArray());
    await test('$toArray', () => coll.aggregate([{ $project: { result: { $toArray: '["a", "b"]' } } }]).toArray());
    await test('$toObject', () => coll.aggregate([{ $project: { result: { $toObject: '{"a": 1}' } } }]).toArray());
    await test('$serializeEJSON', () => coll.aggregate([{ $project: { result: { $serializeEJSON: { input: '$$ROOT' } } } }]).toArray());
    await test('$deserializeEJSON', () => coll.aggregate([{ $project: { result: { $deserializeEJSON: { input: { $literal: { $oid: '507f1f77bcf86cd799439011' } } } } } }]).toArray());

    // OPERATORS - Hash
    await test('$hash', () => coll.aggregate([{ $project: { result: { $hash: { input: '$name', algorithm: 'sha256' } } } }]).toArray());
    await test('$hexHash', () => coll.aggregate([{ $project: { result: { $hexHash: { input: '$name', algorithm: 'sha256' } } } }]).toArray());

    // OPERATORS - Vector Similarity
    await test('$similarityCosine', () => coll.aggregate([{ $project: { result: { $similarityCosine: [[1, 2, 3], [1, 2, 4]] } } }]).toArray());
    await test('$similarityDotProduct', () => coll.aggregate([{ $project: { result: { $similarityDotProduct: [[1, 2, 3], [1, 2, 4]] } } }]).toArray());
    await test('$similarityEuclidean', () => coll.aggregate([{ $project: { result: { $similarityEuclidean: [[1, 2, 3], [1, 2, 4]] } } }]).toArray());

    // OPERATORS - (in $group)
    await test('$accumulator ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $accumulator: { init: 'function() { return 0; }', accumulate: 'function(state, val) { return state + val; }', accumulateArgs: ['$age'], merge: 'function(s1, s2) { return s1 + s2; }', lang: 'js' } } } }]).toArray());
    await test('$addToSet ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $addToSet: '$dept' } } }]).toArray());
    await test('$avg ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $avg: '$age' } } }]).toArray());
    await test('$bottom ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $bottom: { output: '$name', sortBy: { age: 1 } } } } }]).toArray());
    await test('$max ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $max: '$age' } } }]).toArray());
    await test('$mergeObjects ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $mergeObjects: { name: '$name' } } } }]).toArray());
    await test('$min ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $min: '$age' } } }]).toArray());
    await test('$bottomN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $bottomN: { output: '$name', sortBy: { age: 1 }, n: 2 } } } }]).toArray());
    await test('$concatArrays ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $concatArrays: '$tags' } } }]).toArray());
    await test('$count ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $count: {} } } }]).toArray());
    await test('$first ($group)', () => coll.aggregate([{ $sort: { age: 1 } }, { $group: { _id: null, result: { $first: '$name' } } }]).toArray());
    await test('$firstN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $firstN: { input: '$name', n: 2 } } } }]).toArray());
    await test('$last ($group)', () => coll.aggregate([{ $sort: { age: 1 } }, { $group: { _id: null, result: { $last: '$name' } } }]).toArray());
    await test('$lastN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $lastN: { input: '$name', n: 2 } } } }]).toArray());
    await test('$maxN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $maxN: { input: '$age', n: 2 } } } }]).toArray());
    await test('$median ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $median: { input: '$age', method: 'approximate' } } } }]).toArray());
    await test('$minN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $minN: { input: '$age', n: 2 } } } }]).toArray());
    await test('$percentile ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $percentile: { input: '$age', p: [0.5, 0.75], method: 'approximate' } } } }]).toArray());
    await test('$push ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $push: '$name' } } }]).toArray());
    await test('$setUnion ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $setUnion: '$tags' } } }]).toArray());
    await test('$stdDevPop ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $stdDevPop: '$age' } } }]).toArray());
    await test('$stdDevSamp ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $stdDevSamp: '$age' } } }]).toArray());
    await test('$sum ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $sum: '$age' } } }]).toArray());
    await test('$top ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $top: { output: '$name', sortBy: { age: -1 } } } } }]).toArray());
    await test('$topN ($group)', () => coll.aggregate([{ $group: { _id: null, result: { $topN: { output: '$name', sortBy: { age: -1 }, n: 2 } } } }]).toArray());

    // OPERATORS - (in $project)
    await test('$avg ($project)', () => coll.aggregate([{ $project: { result: { $avg: '$items.qty' } } }]).toArray());
    await test('$max ($project)', () => coll.aggregate([{ $project: { result: { $max: ['$age', '$score'] } } }]).toArray());
    await test('$mergeObjects ($project)', () => coll.aggregate([{ $project: { result: { $mergeObjects: [{ a: 1 }, { b: 2 }] } } }]).toArray());
    await test('$min ($project)', () => coll.aggregate([{ $project: { result: { $min: ['$age', '$score'] } } }]).toArray());
    await test('$percentile ($project)', () => coll.aggregate([{ $project: { result: { $percentile: { input: ['$age', '$score'], p: [0.5], method: 'approximate' } } }}]).toArray());
    await test('$sum ($project)', () => coll.aggregate([{ $project: { result: { $sum: ['$age', '$score'] } } }]).toArray());
    await test('$stdDevPop ($project)', () => coll.aggregate([{ $project: { result: { $stdDevPop: ['$age', '$score'] } } }]).toArray());
    await test('$stdDevSamp ($project)', () => coll.aggregate([{ $project: { result: { $stdDevSamp: ['$age', '$score'] } } }]).toArray());

    // OPERATORS - Window Functions (in $setWindowFields)
    await test('$addToSetWindow ($setWindowFields)', () => coll.aggregate([{$setWindowFields: {sortBy: { age: 1 },output: {testList: {$addToSet: "$dept",window: {documents: ["unbounded", "current"]}}}}}]).toArray())
    await test('$avgWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $avg: '$score' } } } }]).toArray());
    await test('$bottomWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $bottom: { output: ['$name','$score'], sortBy: {age:1} } } }}}]).toArray());
    await test('$bottomNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $bottomN: { output: ['$name','$score'], sortBy: { age:1 }, n: 2 } } }}}]).toArray());
    await test('$concatArraysWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $concatArrays: '$tags', window: { documents: ['unbounded', 'current'] } } } } }]).toArray());
    await test('$countWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $count: {} } } } }]).toArray());
    await test('$covariancePop ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $covariancePop: ['$age', '$score'] } } } }]).toArray());
    await test('$covarianceSamp ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $covarianceSamp: ['$age', '$score'] } } } }]).toArray());
    await test('$denseRank ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $denseRank: {} } } } }]).toArray());
    await test('$derivative ($setWindowFields)', () => coll.aggregate([{$setWindowFields: {sortBy: { age: 1 },output: {salaryChange: {$derivative: {input: "$salary"}, window: {documents: ["unbounded", "unbounded"]}}}}}]).toArray())
    await test('$documentNumber ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $documentNumber: {} } } } }]).toArray());
    await test('$expMovingAvg ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $expMovingAvg: { input: '$score', N: 2 } } } } }]).toArray());
    await test('$firstWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $first: '$name' } } } }]).toArray());
    await test('$firstNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $firstN: { input: '$name', n: 2 } } } } }]).toArray());
    await test('$integral ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $integral: { input: '$score' } } } } }]).toArray());
    await test('$lastWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $last: '$name' } } } }]).toArray());
    await test('$lastNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $lastN: { input: '$name', n: 2 } } } } }]).toArray());
    await test('$linearFill ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $linearFill: '$score' } } } }]).toArray());
    await test('$locf ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $locf: '$score' } } } }]).toArray());
    await test('$maxWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $max: '$score' } } } }]).toArray());
    await test('$maxNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $maxN: { input: '$score', n: 2 } } } } }]).toArray());
    await test('$medianWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $median: { input: '$score', method: 'approximate' } } } } }]).toArray());
    await test('$mergeObjectsWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $mergeObjects: '$meta', window: { documents: ['unbounded', 'current'] } } } } }]).toArray());
    await test('$minWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $min: '$score' } } } }]).toArray());
    await test('$minNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $minN: { input: '$score', n: 2 } } } } }]).toArray());
    await test('$minMaxScaler ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $minMaxScaler: { input: '$score', min: 0, max: 1 }, window: { documents: ['unbounded', 'unbounded'] } } } } }]).toArray());
    await test('$percentileWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $percentile: { input: '$score', p: [0.5], method: 'approximate' } } } } }]).toArray());
    await test('$pushWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $push: '$name' } } } }]).toArray());
    await test('$rankWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { rank: { $rank: {} } } } }]).toArray());
    await test('$setUnionWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $setUnion: '$tags', window: { documents: ['unbounded', 'current'] } } } } }]).toArray());
    await test('$shift ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $shift: { output: '$name', by: 1 } } } } }]).toArray());
    await test('$stdDevPopWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $stdDevPop: '$score' } } } }]).toArray());
    await test('$stdDevSampWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $stdDevSamp: '$score' } } } }]).toArray());
    await test('$sumWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $sum: '$score' } } } }]).toArray());
    await test('$topWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $top: { output: '$name', sortBy: { score: -1 } } } } } }]).toArray());
    await test('$topNWindow ($setWindowFields)', () => coll.aggregate([{ $setWindowFields: { sortBy: { age: 1 }, output: { result: { $topN: { output: '$name', sortBy: { score: -1 }, n: 2 } } } } }]).toArray());

    // OPERATORS - Variable
    await test('$let', () => coll.aggregate([{ $project: { result: { $let: { vars: { x: 5 }, in: { $multiply: ['$$x', 2] } } } } }]).toArray());

    // SYSTEM VARIABLES
    await test('$$NOW', () => coll.aggregate([{ $project: { result: '$$NOW' } }]).toArray());
    await test('$$CLUSTER_TIME', () => coll.aggregate([{ $project: { result: '$$CLUSTER_TIME' } }]).toArray());
    await test('$$USER_ROLES', () => coll.aggregate([{ $project: { result: '$$USER_ROLES' } }]).toArray());
    await test('$$ROOT', () => coll.aggregate([{ $replaceWith: { doc: '$$ROOT' } }]).toArray());
    await test('$$CURRENT', () => coll.aggregate([{ $project: { result: '$$CURRENT.name' } }]).toArray());
    await test('$$REMOVE', () => coll.aggregate([{ $project: { result: { $cond: [{ $eq: ['$dept', 'IT'] }, '$$REMOVE', '$name'] } } }]).toArray());
    await test('$$DESCEND', () => coll.aggregate([{ $redact: '$$DESCEND' }]).toArray());
    await test('$$PRUNE', () => coll.aggregate([{ $redact: '$$PRUNE' }]).toArray());
    await test('$$KEEP', () => coll.aggregate([{ $redact: { $cond: [{ $eq: ['$dept', 'Sales'] }, '$$KEEP', '$$PRUNE'] } }]).toArray());
    await test('$$SEARCH_META', () => coll.aggregate([{ $search: { text: { query: 'Alice', path: 'name' } } }, { $project: { result: '$$SEARCH_META' } }]).toArray(), true);
    await test('$$IDX ($map)', () => coll.aggregate([{ $project: { result: { $map: { input: '$tags', in: '$$IDX' } } } }]).toArray());
    await test('$$IDX ($filter)', () => coll.aggregate([{ $project: { result: { $filter: { input: '$tags', cond: { $eq: ['$$IDX', 0] } } } } }]).toArray());
    await test('$$IDX ($reduce)', () => coll.aggregate([{ $project: { result: { $reduce: { input: '$tags', initialValue: 0, in: { $add: ['$$value', '$$IDX'] } } } } }]).toArray());

    // OPERATORS - Queryable Encryption text search
    // Full support requires an encrypted collection (replica set + crypt_shared/mongocryptd), so these
    // only verify the server recognizes and parses the expression: no documents reach the $expr stage.
    await test('$encStrContains', () => coll.aggregate([{ $match: { _id: -1 } }, { $match: { $expr: { $encStrContains: { input: '$name', substring: 'li' } } } }]).toArray());
    await test('$encStrStartsWith', () => coll.aggregate([{ $match: { _id: -1 } }, { $match: { $expr: { $encStrStartsWith: { input: '$name', prefix: 'A' } } } }]).toArray());
    await test('$encStrEndsWith', () => coll.aggregate([{ $match: { _id: -1 } }, { $match: { $expr: { $encStrEndsWith: { input: '$name', suffix: 'e' } } } }]).toArray());
    await test('$encStrNormalizedEq', () => coll.aggregate([{ $match: { _id: -1 } }, { $match: { $expr: { $encStrNormalizedEq: { input: '$name', string: 'alice' } } } }]).toArray());

    // OPERATORS - Query and Projection (in $match)
    await test('$all ($match)', () => coll.aggregate([{ $match: { tags: { $all: ['a', 'b'] } } }]).toArray());
    // $alwaysFalse / $alwaysTrue are undocumented, but the server accepts them and counts them in serverStatus()
    await test('$alwaysFalse ($match)', () => coll.aggregate([{ $match: { $alwaysFalse: 1 } }]).toArray());
    await test('$alwaysTrue ($match)', () => coll.aggregate([{ $match: { $alwaysTrue: 1 } }]).toArray());
    await test('$andQuery ($match)', () => coll.aggregate([{ $match: { $and: [{ age: { $gt: 25 } }, { score: { $gt: 80 } }] } }]).toArray());
    await test('$bitsAllClear ($match)', () => coll.aggregate([{ $match: { age: { $bitsAllClear: [1, 5] } } }]).toArray());
    await test('$bitsAllSet ($match)', () => coll.aggregate([{ $match: { age: { $bitsAllSet: [1, 5] } } }]).toArray());
    await test('$bitsAnyClear ($match)', () => coll.aggregate([{ $match: { age: { $bitsAnyClear: [1, 5] } } }]).toArray());
    await test('$bitsAnySet ($match)', () => coll.aggregate([{ $match: { age: { $bitsAnySet: [1, 5] } } }]).toArray());
    await test('$comment ($match)', () => coll.aggregate([{ $match: { age: { $gt: 25 }, $comment: 'test comment' } }]).toArray());
    await test('$elemMatch ($match)', () => coll.aggregate([{ $match: { items: { $elemMatch: { qty: { $gt: 4 } } } } }]).toArray());
    await test('$eqQuery ($match)', () => coll.aggregate([{ $match: { age: { $eq: 30 } } }]).toArray());
    await test('$exists ($match)', () => coll.aggregate([{ $match: { name: { $exists: true } } }]).toArray());
    await test('$exprMatch ($match)', () => coll.aggregate([{ $match: { $expr: { $gt: ['$age', 25] } } }]).toArray());
    await test('$geoIntersectsFind ($match)', () => coll.find({location: {$geoIntersects: {$geometry: {type : "Polygon" ,coordinates: [ [ [ -73, 0 ], [ -73, 40 ], [ 0, 40 ], [ 0, 0 ], [ -73, 0 ] ] ]}}}}).toArray());
    await test('$geoIntersectsMatch ($match)', () => coll.aggregate([{$match: {location: {$geoIntersects: {$geometry: {type : "Polygon" ,coordinates: [ [ [ -73, 0 ], [ -73, 40 ], [ 0, 40 ], [ 0, 0 ], [ -73, 0 ] ] ]}}}}}]).toArray());
    await test('$geoWithinFind ($match)', () => coll.find({location: {$geoWithin: {$geometry: {type : "Polygon" ,coordinates: [ [ [ -73, 0 ], [ -73, 40 ], [ 0, 40 ], [ 0, 0 ], [ -73, 0 ] ] ]}}}}).toArray());
    await test('$geoWithinMatch ($match)', () => coll.aggregate([{$match: {location: {$geoWithin: {$geometry: {type : "Polygon" ,coordinates: [ [ [ -73, 0 ], [ -73, 40 ], [ 0, 40 ], [ 0, 0 ], [ -73, 0 ] ] ]}}}}}]).toArray());
    await test('$gtQuery ($match)', () => coll.aggregate([{ $match: { age: { $gt: 25 } } }]).toArray());
    await test('$gteQuery ($match)', () => coll.aggregate([{ $match: { age: { $gte: 30 } } }]).toArray());
    await test('$inQuery ($match)', () => coll.aggregate([{ $match: { dept: { $in: ['Sales', 'IT'] } } }]).toArray());
    await test('$jsonSchema ($match)', () => coll.aggregate([{ $match: { $jsonSchema: { required: ['name'] } } }]).toArray());
    await test('$ltQuery ($match)', () => coll.aggregate([{ $match: { age: { $lt: 30 } } }]).toArray());
    await test('$lteQuery ($match)', () => coll.aggregate([{ $match: { age: { $lte: 30 } } }]).toArray());
    await test('$modQuery ($match)', () => coll.aggregate([{ $match: { age: { $mod: [5, 0] } } }]).toArray());
    await test('$nearSphere ($match)', () => coll.find({location: { $nearSphere: { $geometry: { type: "Point", coordinates: [-73.99279, 40.719296] }, $maxDistance: 2000 }}}).toArray());
    await test('$neQuery ($match)', () => coll.aggregate([{ $match: { age: { $ne: 30 } } }]).toArray());
    await test('$nin ($match)', () => coll.aggregate([{ $match: { dept: { $nin: ['HR', 'Finance'] } } }]).toArray());
    await test('$norQuery ($match)', () => coll.aggregate([{ $match: { $nor: [{ age: { $lt: 25 } }, { score: { $lt: 80 } }] } }]).toArray());
    await test('$notQuery ($match)', () => coll.aggregate([{ $match: { age: { $not: { $lt: 30 } } } }]).toArray());
    await test('$orQuery ($match)', () => coll.aggregate([{ $match: { $or: [{ age: { $lt: 26 } }, { age: { $gt: 33 } }] } }]).toArray());
    await test('$regexQuery ($match)', () => coll.aggregate([{ $match: { name: { $regex: /^A/ } } }]).toArray());
    await test('$sampleRate ($match)', () => coll.aggregate([{ $match: { $sampleRate: 0.5 } }]).toArray());
    await test('$sizeQuery ($match)', () => coll.aggregate([{ $match: { tags: { $size: 2 } } }]).toArray());
    await test('$text ($match)', () => Promise.resolve([]), true);
    await test('$typeQuery ($match)', () => coll.aggregate([{ $match: { name: { $type: 'string' } } }]).toArray());

    // OPERATORS - Geospatial (in find)
    await test('$geometry', () => coll.find({ location: { $geoWithin: { $geometry: { type: 'Polygon', coordinates: [[[-75, 30], [-75, 40], [-70, 40], [-70, 30], [-75, 30]]] } } } }).toArray());
    await test('$maxDistance', () => coll.find({ location: { $near: { $geometry: { type: 'Point', coordinates: [-73, 35] }, $maxDistance: 200000 } } }).toArray());
    await test('$minDistance', () => coll.find({ location: { $near: { $geometry: { type: 'Point', coordinates: [-73, 35] }, $minDistance: 1000, $maxDistance: 2000000 } } }).toArray());
    // legacy coordinate pair shapes, run against a separate unindexed collection (test2d) of legacy points
    await test('$box', () => coll2d.find({ loc: { $geoWithin: { $box: [[-75, 30], [-70, 40]] } } }).toArray());
    await test('$center', () => coll2d.find({ loc: { $geoWithin: { $center: [[-72, 35], 5] } } }).toArray());
    await test('$centerSphere', () => coll2d.find({ loc: { $geoWithin: { $centerSphere: [[-72, 35], 0.1] } } }).toArray());
    await test('$polygon', () => coll2d.find({ loc: { $geoWithin: { $polygon: [[-75, 30], [-75, 40], [-70, 40], [-70, 30]] } } }).toArray());
    await test('$uniqueDocs', () => coll2d.find({ loc: { $within: { $box: [[-75, 30], [-70, 40]], $uniqueDocs: true } } }).toArray());

    // OPERATORS - Object
    await test('$setField', () => coll.aggregate([{ $project: { result: { $setField: { field: 'newField', input: '$$ROOT', value: 'newValue' } } } }]).toArray());
    await test('$unsetField', () => coll.aggregate([{ $project: { result: { $unsetField: { field: 'age', input: '$$ROOT' } } } }]).toArray());

    // OPERATORS - Miscellaneous
    await test('$const', () => coll.aggregate([{ $project: { result: { $const: 'constant' } } }]).toArray());
    await test('$function', () => coll.aggregate([{ $project: { result: { $function: { body: 'function(x) { return x * 2; }', args: ['$age'], lang: 'js' } } } }]).toArray());
    await test('$getField', () => coll.aggregate([{ $project: { result: { $getField: 'name' } } }]).toArray());
    await test('$literal', () => coll.aggregate([{ $project: { result: { $literal: '$name' } } }]).toArray());
    await test('$meta', () => coll.aggregate([{ $project: { result: { $meta: 'searchScore' } } }]).toArray());
    await test('$rand', () => coll.aggregate([{ $project: { result: { $rand: {} } } }]).toArray());
    await test('$exprExpression', () => coll.aggregate([{ $project: { result: { $expr: { $gt: ['$age', 30] } } } }]).toArray());
    await test('$exprFind', () => coll.find({ $expr: { $gt: [ '$age', 30 ] } }).toArray());
    await test('$nearFind', () => coll.find({location: {$near: {$geometry: {type : "Point" ,coordinates: [ -73, 35 ]}, $maxDistance: 1000000}}}).toArray())
    await test('$where', () => coll.find({ $where: 'this.score > this.age' } ).toArray());

    // OPERATORS - Projection (in find)
    await test('$positionalProjection (find)', () => coll.find({ tags: 'a' }, { projection: { 'tags.$': 1 } }).toArray());
    await test('$elemMatchProjection (find)', () => coll.find({}, { projection: { items: { $elemMatch: { qty: { $gt: 4 } } } } }).toArray());
    await test('$sliceProjection (find)', () => coll.find({}, { projection: { tags: { $slice: 2 } } }).toArray());

    // OPERATORS - Sort and Hint (in find)
    await test('$natural (sort)', () => coll.find({}).sort({ $natural: -1 }).toArray());
    await test('$natural (hint)', () => coll.find({}).hint({ $natural: 1 }).toArray());

    // UPDATE OPERATORS
    console.log(`** UPDATE OPERATIONS`);
    await test('$setUpdate', async () => { await coll.updateOne({ _id: 1 }, { $set: { updated: true } }); return []; });
    await test('$unsetUpdate', async () => { await coll.updateOne({ _id: 1 }, { $unset: { updated: '' } }); return []; });
    await test('$inc', async () => { await coll.updateOne({ _id: 1 }, { $inc: { age: 1 } }); return []; });
    await test('$mul', async () => { await coll.updateOne({ _id: 1 }, { $mul: { score: 1.1 } }); return []; });
    await test('$rename', async () => { await coll.updateOne({ _id: 1 }, { $rename: { score: 'points' } }); return []; });
    await test('$minUpdate', async () => { await coll.updateOne({ _id: 2 }, { $min: { age: 20 } }); return []; });
    await test('$maxUpdate', async () => { await coll.updateOne({ _id: 2 }, { $max: { age: 40 } }); return []; });
    await test('$currentDate', async () => { await coll.updateOne({ _id: 2 }, { $currentDate: { lastModified: true } }); return []; });
    await test('$addToSetUpdate', async () => { await coll.updateOne({ _id: 2 }, { $addToSet: { tags: 'e' } }); return []; });
    await test('$pop', async () => { await coll.updateOne({ _id: 2 }, { $pop: { tags: 1 } }); return []; });
    await test('$pull', async () => { await coll.updateOne({ _id: 3 }, { $pull: { tags: 'a' } }); return []; });
    await test('$pushUpdate', async () => { await coll.updateOne({ _id: 3 }, { $push: { tags: 'x' } }); return []; });
    await test('$pullAll', async () => { await coll.updateOne({ _id: 3 }, { $pullAll: { tags: ['x', 'c'] } }); return []; });
    await test('$positionalUpdate', async () => { await coll.updateOne({ _id: 3, tags: 'a' }, { $set: { 'tags.$': 'A' } }); return []; });
    await test('$allPositionalUpdate', async () => { await coll.updateOne({ _id: 3 }, { $set: { 'tags.$[]': 'z' } }); return []; });
    await test('$filteredPositionalUpdate', async () => { await coll.updateOne({ _id: 3 }, { $set: { 'tags.$[el]': 'X' } }, { arrayFilters: [{ el: 'z' }] }); return []; });
    await test('$each', async () => { await coll.updateOne({ _id: 4 }, { $push: { tags: { $each: ['y', 'z'] } } }); return []; });
    await test('$position', async () => { await coll.updateOne({ _id: 4 }, { $push: { tags: { $each: ['w'], $position: 0 } } }); return []; });
    await test('$slice', async () => { await coll.updateOne({ _id: 4 }, { $push: { tags: { $each: [], $slice: 2 } } }); return []; });
    await test('$sort', async () => { await coll.updateOne({ _id: 4 }, { $push: { tags: { $each: [], $sort: 1 } } }); return []; });
    await test('$bit', async () => { await coll.updateOne({ _id: 1 }, { $bit: { age: { and: 30 } } }); return []; });
    await test('$setOnInsert', async () => { await coll.updateOne({ _id: 10 }, { $setOnInsert: { created: new Date() } }, { upsert: true }); return []; });

    await db.dropDatabase();
  } catch (err) {
    console.error('Setup error:', err.message);
  } finally {
    await client.close();
    printResults();
  }

  async function test(name, fn, skip = false) {
    if (skip) {
      console.log(`⊘ ${name} - SKIPPED`);
      return;
    }
    try {
      const result = await fn();
      results.passed.push(name);
      console.log(`✓ ${name}`);
    } catch (err) {
      results.failed.push({ name, error: err.message });
      console.log(`✗ ${name} - ${err.message}`);
    }
  }

  function printResults() {
    passPercent = (results.passed.length/(results.passed.length+results.failed.length)*100).toFixed(1)
    console.log('\n' + '='.repeat(50));
    console.log(`PASSED: ${results.passed.length} for ${passPercent}%`);
    console.log(`FAILED: ${results.failed.length}`);
    console.log('='.repeat(50));
    if (results.failed.length > 0) {
      console.log('\nFailed tests:');
      results.failed.forEach(f => console.log(`  - ${f.name}: ${f.error}`));
    }
  }
}

runTests();
