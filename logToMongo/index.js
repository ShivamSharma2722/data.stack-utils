const mongoose = require('mongoose');
const pathNotToLog = ["/audit", "/audit/count", "/webHookStatus", "/webHookStatus/count", "/logs", "/logs/count", "/health"];
function logToMongo(name) {
    return function (req, res, next) {
        let mongoDB = mongoose.connection.db.collection('logs');
        let start = new Date();
        res.on('finish', function () {
            let end = new Date();
            let diff = end - start;
            let headers = JSON.parse(JSON.stringify(req.headers));
            headers.authorization = "JWT *************************";
            if (pathNotToLog.some(_k => req.path.endsWith(_k))) {
                next();
                return;
            }
            // insertOne exists on MongoDB driver 4.x and 7.x; insert was removed in driver 5.
            mongoDB.insertOne({
                name: name,
                url: req.originalUrl,
                method: req.method,
                reqHeaders: headers,
                reqBody: req.body,
                timestamp: start,
                resStatusCode: res.statusCode,
                source: req.connection.remoteAddress,
                completionTime: diff,
                _metadata: { 'deleted': false }
            }).catch(() => { /* logging must never break the request */ });
        });
        next();
    };
}

module.exports = logToMongo;
